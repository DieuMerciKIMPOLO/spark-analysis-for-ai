"""Tests d'intégration — chaîne complète, de bout en bout.

Chaîne exercée, avec de vrais appels HTTP sur 127.0.0.1 :

    faux Spark History Server (fixtures HTTP)
        → backend : HistoryClient récupère applications + event logs
        → extraction des extraits (eventlog)
        → backend : MistralWorkflowClient démarre l'exécution
        → fausse API Mistral Workflows : exécute la VRAIE logique du
          workflow (build_messages + parse_classification de
          workflows/classification.py) ; seul le transport chat est
          simulé (STUB DE TEST ci-dessous, réponses JSON prédéfinies
          selon la signature présente dans l'extrait)
        → fiches stockées (SQLite)
        → rapport journalier généré (fichiers .md/.html + index)
        → endpoints /api/logs et /api/reports vérifiés

Le stub de transport ne décide rien à la place du parsing : si
l'extraction ne transmet pas la signature d'erreur, la fiche ressort
"ok" et le test échoue — la sensibilité de la chaîne est donc réelle.
L'appel au vrai modèle Mistral est validé séparément (voir le README,
section « Validation ») : il ne peut pas tourner en CI sans secret.
"""

from __future__ import annotations

import io
import json
import sys
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from fastapi.testclient import TestClient
from datetime import date as date_type

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "workflows"))

from workflows.classification import build_messages, parse_classification  # noqa: E402

from app.config import Settings  # noqa: E402
from app.history_client import HistoryClient  # noqa: E402
from app.main import create_app  # noqa: E402
from app.confluence_client import ConfluenceClient  # noqa: E402
from app.workflow_client import MistralWorkflowClient  # noqa: E402

FIXTURES = Path(__file__).parent / "fixtures"

pytestmark = pytest.mark.integration


# ---------------------------------------------------------------------------
# STUB DE TEST — transport chat Mistral simulé.
# Retourne une réponse JSON prédéfinie selon la signature trouvée dans
# le prompt. N'existe que dans les tests ; le produit n'a aucun moteur
# local (voir workflows/workflows/classification.py).
# ---------------------------------------------------------------------------
def simulated_chat(messages: list[dict]) -> str:
    user_content = messages[-1]["content"]
    if "OutOfMemoryError" in user_content:
        return json.dumps(
            {
                "status": "error",
                "error": "java.lang.OutOfMemoryError: Java heap space",
                "solution": "Augmenter spark.driver.memory et spark.executor.memory, éviter collect() sur un gros volume.",
            }
        )
    if "Path does not exist" in user_content:
        return json.dumps(
            {
                "status": "error",
                "error": "AnalysisException: Path does not exist",
                "solution": "Vérifier le chemin d'entrée et produire le fichier avant le job.",
            }
        )
    return json.dumps({"status": "ok"})


def _zip_of(fixture_name: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("eventlog", (FIXTURES / fixture_name).read_text(encoding="utf-8"))
    return buffer.getvalue()


class _QuietHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # silence
        pass

    def _send_json(self, payload: dict, status: int = 200) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class FakeHistoryHandler(_QuietHandler):
    """Faux Spark History Server : sert les fixtures de l'API REST.

    Reproduit le comportement réel de l'API Spark pour les event logs :
    une tentative qui porte un `attemptId` n'est téléchargeable que via
    `/applications/{appId}/{attemptId}/logs` ; une tentative SANS
    `attemptId` (applications Spark en mode local) n'est téléchargeable
    que via `/applications/{appId}/logs` — tout segment de tentative
    fictif reçoit un 404, comme le vrai History Server.
    """

    APPLICATIONS_FIXTURE = "applications.json"

    def _applications(self) -> list[dict]:
        return json.loads((FIXTURES / self.APPLICATIONS_FIXTURE).read_text(encoding="utf-8"))

    def _not_found(self) -> None:
        self.send_response(404)
        self.end_headers()

    def do_GET(self):  # noqa: N802 (API http.server)
        if self.path == "/api/v1/applications":
            body = (FIXTURES / self.APPLICATIONS_FIXTURE).read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/api/v1/applications/") and self.path.endswith("/logs"):
            parts = self.path.strip("/").split("/")
            # ["api", "v1", "applications", app_id, (attempt_id)?, "logs"]
            app_id = parts[3]
            attempt_segment = parts[4] if len(parts) == 6 else None
            application = next((a for a in self._applications() if a.get("id") == app_id), None)
            attempt = None
            if application is not None:
                completed = [a for a in application.get("attempts", []) if a.get("completed")]
                attempt = completed[-1] if completed else None
            if attempt is None:
                self._not_found()
                return
            expected_segment = attempt.get("attemptId")
            expected_segment = str(expected_segment) if expected_segment is not None else None
            if attempt_segment != expected_segment:
                self._not_found()
                return
            fixture = "eventlog_oom.jsonl" if "oom" in application.get("name", "") else "eventlog_clean.jsonl"
            body = _zip_of(fixture)
            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self._not_found()


class FakeHistoryHandlerSansAttemptId(FakeHistoryHandler):
    """Variante « mode local » : la tentative terminée n'a pas d'attemptId."""

    APPLICATIONS_FIXTURE = "applications_sans_attempt_id.json"


class FakeMistralHandler(_QuietHandler):
    """Fausse API Mistral Workflows : exécute la vraie logique du workflow.

    Le handler rejoue ce que fait l'activité `classify_log` du workflow
    (prompt → modèle → parsing), avec le transport chat remplacé par le
    stub de test ci-dessus.
    """

    executions: dict[str, dict] = {}

    def do_POST(self):  # noqa: N802
        if self.path == "/v1/workflows/spark-log-analysis/execute":
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            fiches = []
            # Contrat réel de l'API : entrée enveloppée sous "input".
            for log in payload["input"]["logs"]:
                raw = simulated_chat(build_messages(log["log_text"], log["name"]))
                result = parse_classification(raw)
                fiches.append(
                    {
                        "app_id": log["app_id"],
                        "name": log["name"],
                        "history_url": log["history_url"],
                        "status": result["status"],
                        "error": result["error"],
                        "solution": result["solution"],
                    }
                )
            execution_id = "exec-integration-1"
            FakeMistralHandler.executions[execution_id] = {
                "status": "COMPLETED",
                "result": {"fiches": fiches},
            }
            self._send_json({"id": execution_id})
            return
        self.send_response(404)
        self.end_headers()

    def do_GET(self):  # noqa: N802
        prefix = "/v1/workflows/executions/"
        if self.path.startswith(prefix):
            execution_id = self.path[len(prefix):]
            execution = FakeMistralHandler.executions.get(execution_id)
            if execution is not None:
                self._send_json(execution)
                return
        self.send_response(404)
        self.end_headers()


def _serve(handler) -> tuple[ThreadingHTTPServer, str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


@pytest.fixture()
def servers():
    history_server, history_url = _serve(FakeHistoryHandler)
    mistral_server, mistral_url = _serve(FakeMistralHandler)
    yield history_url, mistral_url
    history_server.shutdown()
    mistral_server.shutdown()


@pytest.fixture()
def chain_client(servers, tmp_path):
    history_url, mistral_url = servers
    settings = Settings(
        history_api_url=history_url,
        history_base_url="http://localhost:18080",
        reports_dir=tmp_path / "reports",
        db_path=tmp_path / "chain.db",
    )
    history = HistoryClient(history_url, "http://localhost:18080")
    workflow = MistralWorkflowClient(mistral_url + "/v1", "cle-de-test-integration", poll_interval_s=0.05)
    app = create_app(settings=settings, history=history, workflow=workflow)
    with TestClient(app) as client:
        yield client, tmp_path


def test_chaine_complete_history_workflow_fiches_rapport_api(chain_client):
    client, tmp_path = chain_client

    # 1. Déclenchement : History → backend → workflow → fiches.
    response = client.post("/api/analyze")
    assert response.status_code == 200
    body = response.json()
    assert body["analyzed"] == 2
    assert body["skipped"] == ["local-1766740500003"]  # application encore en cours
    fiches = {f["app_id"]: f for f in body["fiches"]}
    nominal = fiches["local-1766740200001"]
    oom = fiches["local-1766740320002"]
    assert nominal["status"] == "ok"
    assert nominal["history_url"] == "http://localhost:18080/history/local-1766740200001/1"
    assert oom["status"] == "error"
    assert "OutOfMemoryError" in oom["error"]
    assert "spark.driver.memory" in oom["solution"]

    # 2. Fiches stockées et exposées par l'API.
    assert len(client.get("/api/logs").json()) == 2
    errors = client.get("/api/logs", params={"status": "error"}).json()
    assert [f["app_id"] for f in errors] == ["local-1766740320002"]
    oks = client.get("/api/logs", params={"status": "ok"}).json()
    assert [f["app_id"] for f in oks] == ["local-1766740200001"]
    fiche = client.get("/api/logs/local-1766740320002").json()
    assert fiche["status"] == "error"

    # 3. Rapport journalier : métadonnées, contenu, fichiers, service statique.
    reports = client.get("/api/reports").json()
    assert len(reports) == 1
    report_date = reports[0]["date"]
    assert reports[0]["error_count"] == 1
    report = client.get(f"/api/reports/{report_date}").json()
    assert "OutOfMemoryError" in report["markdown"]
    assert "http://localhost:18080/history/local-1766740320002/1" in report["markdown"]
    reports_dir = tmp_path / "reports"
    assert (reports_dir / f"{report_date}.md").is_file()
    assert (reports_dir / f"{report_date}.html").is_file()
    assert (reports_dir / "index.html").is_file()
    served = client.get(f"/reports/{report_date}.html")
    assert served.status_code == 200
    assert "OutOfMemoryError" in served.text

    # 4. OpenAPI publié (terrain pour la consultation type Mistral Vibe).
    openapi = client.get("/openapi.json")
    assert openapi.status_code == 200
    assert "/api/logs" in openapi.json()["paths"]
    assert "/api/reports" in openapi.json()["paths"]


def test_chaine_application_locale_sans_attempt_id(tmp_path):
    """Application Spark en mode local : tentative SANS attemptId.

    Le vrai History Server ne connaît l'event log que sous
    `/applications/{appId}/logs` (sans segment de tentative) ; un
    segment fictif (« 1 ») reçoit un 404. Le backend doit donc
    télécharger sans segment et produire la fiche normalement.
    """
    history_server, history_url = _serve(FakeHistoryHandlerSansAttemptId)
    mistral_server, mistral_url = _serve(FakeMistralHandler)
    try:
        settings = Settings(
            history_api_url=history_url,
            history_base_url="http://localhost:18080",
            reports_dir=tmp_path / "reports",
            db_path=tmp_path / "chain.db",
        )
        history = HistoryClient(history_url, "http://localhost:18080")
        workflow = MistralWorkflowClient(mistral_url + "/v1", "cle-de-test-integration", poll_interval_s=0.05)
        app = create_app(settings=settings, history=history, workflow=workflow)
        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.post("/api/analyze")
            assert response.status_code == 200
            body = response.json()
            assert body["analyzed"] == 1
            assert body["skipped"] == []
            fiche = body["fiches"][0]
            assert fiche["app_id"] == "local-1766740600004"
            assert fiche["status"] == "error"
            assert "OutOfMemoryError" in fiche["error"]
            # Pas de segment de tentative fictif dans le lien History.
            assert fiche["history_url"] == "http://localhost:18080/history/local-1766740600004"
            stored = client.get("/api/logs/local-1766740600004")
            assert stored.status_code == 200
            assert stored.json()["history_url"] == fiche["history_url"]
    finally:
        history_server.shutdown()
        mistral_server.shutdown()


def test_chaine_history_injoignable_erreur_explicite(servers, tmp_path):
    history_url, mistral_url = servers
    settings = Settings(
        history_api_url="http://127.0.0.1:1",  # port fermé : History injoignable
        history_base_url="http://localhost:18080",
        reports_dir=tmp_path / "reports",
        db_path=tmp_path / "chain.db",
    )
    workflow = MistralWorkflowClient(mistral_url + "/v1", "cle-de-test-integration", poll_interval_s=0.05)
    app = create_app(settings=settings, history=HistoryClient("http://127.0.0.1:1", "http://localhost:18080"), workflow=workflow)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post("/api/analyze")
    assert response.status_code == 502
    assert "History" in response.json()["detail"]


class FakeConfluenceHandler(_QuietHandler):
    """Faux Confluence : rejoue l'API REST des contenus (recherche par
    titre et espace, création, mise à jour avec version incrémentée)
    avec un état en mémoire propre à la classe.
    """

    pages: dict[int, dict] = {}
    requetes: int = 0
    _next_id = 1000

    def _page_json(self, page: dict) -> dict:
        return {
            "id": str(page["id"]),
            "type": "page",
            "title": page["title"],
            "version": {"number": page["version"]},
            "body": {"storage": {"value": page["content"], "representation": "storage"}},
            "_links": {"webui": f"/spaces/{page['space']}/pages/{page['id']}", "base": ""},
        }

    def do_GET(self):  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/rest/api/content":
            type(self).requetes += 1
            params = parse_qs(parsed.query)
            title = (params.get("title") or [""])[0]
            space = (params.get("spaceKey") or [""])[0]
            results = [
                self._page_json(page)
                for page in type(self).pages.values()
                if page["title"] == title and page["space"] == space
            ]
            self._send_json({"results": results, "size": len(results)})
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self):  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/rest/api/content":
            type(self).requetes += 1
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            type(self)._next_id += 1
            page = {
                "id": type(self)._next_id,
                "title": body["title"],
                "space": body["space"]["key"],
                "content": body["body"]["storage"]["value"],
                "version": 1,
                "ancestors": body.get("ancestors", []),
            }
            type(self).pages[page["id"]] = page
            self._send_json(self._page_json(page))
            return
        self.send_response(404)
        self.end_headers()

    def do_PUT(self):  # noqa: N802
        parsed = urlparse(self.path)
        prefix = "/rest/api/content/"
        if parsed.path.startswith(prefix):
            type(self).requetes += 1
            page_id = int(parsed.path[len(prefix):])
            page = type(self).pages.get(page_id)
            if page is None:
                self.send_response(404)
                self.end_headers()
                return
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            # L'API réelle exige le numéro de version suivant.
            assert body["version"]["number"] == page["version"] + 1
            page["content"] = body["body"]["storage"]["value"]
            page["title"] = body["title"]
            page["version"] += 1
            self._send_json(self._page_json(page))
            return
        self.send_response(404)
        self.end_headers()


def _confluence_handler(pages: list[dict] | None = None):
    """Fabrique une variante du faux Confluence avec un état initial."""
    etat = {page["id"]: dict(page) for page in (pages or [])}
    return type("FakeConfluenceEtat", (FakeConfluenceHandler,), {"pages": etat, "requetes": 0, "_next_id": 1000})


def _chain_client(tmp_path, history_url, mistral_url, confluence):
    settings = Settings(
        history_api_url=history_url,
        history_base_url="http://localhost:18080",
        reports_dir=tmp_path / "reports",
        db_path=tmp_path / "chain.db",
    )
    history = HistoryClient(history_url, "http://localhost:18080")
    workflow = MistralWorkflowClient(mistral_url + "/v1", "cle-de-test-integration", poll_interval_s=0.05)
    app = create_app(settings=settings, history=history, workflow=workflow, confluence=confluence)
    return TestClient(app, raise_server_exceptions=False)


def _titre_rapport() -> str:
    return f"Rapport d'analyse Spark — {date_type.today().isoformat()}"


def test_chaine_publication_confluence_creation(servers, tmp_path):
    """Page du jour absente de Confluence → elle est créée après l'analyse."""
    history_url, mistral_url = servers
    handler = _confluence_handler()
    confluence_server, confluence_url = _serve(handler)
    try:
        confluence = ConfluenceClient(confluence_url, "backend-spark", "jeton-de-test", "SPARK")
        with _chain_client(tmp_path, history_url, mistral_url, confluence) as client:
            response = client.post("/api/analyze")
        assert response.status_code == 200
        body = response.json()
        assert body["analyzed"] == 2
        assert body["confluence"]["status"] == "published"
        assert body["confluence"]["title"] == _titre_rapport()
        pages = list(handler.pages.values())
        assert len(pages) == 1
        page = pages[0]
        assert page["title"] == _titre_rapport()
        assert page["space"] == "SPARK"
        assert page["version"] == 1
        # Le contenu publié est le rapport converti en XHTML de stockage.
        assert "OutOfMemoryError" in page["content"]
        assert "<h1>" in page["content"]
        # Le fichier rapport existe aussi : Confluence est un canal de plus.
        report_date = date_type.today().isoformat()
        assert (tmp_path / "reports" / f"{report_date}.md").is_file()
    finally:
        confluence_server.shutdown()


def test_chaine_publication_confluence_mise_a_jour(servers, tmp_path):
    """Page du jour déjà présente → mise à jour avec version incrémentée."""
    history_url, mistral_url = servers
    handler = _confluence_handler(
        [{"id": 42, "title": _titre_rapport(), "space": "SPARK", "content": "ancien contenu", "version": 3, "ancestors": []}]
    )
    confluence_server, confluence_url = _serve(handler)
    try:
        confluence = ConfluenceClient(confluence_url, "backend-spark", "jeton-de-test", "SPARK")
        with _chain_client(tmp_path, history_url, mistral_url, confluence) as client:
            response = client.post("/api/analyze")
        assert response.status_code == 200
        assert response.json()["confluence"]["status"] == "updated"
        page = handler.pages[42]
        assert page["version"] == 4
        assert "OutOfMemoryError" in page["content"]
        assert "ancien contenu" not in page["content"]
    finally:
        confluence_server.shutdown()


def test_chaine_confluence_injoignable_analyse_reussie(servers, tmp_path):
    """Confluence configuré mais injoignable : l'analyse réussit quand
    même, avec un statut Confluence explicite en erreur."""
    history_url, mistral_url = servers
    confluence = ConfluenceClient("http://127.0.0.1:1", "backend-spark", "jeton-de-test", "SPARK", timeout_s=1.0)
    with _chain_client(tmp_path, history_url, mistral_url, confluence) as client:
        response = client.post("/api/analyze")
    assert response.status_code == 200
    body = response.json()
    assert body["analyzed"] == 2
    assert body["confluence"]["status"] == "error"
    assert "injoignable" in body["confluence"]["detail"]
    assert len(body["fiches"]) == 2


def test_chaine_sans_identifiants_confluence_statut_skipped(servers, tmp_path):
    """Sans identifiants : statut skipped explicite et aucun appel REST."""
    history_url, mistral_url = servers
    handler = _confluence_handler()
    confluence_server, confluence_url = _serve(handler)
    try:
        confluence = ConfluenceClient(confluence_url, "", "", "")
        with _chain_client(tmp_path, history_url, mistral_url, confluence) as client:
            response = client.post("/api/analyze")
        assert response.status_code == 200
        body = response.json()
        assert body["confluence"]["status"] == "skipped"
        assert "CONFLUENCE" in body["confluence"]["detail"]
        assert handler.requetes == 0
        assert handler.pages == {}
    finally:
        confluence_server.shutdown()


def test_chaine_workflow_en_echec_erreur_explicite(servers, tmp_path):
    history_url, _ = servers

    class FailingMistralHandler(FakeMistralHandler):
        def do_POST(self):  # noqa: N802
            if self.path.endswith("/execute"):
                self._send_json({"id": "exec-ko"})
                return
            super().do_POST()

        def do_GET(self):  # noqa: N802
            if self.path.startswith("/v1/workflows/executions/"):
                self._send_json({"status": "FAILED"})
                return
            super().do_GET()

    failing_server, failing_url = _serve(FailingMistralHandler)
    try:
        settings = Settings(
            history_api_url=history_url,
            history_base_url="http://localhost:18080",
            reports_dir=tmp_path / "reports",
            db_path=tmp_path / "chain.db",
        )
        workflow = MistralWorkflowClient(failing_url + "/v1", "cle-de-test-integration", poll_interval_s=0.05)
        app = create_app(settings=settings, history=HistoryClient(history_url, "http://localhost:18080"), workflow=workflow)
        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.post("/api/analyze")
        assert response.status_code == 502
        assert "échec" in response.json()["detail"]
    finally:
        failing_server.shutdown()
