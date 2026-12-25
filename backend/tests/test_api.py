"""Tests de l'API du backend, avec History et workflow simulés.

Le faux workflow retourne des fiches fixes : on teste ici le
plomberie du backend (récupération, stockage, rapports, erreurs
explicites), pas la classification — celle-ci est faite par le
modèle Mistral dans le vrai workflow et validée séparément.
"""

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.history_client import HistoryClient
from app.main import create_app
from app.workflow_client import MistralWorkflowClient, WorkflowNotConfigured

FIXTURES = Path(__file__).parent / "fixtures"

FICHES = [
    {"app_id": "local-1766740200001", "name": "spark-analysis-nominal", "history_url": "http://localhost:18080/history/local-1766740200001/1", "status": "ok", "error": None, "solution": None},
    {"app_id": "local-1766740320002", "name": "spark-analysis-executor-oom", "history_url": "http://localhost:18080/history/local-1766740320002/1", "status": "error", "error": "OutOfMemoryError", "solution": "Augmenter la mémoire"},
]


class FakeHistory(HistoryClient):
    def __init__(self) -> None:
        super().__init__("http://history.test:18080", "http://localhost:18080")

    def list_applications(self) -> list[dict]:
        return json.loads((FIXTURES / "applications.json").read_text(encoding="utf-8"))

    def download_event_log(self, app_id: str, attempt_id) -> str:
        name = "eventlog_oom.jsonl" if app_id.endswith("002") else "eventlog_clean.jsonl"
        return (FIXTURES / name).read_text(encoding="utf-8")


class FakeWorkflow(MistralWorkflowClient):
    def __init__(self) -> None:
        super().__init__("https://api.mistral.ai/v1", "cle-de-test")
        self.received: list[dict] = []

    def analyze(self, logs: list[dict]) -> list[dict]:
        self.received = logs
        return FICHES


class UnconfiguredWorkflow(MistralWorkflowClient):
    def __init__(self) -> None:
        super().__init__("https://api.mistral.ai/v1", "")

    def analyze(self, logs: list[dict]) -> list[dict]:
        raise WorkflowNotConfigured("pas de clé")


@pytest.fixture()
def client(tmp_path):
    settings = Settings(
        history_api_url="http://history.test:18080",
        history_base_url="http://localhost:18080",
        reports_dir=tmp_path / "reports",
        db_path=tmp_path / "test.db",
    )
    workflow = FakeWorkflow()
    app = create_app(settings=settings, history=FakeHistory(), workflow=workflow)
    with TestClient(app) as test_client:
        yield test_client, workflow, tmp_path


def test_health(client):
    test_client, _, _ = client
    body = test_client.get("/api/health").json()
    assert body["status"] == "ok"
    assert body["workflow"] == "spark-log-analysis"


def test_analyze_puis_consultation(client):
    test_client, workflow, tmp_path = client
    response = test_client.post("/api/analyze")
    assert response.status_code == 200
    body = response.json()
    assert body["analyzed"] == 2
    # L'application encore en cours est ignorée, pas analysée.
    assert body["skipped"] == ["local-1766740500003"]
    # Sans identifiants Confluence, la publication est ignorée — explicitement.
    assert body["confluence"]["status"] == "skipped"
    assert "CONFLUENCE" in body["confluence"]["detail"]
    # Le workflow a reçu les extraits d'event logs, avec les liens History.
    assert len(workflow.received) == 2
    assert "OutOfMemoryError" in workflow.received[1]["log_text"]
    assert workflow.received[0]["history_url"].endswith("/history/local-1766740200001/1")

    logs = test_client.get("/api/logs").json()
    assert len(logs) == 2
    errors = test_client.get("/api/logs", params={"status": "error"}).json()
    assert [f["app_id"] for f in errors] == ["local-1766740320002"]
    oks = test_client.get("/api/logs", params={"status": "ok"}).json()
    assert [f["app_id"] for f in oks] == ["local-1766740200001"]

    fiche = test_client.get("/api/logs/local-1766740320002").json()
    assert fiche["solution"] == "Augmenter la mémoire"
    assert test_client.get("/api/logs/inconnu").status_code == 404

    reports = test_client.get("/api/reports").json()
    assert len(reports) == 1
    report_date = reports[0]["date"]
    report = test_client.get(f"/api/reports/{report_date}").json()
    assert report["error_count"] == 1
    assert "OutOfMemoryError" in report["markdown"]
    assert (tmp_path / "reports" / f"{report_date}.md").is_file()
    assert (tmp_path / "reports" / f"{report_date}.html").is_file()
    assert test_client.get("/api/reports/1999-01-01").status_code == 404


def test_reports_racine_sert_index_html(client):
    """Régression : GET /reports/ doit servir l'index des rapports.

    Sans `html=True` sur le montage StaticFiles, Starlette répondait
    404 à la racine du dossier alors que les fichiers individuels
    (/reports/<date>.html, /reports/index.html) étaient bien servis —
    et la page d'accueil du backend pointe vers /reports/.
    """
    test_client, _, _ = client
    assert test_client.post("/api/analyze").status_code == 200
    response = test_client.get("/reports/")
    assert response.status_code == 200
    assert "Rapports d'analyse Spark" in response.text


def test_analyze_sans_workflow_configure_renvoie_503(tmp_path):
    settings = Settings(reports_dir=tmp_path / "reports", db_path=tmp_path / "test.db")
    app = create_app(settings=settings, history=FakeHistory(), workflow=UnconfiguredWorkflow())
    with TestClient(app, raise_server_exceptions=False) as test_client:
        response = test_client.post("/api/analyze")
    assert response.status_code == 503
    assert "MISTRAL_API_KEY" in response.json()["detail"] or "clé" in response.json()["detail"]
