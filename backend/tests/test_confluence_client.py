"""Tests unitaires du client Confluence (transport HTTP simulé) et
du convertisseur Markdown → format de stockage Confluence (XHTML).

Le faux transport rejoue les réponses REST de Confluence : recherche
par titre/espace, création, mise à jour. On vérifie le statut
retourné par `publish_report` — créé, mis à jour, ignoré sans
identifiants, erreur explicite sinon — et le contenu publié.
"""

import base64
import json

import httpx

from app.confluence_client import ConfluenceClient, markdown_to_storage

MARKDOWN = "# Rapport d'analyse Spark — 2026-12-25\n\n2 log(s) analysé(s) : **1 au vert**, **1 en erreur**."


def _client(handler, **kwargs) -> ConfluenceClient:
    transport = httpx.MockTransport(handler)
    return ConfluenceClient(
        "http://confluence.test:8090",
        "backend-spark",
        "jeton-de-test",
        "SPARK",
        client=httpx.Client(transport=transport),
        **kwargs,
    )


def _reponse(payload: dict, status: int = 200) -> httpx.Response:
    return httpx.Response(status, json=payload)


def _page(page_id=11, version=1, title="Rapport d'analyse Spark — 2026-12-25"):
    return {
        "id": str(page_id),
        "type": "page",
        "title": title,
        "version": {"number": version},
        "_links": {"webui": f"/spaces/SPARK/pages/{page_id}", "base": "http://confluence.test:8090"},
    }


def test_sans_identifiants_ignore_sans_appel_http():
    appels = []

    def handler(request: httpx.Request) -> httpx.Response:
        appels.append(request)
        return _reponse({})

    client = ConfluenceClient(
        "http://confluence.test:8090", "", "", "", client=httpx.Client(transport=httpx.MockTransport(handler))
    )
    result = client.publish_report("2026-12-25", MARKDOWN)
    assert result["status"] == "skipped"
    assert "CONFLUENCE_API_TOKEN" in result["detail"]
    assert appels == []  # aucun appel réseau sans identifiants


def test_creation_quand_la_page_est_absente():
    requetes = []

    def handler(request: httpx.Request) -> httpx.Response:
        requetes.append(request)
        if request.method == "GET":
            assert request.url.params["title"] == "Rapport d'analyse Spark — 2026-12-25"
            assert request.url.params["spaceKey"] == "SPARK"
            return _reponse({"results": [], "size": 0})
        if request.method == "POST":
            body = json.loads(request.content)
            assert body["type"] == "page"
            assert body["space"] == {"key": "SPARK"}
            assert body["body"]["storage"]["representation"] == "storage"
            assert "<h1>Rapport d'analyse Spark — 2026-12-25</h1>" in body["body"]["storage"]["value"]
            return _reponse(_page())
        raise AssertionError(f"Requête inattendue : {request.method} {request.url}")

    result = _client(handler).publish_report("2026-12-25", MARKDOWN)
    assert result["status"] == "published"
    assert result["url"] == "http://confluence.test:8090/spaces/SPARK/pages/11"
    # Authentification Basic utilisateur + jeton.
    attendu = "Basic " + base64.b64encode(b"backend-spark:jeton-de-test").decode("ascii")
    assert requetes[0].headers["Authorization"] == attendu


def test_creation_sous_une_page_parente():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            title = request.url.params["title"]
            if title == "Rapports Spark":
                return _reponse({"results": [_page(page_id=3, title="Rapports Spark")], "size": 1})
            return _reponse({"results": [], "size": 0})
        body = json.loads(request.content)
        assert body["ancestors"] == [{"id": "3"}]
        return _reponse(_page())

    client = _client(handler, parent_title="Rapports Spark")
    assert client.publish_report("2026-12-25", MARKDOWN)["status"] == "published"


def test_mise_a_jour_quand_la_page_existe():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return _reponse({"results": [_page(page_id=11, version=4)], "size": 1})
        if request.method == "PUT":
            assert request.url.path == "/rest/api/content/11"
            body = json.loads(request.content)
            assert body["version"] == {"number": 5}  # version incrémentée, exigée par l'API
            assert "<strong>1 en erreur</strong>" in body["body"]["storage"]["value"]
            return _reponse(_page(page_id=11, version=5))
        raise AssertionError(f"Requête inattendue : {request.method} {request.url}")

    result = _client(handler).publish_report("2026-12-25", MARKDOWN)
    assert result["status"] == "updated"
    assert "version 5" in result["detail"]


def test_confluence_injoignable_statut_erreur_explicite():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connexion refusée", request=request)

    result = _client(handler).publish_report("2026-12-25", MARKDOWN)
    assert result["status"] == "error"
    assert "injoignable" in result["detail"]


def test_erreur_http_statut_erreur_explicite():
    def handler(request: httpx.Request) -> httpx.Response:
        return _reponse({"message": "Unauthorized"}, status=401)

    result = _client(handler).publish_report("2026-12-25", MARKDOWN)
    assert result["status"] == "error"
    assert "401" in result["detail"]


def test_authentification_bearer_sans_utilisateur():
    requetes = []

    def handler(request: httpx.Request) -> httpx.Response:
        requetes.append(request)
        return _reponse({"results": [], "size": 0}) if request.method == "GET" else _reponse(_page())

    client = ConfluenceClient(
        "http://confluence.test:8090",
        "",
        "jeton-personnel",
        "SPARK",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    # Sans utilisateur mais avec jeton + espace : le client est
    # configuré (Bearer, jeton d'accès personnel).
    assert client.configured
    assert client.publish_report("2026-12-25", MARKDOWN)["status"] == "published"
    assert requetes[0].headers["Authorization"] == "Bearer jeton-personnel"


# ---------------------------------------------------------------------------
# Conversion Markdown → XHTML de stockage.
# ---------------------------------------------------------------------------
def test_conversion_titres_listes_liens_et_gras():
    markdown = (
        "# Rapport d'analyse Spark — 2026-12-25\n"
        "\n"
        "3 log(s) analysé(s) : **2 au vert**, **1 en erreur**.\n"
        "\n"
        "## Logs en erreur\n"
        "\n"
        "### ❌ spark-analysis-executor-oom\n"
        "\n"
        "- **Log** : [local-123](http://localhost:18080/history/local-123)\n"
        "- **Erreur** : `OutOfMemoryError`\n"
        "\n"
        "## Logs au vert\n"
        "\n"
        "- ✅ [spark-analysis-nominal](http://localhost:18080/history/local-1)\n"
    )
    storage = markdown_to_storage(markdown)
    assert "<h1>Rapport d'analyse Spark — 2026-12-25</h1>" in storage
    assert "<h2>Logs en erreur</h2>" in storage
    assert "<h3>❌ spark-analysis-executor-oom</h3>" in storage
    assert "<strong>2 au vert</strong>" in storage
    assert '<a href="http://localhost:18080/history/local-123">local-123</a>' in storage
    assert "<code>OutOfMemoryError</code>" in storage
    assert "<ul>" in storage and "<li>" in storage
    assert "#" not in storage.replace("—", "")  # plus de syntaxe Markdown brute


def test_conversion_echappe_le_html():
    storage = markdown_to_storage("Valeur <script> & \"guillemets\"\n")
    assert "<script>" not in storage
    assert "&lt;script&gt;" in storage
    assert "&amp;" in storage
