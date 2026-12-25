"""Tests du client de workflow Mistral (transport simulé, aucun réseau)."""

import httpx
import pytest

from app.workflow_client import MistralWorkflowClient, WorkflowError, WorkflowNotConfigured, parse_execution_result

FICHES = {
    "fiches": [
        {"app_id": "local-1", "name": "spark-analysis-nominal", "history_url": "http://h/history/local-1/1", "status": "ok", "error": None, "solution": None},
        {"app_id": "local-2", "name": "spark-analysis-executor-oom", "history_url": "http://h/history/local-2/1", "status": "error", "error": "OutOfMemoryError", "solution": "Augmenter la mémoire"},
    ]
}


def test_parse_resultat_valide():
    fiches = parse_execution_result({"status": "COMPLETED", "result": FICHES})
    assert [f["status"] for f in fiches] == ["ok", "error"]


def test_parse_resultat_en_chaine_json():
    import json

    fiches = parse_execution_result({"result": json.dumps(FICHES)})
    assert len(fiches) == 2


def test_parse_fiche_erreur_sans_solution_rejetee():
    bad = {"fiches": [{"app_id": "x", "name": "n", "history_url": "", "status": "error", "error": "boom"}]}
    with pytest.raises(WorkflowError):
        parse_execution_result({"result": bad})


def test_parse_resultat_inattendu_rejete():
    with pytest.raises(WorkflowError):
        parse_execution_result({"result": {"autre": 1}})


def test_sans_cle_aucune_analyse():
    client = MistralWorkflowClient("https://api.mistral.ai/v1", "", client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200))))
    with pytest.raises(WorkflowNotConfigured):
        client.analyze([{"app_id": "x", "name": "n", "history_url": "", "log_text": "..."}])


def test_analyze_boucle_complete():
    calls = {"get": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/execute"):
            # Contrat réel de l'API (vérifié le 25 décembre 2026) :
            # l'entrée du workflow est enveloppée sous la clé "input".
            import json

            body = json.loads(request.content)
            assert body["input"]["logs"][0]["app_id"] == "local-1"
            return httpx.Response(200, json={"execution_id": "exec-123"})
        if request.method == "GET":
            calls["get"] += 1
            if calls["get"] == 1:
                return httpx.Response(200, json={"status": "RUNNING"})
            return httpx.Response(200, json={"status": "COMPLETED", "result": FICHES})
        return httpx.Response(404)

    client = MistralWorkflowClient(
        "https://api.mistral.ai/v1",
        "cle-de-test",
        poll_interval_s=0,
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    fiches = client.analyze([{"app_id": "local-1", "name": "n", "history_url": "", "log_text": "..."}])
    assert len(fiches) == 2
    assert fiches[1]["error"] == "OutOfMemoryError"


def test_analyze_execution_en_echec():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"id": "exec-9"})
        return httpx.Response(200, json={"status": "FAILED"})

    client = MistralWorkflowClient(
        "https://api.mistral.ai/v1",
        "cle-de-test",
        poll_interval_s=0,
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    with pytest.raises(WorkflowError):
        client.analyze([{"app_id": "x", "name": "n", "history_url": "", "log_text": "..."}])
