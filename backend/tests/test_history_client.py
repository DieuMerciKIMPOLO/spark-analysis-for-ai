"""Tests du client History Server, sur transport HTTP simulé (fixtures)."""

import io
import json
import zipfile
from pathlib import Path

import httpx
import pytest

from app.history_client import HistoryClient, HistoryError, latest_completed_attempt

FIXTURES = Path(__file__).parent / "fixtures"


def _event_log_zip() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("eventlog_oom", (FIXTURES / "eventlog_oom.jsonl").read_text(encoding="utf-8"))
    return buffer.getvalue()


def _client() -> HistoryClient:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v1/applications":
            return httpx.Response(200, content=(FIXTURES / "applications.json").read_bytes())
        if path.endswith("/logs"):
            return httpx.Response(200, content=_event_log_zip())
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    return HistoryClient("http://history.test:18080", "http://localhost:18080", client=httpx.Client(transport=transport))


def test_list_applications():
    apps = _client().list_applications()
    assert [a["name"] for a in apps][:2] == ["spark-analysis-nominal", "spark-analysis-executor-oom"]


def test_history_url_complete():
    client = _client()
    assert client.history_url("local-123", "1") == "http://localhost:18080/history/local-123/1"
    assert client.history_url("local-123") == "http://localhost:18080/history/local-123"


def test_download_event_log_dezippe():
    text = _client().download_event_log("local-1766740320002", "1")
    assert "OutOfMemoryError" in text


def test_download_event_log_sans_attempt_id():
    """Mode local Spark : pas d'attemptId → URL /logs sans segment.

    Le faux serveur reproduit le vrai History Server : tout segment de
    tentative fictif reçoit un 404.
    """
    seen_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.url.path == "/api/v1/applications/local-999/logs":
            return httpx.Response(200, content=_event_log_zip())
        return httpx.Response(404)

    client = HistoryClient(
        "http://history.test:18080",
        "http://localhost:18080",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    text = client.download_event_log("local-999", None)
    assert "OutOfMemoryError" in text
    assert seen_paths == ["/api/v1/applications/local-999/logs"]


def test_latest_completed_attempt_ignore_les_en_cours():
    apps = json.loads((FIXTURES / "applications.json").read_text(encoding="utf-8"))
    assert latest_completed_attempt(apps[0])["attemptId"] == "1"
    assert latest_completed_attempt(apps[2]) is None


def test_history_injoignable_leve_une_erreur_explicite():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    client = HistoryClient(
        "http://history.test:18080", "http://localhost:18080", client=httpx.Client(transport=httpx.MockTransport(handler))
    )
    with pytest.raises(HistoryError):
        client.list_applications()
