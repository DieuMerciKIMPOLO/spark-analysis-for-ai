"""Client de l'API REST du Spark History Server.

Endpoints utilisés (API Spark standard, préfixe `/api/v1`) :

- `GET /applications` : liste des applications et de leurs tentatives ;
- `GET /applications/{appId}/{attemptId}/logs` : téléchargement de
  l'event log de la tentative (archive zip ou texte brut) ;
- `GET /applications/{appId}/logs` : même téléchargement pour les
  applications en mode local, dont les tentatives n'ont PAS
  d'`attemptId` — tout segment de tentative fictif y reçoit un 404.

Aucune donnée n'est inventée : si le History Server est injoignable ou
répond une erreur, `HistoryError` est levée et le backend la remonte
telle quelle à l'appelant.
"""

from __future__ import annotations

import io
import zipfile

import httpx


class HistoryError(RuntimeError):
    """Le Spark History Server est injoignable ou a répondu une erreur."""


class HistoryClient:
    def __init__(self, api_url: str, base_url: str, client: httpx.Client | None = None) -> None:
        self.api_url = api_url.rstrip("/")
        self.base_url = base_url.rstrip("/")
        # trust_env=False : le backend joint un service interne ou local,
        # il ne doit pas dépendre des variables de proxy de l'environnement.
        self._client = client or httpx.Client(timeout=60, trust_env=False)

    def list_applications(self) -> list[dict]:
        try:
            response = self._client.get(f"{self.api_url}/api/v1/applications")
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise HistoryError(f"Spark History Server injoignable ({self.api_url}) : {exc}") from exc
        return response.json()

    def history_url(self, app_id: str, attempt_id: str | int | None = None) -> str:
        """Lien complet vers l'application dans l'interface du History Server."""
        if attempt_id is None:
            return f"{self.base_url}/history/{app_id}"
        return f"{self.base_url}/history/{app_id}/{attempt_id}"

    def download_event_log(self, app_id: str, attempt_id: str | int | None = None) -> str:
        """Télécharge l'event log d'une tentative et le retourne en texte.

        Si `attempt_id` est None (application en mode local, tentative
        sans `attemptId`), l'URL ne porte aucun segment de tentative :
        le History Server répond 404 à tout segment fictif.

        L'API retourne une archive zip contenant l'event log (texte JSON
        ligne par ligne) ; si la réponse n'est pas un zip, elle est lue
        comme du texte brut.
        """
        if attempt_id is None:
            url = f"{self.api_url}/api/v1/applications/{app_id}/logs"
            label = app_id
        else:
            url = f"{self.api_url}/api/v1/applications/{app_id}/{attempt_id}/logs"
            label = f"{app_id}/{attempt_id}"
        try:
            response = self._client.get(url)
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise HistoryError(f"Téléchargement de l'event log {label} impossible : {exc}") from exc
        content = response.content
        if content[:2] == b"PK":
            with zipfile.ZipFile(io.BytesIO(content)) as archive:
                texts = []
                for name in archive.namelist():
                    if not name.endswith("/"):
                        texts.append(archive.read(name).decode("utf-8", errors="replace"))
                return "\n".join(texts)
        return content.decode("utf-8", errors="replace")


def latest_completed_attempt(application: dict) -> dict | None:
    """Retourne la tentative terminée la plus récente d'une application."""
    attempts = [a for a in application.get("attempts", []) if a.get("completed")]
    if not attempts:
        return None
    return attempts[-1]
