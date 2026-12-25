"""Client du workflow Mistral `spark-log-analysis`.

Le backend démarre l'exécution du workflow via l'API REST Mistral
(`POST /v1/workflows/{name}/execute`), attend sa fin
(`GET /v1/workflows/executions/{id}`) et convertit le résultat en
fiches. La classification elle-même est faite **dans le workflow**,
par le modèle Mistral : ce module ne classe rien.

Erreurs explicites, jamais de repli :

- pas de clé API → `WorkflowNotConfigured` ;
- API injoignable, exécution en échec, résultat hors contrat →
  `WorkflowError`.
"""

from __future__ import annotations

import time

import httpx


class WorkflowNotConfigured(RuntimeError):
    """Le workflow Mistral n'est pas configurable (clé API absente)."""


class WorkflowError(RuntimeError):
    """L'exécution du workflow a échoué ou son résultat est invalide."""


def parse_execution_result(payload: dict) -> list[dict]:
    """Extrait et valide la liste des fiches du résultat d'une exécution."""
    result = payload.get("result")
    if result is None:
        result = payload.get("output")
    if isinstance(result, str):
        import json

        try:
            result = json.loads(result)
        except json.JSONDecodeError as exc:
            raise WorkflowError(f"Résultat du workflow non JSON : {result[:200]!r}") from exc
    if not isinstance(result, dict) or not isinstance(result.get("fiches"), list):
        raise WorkflowError(f"Résultat du workflow inattendu : {str(payload)[:300]}")
    fiches = []
    for item in result["fiches"]:
        status = item.get("status")
        if status not in {"ok", "error"}:
            raise WorkflowError(f"Fiche avec un statut invalide : {item!r}")
        fiche = {
            "app_id": str(item.get("app_id", "")),
            "name": str(item.get("name", "")),
            "history_url": str(item.get("history_url", "")),
            "status": status,
            "error": item.get("error"),
            "solution": item.get("solution"),
        }
        if status == "error" and not (fiche["error"] and fiche["solution"]):
            raise WorkflowError(f"Fiche en erreur sans cause ni solution : {item!r}")
        fiches.append(fiche)
    return fiches


class MistralWorkflowClient:
    def __init__(
        self,
        api_base: str,
        api_key: str,
        workflow_name: str = "spark-log-analysis",
        timeout_s: int = 600,
        poll_interval_s: float = 3.0,
        client: httpx.Client | None = None,
    ) -> None:
        self.api_base = api_base.rstrip("/")
        self.api_key = api_key
        self.workflow_name = workflow_name
        self.timeout_s = timeout_s
        self.poll_interval_s = poll_interval_s
        # trust_env=False : pas de dépendance aux variables de proxy de
        # l'environnement pour joindre l'API Mistral.
        self._client = client or httpx.Client(timeout=60, trust_env=False)

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}

    def analyze(self, logs: list[dict]) -> list[dict]:
        """Envoie les logs au workflow et retourne les fiches validées."""
        if not self.api_key.strip():
            raise WorkflowNotConfigured(
                "MISTRAL_API_KEY absente : impossible de lancer le workflow "
                "Mistral. Aucune analyse locale n'est proposée à la place."
            )
        try:
            started = self._client.post(
                f"{self.api_base}/workflows/{self.workflow_name}/execute",
                headers=self._headers(),
                # Enveloppe exigée par l'API Mistral Workflows (vérifiée
                # en réel le 25 décembre 2026) : l'entrée du workflow est
                # sous la clé "input", la réponse donne "execution_id".
                json={"input": {"logs": logs}},
            )
            started.raise_for_status()
        except httpx.HTTPError as exc:
            raise WorkflowError(f"Démarrage du workflow {self.workflow_name} impossible : {exc}") from exc
        body = started.json()
        execution_id = body.get("id") or body.get("execution_id")
        if not execution_id:
            raise WorkflowError(f"Réponse de démarrage inattendue : {str(body)[:300]}")

        deadline = time.monotonic() + self.timeout_s
        while time.monotonic() < deadline:
            try:
                current = self._client.get(
                    f"{self.api_base}/workflows/executions/{execution_id}",
                    headers=self._headers(),
                )
                current.raise_for_status()
            except httpx.HTTPError as exc:
                raise WorkflowError(f"Suivi de l'exécution {execution_id} impossible : {exc}") from exc
            payload = current.json()
            status = str(payload.get("status", "")).upper()
            if status in {"COMPLETED", "SUCCEEDED", "SUCCESS"}:
                return parse_execution_result(payload)
            if status in {"FAILED", "ERROR", "TERMINATED", "CANCELLED", "CANCELED"}:
                raise WorkflowError(f"Exécution {execution_id} en échec ({status}) : {str(payload)[:300]}")
            time.sleep(self.poll_interval_s)
        raise WorkflowError(f"Délai dépassé ({self.timeout_s}s) pour l'exécution {execution_id}.")
