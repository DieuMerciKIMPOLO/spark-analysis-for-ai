"""Workflow Mistral ``spark-log-analysis``.

Reçoit les logs Spark récupérés par le backend (via l'API REST du Spark
History Server), les fait classer **un par un par le modèle Mistral**
(activité `classify_log`) et retourne la liste des fiches :

- `status="ok"` : le log est propre (vert) ;
- `status="error"` : le log est en erreur, avec `error` (la cause) et
  `solution` (la piste de correction).

Aucun signal, aucune approbation, aucun attribut de tracing custom :
le workflow est volontairement minimal. Aucun moteur d'analyse local :
si le modèle est injoignable ou répond hors contrat, l'exécution du
workflow échoue explicitement au lieu de produire une fiche devinée.
"""

from __future__ import annotations

import os

import mistralai.workflows as workflows
from pydantic import BaseModel

from workflows.classification import build_messages, parse_classification

CHAT_URL = "https://api.mistral.ai/v1/chat/completions"
DEFAULT_MODEL = "mistral-small-latest"


def worker_api_key() -> str:
    """Clé API Mistral lue dans l'environnement du worker.

    Sur le déploiement géré, le nom `MISTRAL_API_KEY` est réservé par
    la plateforme Mistral et ne peut pas recevoir le secret du
    déploiement : le secret y est exposé sous `SPARK_MISTRAL_API_KEY`,
    lu en priorité. `MISTRAL_API_KEY` reste accepté en repli (worker
    auto-hébergé / local). Aucun repli local sur la valeur : si aucun
    des deux noms n'est défini, l'erreur est explicite.
    """
    key = os.environ.get("SPARK_MISTRAL_API_KEY", "").strip() or os.environ.get(
        "MISTRAL_API_KEY", ""
    ).strip()
    if not key:
        raise RuntimeError(
            "Clé Mistral absente dans l'environnement du worker : "
            "ni SPARK_MISTRAL_API_KEY ni MISTRAL_API_KEY ne sont définies "
            "(classification impossible, aucun repli local)."
        )
    return key


class LogInput(BaseModel):
    app_id: str
    name: str
    history_url: str
    log_text: str


class Fiche(BaseModel):
    app_id: str
    name: str
    history_url: str
    status: str  # "ok" (vert) ou "error"
    error: str | None = None
    solution: str | None = None


class AnalysisInput(BaseModel):
    logs: list[LogInput]


class AnalysisOutput(BaseModel):
    fiches: list[Fiche]


@workflows.activity()
async def classify_log(log: LogInput) -> Fiche:
    """Classe un log avec le modèle Mistral (appel chat réel).

    `httpx` est importé ici, dans l'activité, et non en tête de module :
    le bac à sable des workflows (Temporal) réimporte ce module pour la
    définition du workflow et interdit les imports réseau non
    déterministes à ce niveau.
    """
    import httpx
    api_key = worker_api_key()
    model = os.environ.get("MISTRAL_MODEL", DEFAULT_MODEL)
    async with httpx.AsyncClient(timeout=120) as client:
        response = await client.post(
            CHAT_URL,
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": model,
                "messages": build_messages(log.log_text, log.name),
                "temperature": 0,
                "max_tokens": 600,
            },
        )
        response.raise_for_status()
    content = response.json()["choices"][0]["message"]["content"]
    result = parse_classification(content)
    return Fiche(
        app_id=log.app_id,
        name=log.name,
        history_url=log.history_url,
        status=str(result["status"]),
        error=result["error"],
        solution=result["solution"],
    )


@workflows.workflow.define(name="spark-log-analysis")
class SparkLogAnalysisWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, payload: AnalysisInput) -> AnalysisOutput:
        fiches: list[Fiche] = []
        for log in payload.logs:
            fiches.append(await classify_log(log))
        return AnalysisOutput(fiches=fiches)
