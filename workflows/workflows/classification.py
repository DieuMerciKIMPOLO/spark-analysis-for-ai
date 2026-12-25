"""Classification d'un log Spark par le modèle Mistral — logique pure.

Ce module ne fait aucun appel réseau : il construit le prompt envoyé au
modèle et parse sa réponse. Il est donc testable unitairement, et c'est
l'activité du workflow (`workflows.spark_logs`) qui l'utilise avec un
vrai appel au modèle.

Contrat de sortie du modèle (JSON strict) :

- log sain (le job a réussi, avertissements éventuels sans échec) :
  ``{"status": "ok"}``
- log en erreur (le job a échoué) :
  ``{"status": "error", "error": "<cause>", "solution": "<piste>"}``

Il n'y a **aucun** moteur de repli local : si le modèle ne répond pas ou
répond hors contrat, `parse_classification` lève une erreur explicite.
"""

from __future__ import annotations

import json

MAX_LOG_CHARS = 12_000

SYSTEM_PROMPT = """Tu es un expert Spark chargé de classer le journal d'exécution d'un job Spark.

Réponds UNIQUEMENT avec un objet JSON, sans texte autour, sans bloc de code :

- Si le job a réussi (même avec des avertissements de type spill, tâche volumineuse ou retries sans échec final) :
  {"status": "ok"}
- Si le job a échoué (exception fatale, job aborted, executor perdu, fichier introuvable, dépassement mémoire...) :
  {"status": "error", "error": "<la cause, en une phrase précise>", "solution": "<une piste de correction concrète, en une ou deux phrases>"}

Règles :
- "error" nomme la cause technique réelle lue dans le journal (par exemple "java.lang.OutOfMemoryError: Java heap space" ou "Path does not exist"), pas une généralité.
- "solution" propose l'action correctrice la plus directe (paramètre Spark à ajuster, chemin à corriger, répartition des données...).
- Réponds en français."""


def build_messages(log_text: str, app_name: str = "") -> list[dict[str, str]]:
    """Construit les messages du chat pour classer `log_text`."""
    excerpt = log_text.strip()
    if len(excerpt) > MAX_LOG_CHARS:
        excerpt = excerpt[:MAX_LOG_CHARS] + "\n[... journal tronqué ...]"
    title = f"Application Spark : {app_name}\n\n" if app_name else ""
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": f"{title}Journal d'exécution à classer :\n\n{excerpt}"},
    ]


def parse_classification(raw: str) -> dict[str, str | None]:
    """Parse et valide la réponse JSON du modèle.

    Retourne ``{"status": "ok", "error": None, "solution": None}`` ou
    ``{"status": "error", "error": ..., "solution": ...}``.
    Lève `ValueError` si la réponse est hors contrat : jamais de
    classification devinée localement.
    """
    text = raw.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Réponse du modèle non JSON : {raw[:200]!r}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"Réponse du modèle inattendue : {data!r}")
    status = data.get("status")
    if status == "ok":
        return {"status": "ok", "error": None, "solution": None}
    if status == "error":
        error = (data.get("error") or "").strip()
        solution = (data.get("solution") or "").strip()
        if not error or not solution:
            raise ValueError("Classification 'error' sans cause ou sans solution.")
        return {"status": "error", "error": error, "solution": solution}
    raise ValueError(f"Statut de classification inconnu : {status!r}")
