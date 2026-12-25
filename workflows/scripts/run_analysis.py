"""Démarre une exécution du workflow `spark-log-analysis` et attend son résultat.

Usage :

    MISTRAL_API_KEY=... python3 scripts/run_analysis.py LOG1.log [LOG2.log ...]
    MISTRAL_API_KEY=... python3 scripts/run_analysis.py --fixtures

Avec `--fixtures`, les journaux de `generation/fixtures/` sont utilisés
(avec leurs étiquettes, pour comparer). Le script suppose qu'un worker
`spark-log-analysis` est en ligne (auto-hébergé ou déploiement géré) :
il appelle l'API Mistral Workflows en REST, sans SDK.

Le résultat est la liste des fiches : pour chaque log, son statut
(`ok` = vert, `error`), et en cas d'erreur la cause et la solution
proposées par le modèle.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request
from pathlib import Path

API_BASE = "https://api.mistral.ai/v1"
WORKFLOW_NAME = "spark-log-analysis"
FIXTURES_DIR = Path(__file__).resolve().parents[2] / "generation" / "fixtures"


def call(method: str, path: str, payload: dict | None = None) -> dict:
    api_key = os.environ.get("MISTRAL_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("MISTRAL_API_KEY absente : définis-la dans l'environnement.")
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    request = urllib.request.Request(
        f"{API_BASE}{path}",
        data=data,
        method=method,
        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read().decode("utf-8"))


def load_logs(paths: list[Path]) -> list[dict]:
    logs = []
    for index, path in enumerate(paths):
        logs.append(
            {
                "app_id": f"fixture-{path.stem}",
                "name": f"spark-analysis-{path.stem}",
                "history_url": "",
                "log_text": path.read_text(encoding="utf-8", errors="replace"),
            }
        )
    return logs


def main() -> int:
    parser = argparse.ArgumentParser(description="Exécute le workflow spark-log-analysis sur des journaux.")
    parser.add_argument("files", nargs="*", help="Fichiers de journaux à analyser.")
    parser.add_argument("--fixtures", action="store_true", help="Analyse les fixtures de generation/fixtures/.")
    parser.add_argument("--timeout", type=int, default=600, help="Délai maximal d'attente (secondes).")
    args = parser.parse_args()

    if args.fixtures:
        paths = sorted(FIXTURES_DIR.glob("*.log"))
    else:
        paths = [Path(f) for f in args.files]
    if not paths:
        parser.error("Aucun journal à analyser (fichiers ou --fixtures).")

    started = call("POST", f"/workflows/{WORKFLOW_NAME}/execute", {"input": {"logs": load_logs(paths)}})
    execution_id = started.get("id") or started.get("execution_id")
    if not execution_id:
        print("Réponse inattendue au démarrage :", json.dumps(started)[:500])
        return 1
    print(f"Exécution démarrée : {execution_id}")

    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        execution = call("GET", f"/workflows/executions/{execution_id}")
        status = str(execution.get("status", "")).upper()
        if status in {"COMPLETED", "SUCCEEDED", "SUCCESS"}:
            print(json.dumps(execution.get("result") or execution.get("output"), ensure_ascii=False, indent=2))
            return 0
        if status in {"FAILED", "ERROR", "TERMINATED", "CANCELLED", "CANCELED"}:
            print(f"Exécution en échec ({status}) :", json.dumps(execution)[:1000])
            return 1
        time.sleep(3)
    print("Délai dépassé en attendant la fin de l'exécution.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
