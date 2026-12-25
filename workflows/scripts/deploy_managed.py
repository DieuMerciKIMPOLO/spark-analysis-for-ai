"""Crée ou met à jour le déploiement géré du worker spark-log-analysis.

Méthode officielle sans pousser de code chez un hébergeur git :

1. l'archive `.tar.gz` du dossier `workflows/` est construite ;
2. `POST /v1/workflows/deployments/archives` (avec `name` et `size`)
   crée l'archive côté Mistral et retourne `archive_id`, `upload_url`
   et `upload_headers` ;
3. l'archive est téléversée sur l'URL signée (PUT, avec les en-têtes
   retournés) ;
4. `POST /v1/workflows/deployments` crée le déploiement avec
   `spec.archive_id` et `spec.dockerfile_path=Dockerfile`. Si le
   déploiement existe déjà (HTTP 409), repli sur
   `PATCH /v1/workflows/deployments/{name}` avec la nouvelle archive,
   en réincluant les références de secrets actuelles pour les
   préserver (redéploiement d'une nouvelle version du code).

Usage :

    MISTRAL_API_KEY=... python3 scripts/deploy_managed.py

Le déploiement créé s'appelle `spark-analysis-worker` — il est séparé
du déploiement `agentique-lab-incident-analysis` d'agentique-lab,
qui n'est pas touché. Le worker a besoin d'une clé API pour appeler le
modèle de classification depuis ses activités. Sur le déploiement
géré, le nom `MISTRAL_API_KEY` est réservé par la plateforme : le
secret doit y être exposé sous le nom `SPARK_MISTRAL_API_KEY`
(configuration du déploiement, console Mistral ou API) avant de
démarrer des exécutions. Le code lit `SPARK_MISTRAL_API_KEY` en
priorité et `MISTRAL_API_KEY` en repli (auto-hébergé / local).
"""

from __future__ import annotations

import io
import json
import os
import tarfile
import urllib.error
import urllib.request
from pathlib import Path

API_BASE = "https://api.mistral.ai/v1"
DEPLOYMENT_NAME = "spark-analysis-worker"
ROOT = Path(__file__).resolve().parents[1]
EXCLUDED = {"__pycache__", ".pytest_cache", ".venv", "tests", "scripts"}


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
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.loads(response.read().decode("utf-8"))


def redeploy(archive_id: str) -> dict:
    """Met à jour le déploiement existant avec une nouvelle archive.

    Le PATCH réinclut les références de secrets lues dans la spec
    actuelle, pour les préserver quelle que soit sa sémantique.
    """
    current = call("GET", f"/workflows/deployments/{DEPLOYMENT_NAME}")
    spec = (current.get("managed") or {}).get("spec") or {}
    secrets = [
        {"env_var_name": s["env_var_name"], "reference": s["reference"]}
        for s in (spec.get("secrets") or [])
    ]
    return call(
        "PATCH",
        f"/workflows/deployments/{DEPLOYMENT_NAME}",
        {
            "spec": {
                "archive_id": archive_id,
                "dockerfile_path": spec.get("dockerfile_path") or "Dockerfile",
                "secrets": secrets,
            }
        },
    )


def build_archive() -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for path in sorted(ROOT.rglob("*")):
            if any(part in EXCLUDED for part in path.parts):
                continue
            # Entrées de répertoires explicites : le constructeur
            # d'image Mistral en a besoin pour créer les fichiers.
            tar.add(path, arcname=str(path.relative_to(ROOT)))
    return buffer.getvalue()


def main() -> int:
    payload = build_archive()
    archive = call(
        "POST",
        "/workflows/deployments/archives",
        {"name": DEPLOYMENT_NAME, "size": len(payload)},
    )
    archive_id = archive.get("archive_id") or archive.get("id")
    upload_url = archive.get("upload_url") or archive.get("url")
    upload_headers = archive.get("upload_headers") or {}
    if not archive_id or not upload_url:
        print("Réponse inattendue à la création d'archive :", json.dumps(archive)[:500])
        return 1
    request = urllib.request.Request(
        upload_url,
        data=payload,
        method="PUT",
        headers={"Content-Type": "application/gzip", **upload_headers},
    )
    with urllib.request.urlopen(request, timeout=300) as response:
        print(f"Archive téléversée ({len(payload)} octets, HTTP {response.status}).")
    try:
        deployment = call(
            "POST",
            "/workflows/deployments",
            {"name": DEPLOYMENT_NAME, "spec": {"archive_id": archive_id, "dockerfile_path": "Dockerfile"}},
        )
        print("Déploiement créé :", json.dumps(deployment)[:500])
    except urllib.error.HTTPError as exc:
        if exc.code != 409:
            raise
        redeploy(archive_id)
        print(f"Déploiement existant mis à jour (PATCH, archive {archive_id}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
