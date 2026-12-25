"""Point d'entrée du worker Mistral Workflows spark-log-analysis.

Lancement local (worker auto-hébergé) :

    MISTRAL_API_KEY=... DEPLOYMENT_NAME=spark-analysis-worker python -m entrypoints.worker

(La clé peut aussi être fournie sous `SPARK_MISTRAL_API_KEY`, nom lu
en priorité : c'est celui du secret sur le déploiement géré, où
`MISTRAL_API_KEY` est réservé par la plateforme.)

(`DEPLOYMENT_NAME` est exigé par le SDK Mistral Workflows : un
identifiant stable pour ce déploiement de worker.)

Le worker enregistre le workflow `spark-log-analysis` auprès de
Mistral Workflows et exécute ses activités. La même image sert au
déploiement géré (voir scripts/deploy_managed.py).
"""

from __future__ import annotations

import asyncio

import mistralai.workflows as workflows

from workflows.spark_logs import SparkLogAnalysisWorkflow


async def main() -> None:
    await workflows.run_worker([SparkLogAnalysisWorkflow])


if __name__ == "__main__":
    asyncio.run(main())
