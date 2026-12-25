# Workflow Mistral — spark-log-analysis

Workflow [Mistral Workflows](https://docs.mistral.ai/studio/workflows) qui
fait **toute l'analyse** de spark-analysis-for-ai : il reçoit les logs
Spark récupérés par le backend (via l'API REST du Spark History Server),
les classe **un par un avec le modèle Mistral** et retourne les fiches.

## Contrat

Entrée (`AnalysisInput`) : une liste de logs
`{app_id, name, history_url, log_text}`.

Sortie (`AnalysisOutput`) : une liste de fiches, une par log :

- `status = "ok"` — le log est propre (vert) ;
- `status = "error"` — le log est en erreur, avec `error` (la cause) et
  `solution` (la piste de correction).

La logique prompt + parsing vit dans `workflows/classification.py`
(fonctions pures, testées unitairement dans `tests/`). L'activité
`classify_log` appelle le chat Mistral (`MISTRAL_MODEL`, par défaut
`mistral-small-latest`) avec la clé lue dans l'environnement du
worker : `SPARK_MISTRAL_API_KEY` en priorité, `MISTRAL_API_KEY` en
repli. **Aucun repli local** : clé absente, modèle injoignable ou
réponse hors contrat = l'exécution échoue explicitement.

Le workflow est volontairement minimal : aucune approbation, aucun
signal, aucun attribut de tracing personnalisé.

## Lancer le worker en local (auto-hébergé)

```bash
cd workflows
pip install .
MISTRAL_API_KEY=<votre clé> python -m entrypoints.worker
```

Le worker enregistre `spark-log-analysis` auprès de Mistral Workflows.
Le backend (ou `scripts/run_analysis.py`) peut alors démarrer des
exécutions.

## Déploiement géré (managed deployment)

```bash
MISTRAL_API_KEY=<votre clé> python3 scripts/deploy_managed.py
```

Crée un déploiement nommé **`spark-analysis-worker`** (séparé de tout
autre projet) par l'API d'archives : création de l'archive, téléversement
du `.tar.gz`, création du déploiement avec le `Dockerfile` du dossier.
Le worker a besoin d'une clé API dans son environnement pour appeler
le modèle depuis ses activités. Sur le déploiement géré, le nom
`MISTRAL_API_KEY` est **réservé par la plateforme** : le secret doit
y être exposé sous le nom **`SPARK_MISTRAL_API_KEY`** dans la
configuration du déploiement, avant de lancer des exécutions.

## Exécuter une analyse à la main

```bash
MISTRAL_API_KEY=<votre clé> python3 scripts/run_analysis.py --fixtures
```

Analyse les journaux de `generation/fixtures/` et affiche les fiches
retournées par le workflow.
