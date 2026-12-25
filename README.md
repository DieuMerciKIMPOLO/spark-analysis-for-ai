# spark-analysis-for-ai

Analyse des logs Spark par **Mistral Workflows** : Jupyter génère les
jobs, le Spark History Server conserve les logs, un petit backend les
récupère via l'API du History Server et les envoie au workflow Mistral,
qui les classifie avec le modèle Mistral. Résultat, pour chaque log :
une **fiche** — lien complet vers le log dans le Spark History,
classification (**vert** si propre, **erreur** sinon), et en cas
d'erreur la **cause** et la **solution** proposée. Les fiches alimentent
un **rapport journalier versionné**, consultable dans Confluence, via un
service de lecture et via l'API.

Architecture volontairement simple : des systèmes séparés, un petit
backend, **aucun frontend**, et **aucun moteur d'analyse local** — la
classification est faite par le modèle Mistral dans le workflow, ou
l'analyse échoue explicitement. Pas de repli silencieux.

## Architecture

```mermaid
flowchart LR
    subgraph Génération
        J[Jupyter + scripts<br/>jobs Spark] -->|event logs| H[(Spark History Server<br/>UI + API REST)]
    end
    subgraph Analyse
        B[Backend<br/>petit, sans frontend] -->|API REST /api/v1| H
        B -->|démarre l'exécution| W{{Workflow Mistral<br/>spark-log-analysis}}
        W -->|classification par log| M[Modèle Mistral]
        W -->|fiches| B
    end
    subgraph Sorties
        B -->|stocke| S[(SQLite<br/>fiches)]
        B -->|rapport du jour| R[[reports/AAAA-MM-JJ.md/.html]]
        R --> V[Conteneur rapports<br/>lecture web]
        B -->|API REST, si configuré| K[Confluence — profil confluence<br/>pages journalières]
        S --> A[API du backend<br/>/api/logs, /api/reports]
    end
```

| Composant | Rôle | Port |
|---|---|---|
| `jupyter-spark` | Génère de vrais logs Spark (notebooks + scénarios étiquetés) | 8888 (JupyterLab), 4040 (Spark UI pendant un job) |
| `spark-history` | Conserve les event logs, les rejoue (UI) et les sert (API REST) | 18080 |
| `backend` | Récupère les logs via l'API History, déclenche le workflow, stocke les fiches, génère le rapport | 8000 |
| `workflows/` (chez Mistral) | Workflow `spark-log-analysis` : classification de chaque log par le modèle | — |
| `rapports` | Sert les rapports journaliers en lecture | 8081 |
| `confluence` (profil `confluence`) | Confluence (Atlassian) : les mêmes rapports en pages, une par jour | 8090 |

## La fiche résultat

```json
{
  "app_id": "local-1766740320002",
  "name": "spark-analysis-executor-oom",
  "history_url": "http://localhost:18080/history/local-1766740320002/1",
  "status": "error",
  "error": "org.apache.spark.SparkException: Job aborted due to stage failure: Total size of serialized results of 1 tasks (1093.9 KiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)",
  "solution": "Réduire le volume collecté côté driver (agréger ou échantillonner dans Spark, take/limit) ou relever spark.driver.maxResultSize…"
}
```

`status` vaut `ok` (vert) ou `error` ; `error` et `solution` ne sont
renseignés qu'en cas d'erreur.

## Lancement pas à pas

Prérequis : Docker (avec Compose) et une clé API Mistral.

```bash
git clone https://github.com/DieuMerciKIMPOLO/spark-analysis-for-ai
cd spark-analysis-for-ai
cp .env.example .env   # puis renseigner MISTRAL_API_KEY dans .env
```

### 1. Démarrer le workflow Mistral (une fois)

Le workflow doit être en ligne avant toute analyse, au choix :

```bash
# Worker auto-hébergé (terminal dédié)
cd workflows && pip install .
MISTRAL_API_KEY=<votre clé> DEPLOYMENT_NAME=spark-analysis-worker python -m entrypoints.worker
```

ou déploiement géré chez Mistral (voir `workflows/README.md`) :

```bash
MISTRAL_API_KEY=<votre clé> python3 workflows/scripts/deploy_managed.py
```

### 2. Démarrer la pile

```bash
docker compose up -d
# optionnel : Confluence des rapports
docker compose --profile confluence up -d
```

### 3. Générer des logs

Ouvrir JupyterLab (http://localhost:8888, jeton `JUPYTER_TOKEN` du
`.env`, fictif par défaut) et exécuter les notebooks de
`generation/notebooks/` — ou, dans le conteneur :

```bash
docker compose exec jupyter-spark \
  python3 /home/jovyan/work/spark-analysis/scenarios/run_scenario.py all
```

Les jobs apparaissent ensuite dans le Spark History Server
(http://localhost:18080).

### 4. Lancer une analyse

```bash
curl -X POST http://localhost:8000/api/analyze
```

Le backend récupère les applications terminées et leurs event logs via
l'API du History Server, en extrait les signaux utiles, démarre
l'exécution du workflow `spark-log-analysis`, attend les fiches,
les stocke et régénère le rapport du jour.

Sans `MISTRAL_API_KEY` côté backend, l'appel répond **503** avec un
message explicite — aucune analyse de substitution n'est produite.

### 5. Lire les résultats

- **API** : `GET /api/logs`, `GET /api/logs?status=error`,
  `GET /api/logs/{app_id}`, `GET /api/reports`,
  `GET /api/reports/{AAAA-MM-JJ}` — documentation interactive sur
  http://localhost:8000/docs, OpenAPI sur `/openapi.json`.
- **Rapports web** : http://localhost:8081 (index + un rapport par jour),
  ou http://localhost:8000/reports/ sur le backend lui-même.
- **Confluence** (si le profil est démarré et configuré, voir
  ci-dessous) : http://localhost:8090 — la page du jour, publiée
  automatiquement par le backend après chaque analyse.

### Publication automatique dans Confluence

Après chaque `POST /api/analyze`, le backend publie la page du jour
dans **Confluence** (le produit Atlassian, en conteneur dans la pile)
via son **API REST** : la page « Rapport d'analyse Spark — <date> »
est créée dans l'espace choisi si elle est absente, mise à jour
(version incrémentée, comme l'exige l'API) si elle existe. Le contenu
est le rapport du jour, converti du Markdown vers le format de
stockage Confluence (XHTML) par une conversion simple et assumée :
titres, paragraphes, listes à puces, gras, italique, code en ligne et
liens — tout ce que les rapports contiennent, rien de plus. La
réponse de l'analyse porte un champ `confluence` explicite :
`published`, `updated`, `skipped` (identifiants incomplets) ou
`error` (Confluence injoignable ou en erreur) — **l'analyse réussit
dans tous les cas**, Confluence n'est jamais un point de blocage.

Mise en route, une seule fois :

1. Démarrer le profil : `docker compose --profile confluence up -d`
   (le backend n'en dépend pas : la pile par défaut ne le démarre
   pas). Confluence est lourd : compter quelques minutes au premier
   démarrage.
2. Ouvrir http://localhost:8090 et passer l'assistant
   d'installation : Confluence demande une **clé de licence** — une
   clé d'évaluation gratuite s'obtient chez Atlassian (compte
   Atlassian requis). La base PostgreSQL du conteneur
   `confluence-db` est déjà configurée (variables `ATL_*` du
   Compose) ; créer ensuite le compte administrateur.
3. Créer un **espace** pour les rapports (par exemple la clé
   `SPARK`) et, si souhaité, une page parente pour les ranger.
4. Créer le compte du backend (ou utiliser un compte existant) et
   son jeton : jeton d'accès personnel (Profil → *Personal Access
   Tokens*) ou mot de passe du compte. Le compte doit pouvoir créer
   et modifier des pages dans l'espace.
5. Renseigner `.env` : `CONFLUENCE_USER`, `CONFLUENCE_API_TOKEN`,
   `CONFLUENCE_SPACE_KEY` — et en option `CONFLUENCE_PARENT_TITLE` ;
   `CONFLUENCE_BASE_URL` a un défaut adapté à la pile
   (voir `.env.example`).
6. Redémarrer le backend : `docker compose up -d backend`.

À partir de là, chaque analyse publie ou met à jour la page du jour,
sans aucune intervention.

## Consultation en langage naturel (Mistral Vibe) — terrain préparé

L'API expose un **OpenAPI propre** (`/openapi.json`) décrivant les
fiches et les rapports : c'est la surface qu'un agent Mistral
(Vibe / Le Chat, via un connecteur d'API ou un outil) interrogerait
pour répondre à des questions comme « quels logs sont en erreur
aujourd'hui ? » (`GET /api/logs?status=error`), « lesquels sont en bon
état ? » (`GET /api/logs?status=ok`) ou « montre-moi le rapport
d'hier » (`GET /api/reports/{date}`). **Ce branchement n'est pas fait
dans la v0.1.0** : il reste à publier l'agent côté Mistral et à le
relier à l'API déployée.

## Développement et tests

```bash
pip install -e "backend[dev]" -e "workflows[dev]"
python -m pytest backend/tests workflows/tests -q                    # tout
python -m pytest backend/tests workflows/tests -m "not integration"  # unitaires (56)
python -m pytest backend/tests -m integration                       # intégration (8)
```

- **Tests unitaires (56)** : client History sur fixtures HTTP, extraction
  d'extraits d'event logs, prompt et parsing de la classification,
  génération de rapports, client de workflow, client Confluence (transport
  simulé : création, mise à jour, conversion Markdown → XHTML, erreurs),
  configuration, endpoints
  pris isolément.
- **Tests d'intégration (8)** : chaîne complète sur HTTP réel local —
  faux Spark History Server (fixtures) → backend → fausse API Mistral
  Workflows exécutant la vraie logique de classification (seul le
  transport chat est simulé, étiqueté stub de test) → fiches stockées →
  rapport journalier → endpoints `/api/logs` et `/api/reports` vérifiés
  de bout en bout, publication dans un faux Confluence REST (création
  puis mise à jour de la page du jour, Confluence injoignable ou sans
  identifiants →
  analyse réussie avec statut explicite), plus les chemins d'erreur
  explicites (History injoignable → 502, workflow en échec → 502).

La CI GitHub Actions exécute les deux niveaux et valide le Compose.

## Validation réelle de la v0.1.0

- **Classification par le vrai modèle Mistral** (`mistral-small-latest`,
  API chat du connecteur) sur les 4 fixtures de `generation/fixtures/` :
  **4/4 conformes** aux étiquettes — nominal au vert, shuffle/spill au
  vert (job réussi avec avertissements), fichier absent en erreur
  (« Path does not exist », solution : vérifier le chemin), et
  dépassement mémoire en erreur (« java.lang.OutOfMemoryError: Java
  heap space », solution : augmenter la mémoire) — précisément le cas
  que l'analyse par règles locales d'agentique-lab v0.8.0 avait raté.
- **Workflow hébergé** : le déploiement géré séparé
  `spark-analysis-worker` a été créé, construit et démarré sur Mistral
  Workflows, et le workflow `spark-log-analysis` y est enregistré
  (le déploiement `agentique-lab-incident-analysis` n'a pas été
  touché). Une exécution réelle a été lancée le 25 décembre 2026
  (identifiant `1abe7da445c25dfc9852fb70364fd48b0296ebef310e57708365a13a73c8d900`) :
  elle a traversé toute la mécanique (démarrage, activité
  `classify_log`, 3 tentatives) puis échoué **explicitement**, comme
  conçu, avec l'erreur « MISTRAL_API_KEY absente dans l'environnement
  du worker : classification impossible (aucun repli local) » — le
  worker hébergé n'a pas de clé Mistral propre. **Reste à faire pour
  une exécution hébergée complète** : attacher la clé API Mistral
  comme secret du déploiement `spark-analysis-worker` (console
  Mistral), puis relancer une exécution. Le backend et le script
  `workflows/scripts/run_analysis.py` utilisent l'enveloppe réelle de
  l'API, vérifiée à cette occasion (`{"input": {...}}`, réponse avec
  `execution_id`).
- Deux pièges réels rencontrés et corrigés pendant cette validation :
  l'archive du déploiement doit contenir les entrées de répertoires
  explicites, et `httpx` ne doit pas être importé en tête du module du
  workflow (le bac à sable Temporal le réimporte et l'interdit) — il
  est importé dans l'activité.

## Limites de la v0

- Le worker hébergé n'a pas encore de clé Mistral propre : tant que le
  secret `MISTRAL_API_KEY` n'est pas attaché au déploiement
  `spark-analysis-worker`, une exécution hébergée échoue
  explicitement dans l'activité (voir « Validation réelle »).
- Déclenchement manuel (`POST /api/analyze`) ; les triggers planifiés
  Mistral Workflows sont la suite naturelle (rapport quotidien
  automatique).
- Consultation Vibe non branchée (voir ci-dessus).
- Spark en `local[*]` dans un conteneur unique : signatures de logs
  réelles, exécution non distribuée ; l'exécution des scénarios dans
  le conteneur est une étape manuelle documentée (image ~1,7 Go), hors CI.
- Le scénario `executor-oom` échoue de façon déterministe dans
  Spark, sans dépendre de la RAM de la machine : il plafonne
  `spark.driver.maxResultSize` à 1 Mio et collecte un résultat très
  supérieur, ce qui avorte le job (`JobFailed` inscrit dans l'event
  log). L'ancien mécanisme (collecte de ~2 Go vers un driver à
  512 Mo) pouvait être absorbé par l'hôte et ne laisser aucune trace
  d'échec dans l'event log — constaté en conditions réelles.

## Arborescence

```text
generation/   Jupyter/Spark : scénarios, notebooks, conf, fixtures
backend/      API FastAPI : history_client, eventlog, workflow_client,
              confluence_client, store, reports, main — tests unitaires
              et intégration
workflows/    Workflow Mistral spark-log-analysis : code, worker,
              scripts (déploiement géré, exécution manuelle), tests
reports/      Rapports journaliers générés (un .md et un .html par jour)
docker-compose.yml   Pile complète (jupyter, history, backend, rapports, confluence en profil)
```
