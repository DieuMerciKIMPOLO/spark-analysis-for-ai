# Changelog

## [0.1.0] — 2026-12-25

Version zéro du projet : la chaîne complète, simple, de bout en bout.

### Contenu

- **Génération** (`generation/`) : conteneur Jupyter + PySpark et Spark
  History Server (Docker Compose) ; 4 scénarios étiquetés produisant de
  vrais logs Spark (nominal, dépassement mémoire executor, fichier
  absent, warnings shuffle/spill), notebooks et lanceur de scénarios ;
  fixtures de logs pour les validations hors conteneur.
- **Backend** (`backend/`, FastAPI, aucun frontend) : client de l'API
  REST du Spark History Server (applications + téléchargement des event
  logs), extraction d'extraits d'event logs, déclenchement du workflow
  Mistral, stockage SQLite des fiches, génération du rapport journalier
  (Markdown + HTML). API : `GET /api/health`, `POST /api/analyze`,
  `GET /api/logs` (filtre `status=ok|error`), `GET /api/logs/{app_id}`,
  `GET /api/reports`, `GET /api/reports/{date}`, rapports statiques
  sous `/reports/`, OpenAPI sur `/docs` et `/openapi.json`.
- **Workflow Mistral** (`workflows/`) : workflow `spark-log-analysis`
  (SDK Mistral Workflows) — classification de chaque log par le modèle
  Mistral (prompt structuré, sortie JSON validée : statut `ok`/`error`,
  cause, solution) ; worker auto-hébergé ou déploiement géré
  `spark-analysis-worker` (script d'archives fourni). **Aucun moteur
  d'analyse local, aucun repli silencieux** : toute défaillance est une
  erreur explicite.
- **Rapports** : fichiers journaliers versionnés par date dans
  `reports/`, servis par un conteneur de lecture (`rapports`, nginx) ;
  profil Compose `wiki` optionnel avec Wiki.js pointé sur le même
  dossier.
- **Tests** : 30 tests unitaires (client History, extraction d'event
  logs, prompt/parsing de classification, génération de rapports,
  client de workflow, endpoints isolés) et 3 tests d'intégration de la
  chaîne complète (faux History Server HTTP → backend → fausse API
  Mistral Workflows exécutant la vraie logique de classification avec
  transport chat simulé étiqueté test → fiches → rapport → API),
  exécutés en CI GitHub Actions avec la validation du Compose.

### Validation réelle

- Classification par le vrai modèle Mistral (`mistral-small-latest`,
  API chat) sur les 4 fixtures : 4/4 conformes aux étiquettes, dont le
  dépassement mémoire correctement classé en erreur avec sa cause
  (`java.lang.OutOfMemoryError: Java heap space`) et une solution.
- Workflow hébergé : déploiement géré `spark-analysis-worker` créé et
  actif, workflow `spark-log-analysis` enregistré ; exécution réelle
  `1abe7da445c25dfc9852fb70364fd48b0296ebef310e57708365a13a73c8d900`
  menée jusqu'à l'activité `classify_log`, en échec explicite faute de
  `MISTRAL_API_KEY` dans l'environnement du worker hébergé (aucun
  repli local, comme conçu). Pour une exécution complète : attacher
  la clé Mistral comme secret du déploiement, puis relancer.

### Limites connues

- Pas de déclenchement planifié (triggers) : l'analyse se lance via
  `POST /api/analyze`.
- La consultation en langage naturel type Mistral Vibe n'est pas
  branchée : l'API expose un OpenAPI propre, prêt à être interrogé par
  un agent (voir le README).
- Spark tourne en `local[*]` dans un conteneur unique : les signatures
  de logs sont réelles, l'exécution n'est pas distribuée.
