"""Backend spark-analysis-for-ai — petit et sans frontend.

Rôles, et seulement ceux-là :

1. récupérer les applications et leurs logs via l'API REST du Spark
   History Server (`history_client`, `eventlog`) ;
2. déclencher l'analyse par le workflow Mistral `spark-log-analysis`
   (`workflow_client`) — la classification est faite par le modèle,
   dans le workflow, jamais ici ;
3. stocker les fiches (`store`) et générer le rapport journalier
   (`reports`), consultable via cette API et via les fichiers servis
   par le conteneur `rapports` ;
4. publier la page du jour dans Confluence (`confluence_client`)
   quand les identifiants Confluence sont configurés — échec doux et
   explicite (champ `confluence` de la réponse), jamais bloquant.

Erreurs explicites : History injoignable → 502 ; workflow non
configuré → 503 ; exécution en échec → 502. Aucun repli local.
"""

from __future__ import annotations

from datetime import date as date_type
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from app.config import Settings, load_settings
from app.eventlog import extract_excerpt
from app.history_client import HistoryClient, HistoryError, latest_completed_attempt
from app.reports import build_html, build_index_html, build_markdown
from app.store import Store
from app.confluence_client import ConfluenceClient
from app.workflow_client import MistralWorkflowClient, WorkflowError, WorkflowNotConfigured


def create_app(
    settings: Settings | None = None,
    history: HistoryClient | None = None,
    workflow: MistralWorkflowClient | None = None,
    confluence: ConfluenceClient | None = None,
) -> FastAPI:
    settings = settings or load_settings()
    history = history or HistoryClient(settings.history_api_url, settings.history_base_url)
    workflow = workflow or MistralWorkflowClient(
        settings.mistral_api_base,
        settings.mistral_api_key,
        settings.mistral_workflow_name,
        timeout_s=settings.workflow_timeout_s,
    )
    confluence = confluence or ConfluenceClient(
        settings.confluence_base_url,
        settings.confluence_user,
        settings.confluence_api_token,
        settings.confluence_space_key,
        parent_title=settings.confluence_parent_title,
        timeout_s=settings.confluence_timeout_s,
    )
    store = Store(settings.db_path)
    reports_dir = settings.reports_dir
    reports_dir.mkdir(parents=True, exist_ok=True)

    app = FastAPI(
        title="spark-analysis-for-ai",
        version="0.1.0",
        description=(
            "Analyse des logs Spark par Mistral Workflows. "
            "L'API expose les données traitées par le workflow : "
            "pour chaque log, son lien Spark History, sa classification "
            "(ok = vert, error), et en cas d'erreur la cause et la solution."
        ),
    )
    app.state.settings = settings
    app.state.store = store

    @app.get("/api/health")
    def health() -> dict:
        return {
            "status": "ok",
            "history_api_url": settings.history_api_url,
            "history_base_url": settings.history_base_url,
            "workflow": settings.mistral_workflow_name,
            "workflow_configured": settings.workflow_configured,
            "confluence_configured": settings.confluence_configured,
        }

    @app.post("/api/analyze")
    def analyze() -> dict:
        """Récupère les logs du History Server et lance le workflow Mistral."""
        try:
            applications = history.list_applications()
        except HistoryError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        logs: list[dict] = []
        skipped: list[str] = []
        for application in applications:
            attempt = latest_completed_attempt(application)
            if attempt is None:
                skipped.append(str(application.get("id", "?")))
                continue
            app_id = str(application["id"])
            # Pas de valeur par défaut fictive : une tentative de mode
            # local n'a pas d'attemptId, et le History Server répond
            # 404 à tout segment de tentative inventé.
            attempt_id = attempt.get("attemptId")
            name = str(application.get("name", app_id))
            try:
                event_log = history.download_event_log(app_id, attempt_id)
            except HistoryError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            logs.append(
                {
                    "app_id": app_id,
                    "name": name,
                    "history_url": history.history_url(app_id, attempt_id),
                    "log_text": extract_excerpt(event_log, name, settings.max_log_chars),
                }
            )
        if not logs:
            return {
                "analyzed": 0,
                "skipped": skipped,
                "fiches": [],
                "confluence": {"status": "skipped", "detail": "Aucun log analysé : aucun rapport à publier."},
            }
        try:
            fiches = workflow.analyze(logs)
        except WorkflowNotConfigured as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except WorkflowError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

        report_date = date_type.today().isoformat()
        store.upsert_fiches(fiches, report_date)
        day_fiches = store.list_fiches(report_date=report_date)
        markdown = _write_report(report_date, day_fiches)
        # Publication Confluence après l'écriture des fichiers : un
        # échec de Confluence (absent, éteint, non configuré) ne fait
        # jamais échouer l'analyse — statut rapporté dans la réponse.
        confluence_status = confluence.publish_report(report_date, markdown)
        return {
            "analyzed": len(fiches),
            "skipped": skipped,
            "report_date": report_date,
            "fiches": fiches,
            "confluence": confluence_status,
        }

    def _write_report(report_date: str, fiches: list[dict]) -> str:
        ok_count = sum(1 for f in fiches if f["status"] == "ok")
        error_count = len(fiches) - ok_count
        store.save_report(report_date, len(fiches), ok_count, error_count)
        markdown = build_markdown(report_date, fiches)
        (reports_dir / f"{report_date}.md").write_text(markdown, encoding="utf-8")
        (reports_dir / f"{report_date}.html").write_text(build_html(report_date, fiches), encoding="utf-8")
        (reports_dir / "index.html").write_text(build_index_html(store.list_reports()), encoding="utf-8")
        return markdown

    @app.get("/api/logs")
    def list_logs(
        status: str | None = Query(default=None, pattern="^(ok|error)$"),
        report_date: str | None = None,
    ) -> list[dict]:
        return store.list_fiches(status=status, report_date=report_date)

    @app.get("/api/logs/{app_id}")
    def get_log(app_id: str) -> dict:
        fiche = store.get_fiche(app_id)
        if fiche is None:
            raise HTTPException(status_code=404, detail=f"Aucune fiche pour l'application {app_id}.")
        return fiche

    @app.get("/api/reports")
    def list_reports() -> list[dict]:
        return [
            {**r, "markdown_url": f"/reports/{r['date']}.md", "html_url": f"/reports/{r['date']}.html"}
            for r in store.list_reports()
        ]

    @app.get("/api/reports/{report_date}")
    def get_report(report_date: str) -> dict:
        report = store.get_report(report_date)
        if report is None:
            raise HTTPException(status_code=404, detail=f"Aucun rapport pour le {report_date}.")
        markdown_path = reports_dir / f"{report_date}.md"
        return {
            **report,
            "markdown_url": f"/reports/{report_date}.md",
            "html_url": f"/reports/{report_date}.html",
            "markdown": markdown_path.read_text(encoding="utf-8") if markdown_path.is_file() else None,
            "fiches": store.list_fiches(report_date=report_date),
        }

    @app.get("/", response_class=HTMLResponse)
    def root() -> str:
        return (
            "<h1>spark-analysis-for-ai — backend</h1>"
            "<p>Pas de frontend : la documentation interactive de l'API est sur "
            '<a href="/docs">/docs</a> (OpenAPI : <a href="/openapi.json">/openapi.json</a>), '
            "les rapports journaliers sur <a href=\"/reports/\">/reports/</a>.</p>"
        )

    if reports_dir.is_dir():
        # html=True : /reports/ sert index.html (l'index des rapports),
        # en plus des fichiers individuels (/reports/<date>.html, .md).
        app.mount("/reports", StaticFiles(directory=str(reports_dir), html=True), name="reports")
    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
