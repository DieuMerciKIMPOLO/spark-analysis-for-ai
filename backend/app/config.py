"""Configuration du backend, lue depuis l'environnement."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    # Base publique du Spark History Server (interface web), utilisée
    # pour construire le lien complet vers chaque log.
    history_base_url: str = "http://localhost:18080"
    # Base de l'API REST du History Server (peut différer de l'URL
    # publique dans Docker : le service s'appelle spark-history).
    history_api_url: str = "http://localhost:18080"
    mistral_api_base: str = "https://api.mistral.ai/v1"
    mistral_api_key: str = ""
    mistral_workflow_name: str = "spark-log-analysis"
    workflow_timeout_s: int = 600
    reports_dir: Path = Path("reports")
    db_path: Path = Path("data/spark-analysis.db")
    max_log_chars: int = 12_000
    # Publication automatique des rapports dans Confluence (optionnelle :
    # sans identifiants complets, l'analyse réussit et la publication
    # est ignorée).
    confluence_base_url: str = "http://confluence:8090"
    confluence_user: str = ""
    confluence_api_token: str = ""
    confluence_space_key: str = ""
    confluence_parent_title: str = ""
    confluence_timeout_s: int = 5

    @property
    def workflow_configured(self) -> bool:
        return bool(self.mistral_api_key.strip())

    @property
    def confluence_configured(self) -> bool:
        # Même règle que le client : jeton + espace requis, utilisateur
        # optionnel (Basic avec, Bearer sans).
        return bool(self.confluence_api_token.strip() and self.confluence_space_key.strip())


def load_settings() -> Settings:
    return Settings(
        history_base_url=os.environ.get("HISTORY_BASE_URL", "http://localhost:18080").rstrip("/"),
        history_api_url=os.environ.get("HISTORY_API_URL", os.environ.get("HISTORY_BASE_URL", "http://localhost:18080")).rstrip("/"),
        mistral_api_base=os.environ.get("MISTRAL_API_BASE", "https://api.mistral.ai/v1").rstrip("/"),
        # Même ordre que le worker hébergé : SPARK_MISTRAL_API_KEY en
        # priorité (nom imposé par le déploiement géré Mistral, où
        # MISTRAL_API_KEY est réservé), MISTRAL_API_KEY en repli.
        mistral_api_key=os.environ.get("SPARK_MISTRAL_API_KEY", "").strip()
        or os.environ.get("MISTRAL_API_KEY", ""),
        mistral_workflow_name=os.environ.get("MISTRAL_WORKFLOW_NAME", "spark-log-analysis"),
        workflow_timeout_s=int(os.environ.get("WORKFLOW_TIMEOUT_S", "600")),
        reports_dir=Path(os.environ.get("REPORTS_DIR", "reports")),
        db_path=Path(os.environ.get("DB_PATH", "data/spark-analysis.db")),
        max_log_chars=int(os.environ.get("MAX_LOG_CHARS", "12000")),
        confluence_base_url=os.environ.get("CONFLUENCE_BASE_URL", "http://confluence:8090").rstrip("/"),
        confluence_user=os.environ.get("CONFLUENCE_USER", ""),
        confluence_api_token=os.environ.get("CONFLUENCE_API_TOKEN", ""),
        confluence_space_key=os.environ.get("CONFLUENCE_SPACE_KEY", ""),
        confluence_parent_title=os.environ.get("CONFLUENCE_PARENT_TITLE", ""),
        confluence_timeout_s=int(os.environ.get("CONFLUENCE_TIMEOUT_S", "5")),
    )
