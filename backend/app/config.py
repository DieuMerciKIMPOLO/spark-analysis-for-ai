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

    @property
    def workflow_configured(self) -> bool:
        return bool(self.mistral_api_key.strip())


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
    )
