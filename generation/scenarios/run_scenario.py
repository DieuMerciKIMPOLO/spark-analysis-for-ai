"""Lanceur de scénarios Spark — un processus dédié par scénario.

Usage (dans le conteneur Jupyter, ou tout environnement avec PySpark) :

    python3 run_scenario.py nominal|executor-oom|fichier-absent|shuffle-spill|all

Chaque scénario tourne dans son **propre processus Spark** (comme un vrai
job soumis à un cluster) afin de pouvoir fixer sa mémoire et sa
configuration de journalisation :

- les **event logs** Spark sont écrits dans `SPARK_EVENT_LOG_DIR`
  (consultables ensuite dans le Spark History Server et via son API) ;
- le **journal du driver** (log4j2) est écrit dans
  `SPARK_LOG_DIR/<scénario>.log` grâce au fichier
  `conf/log4j2-scenario.properties` passé en option JVM ;
- le fichier `SPARK_LOG_DIR/labels.json` est mis à jour avec l'étiquette
  du scénario et le statut réel de l'exécution.

Le code de sortie vaut 0 si l'issue réelle correspond à l'issue attendue
(un échec de job est donc un **succès** pour les scénarios d'erreur),
1 sinon.

Chaque scénario peut déclarer une configuration Spark propre
(`spark_conf` dans `SCENARIOS`, appliquée telle quelle à la session) :
`executor-oom` plafonne ainsi `spark.driver.maxResultSize` pour échouer
dans Spark de façon déterministe (`JobFailed` dans l'event log), sans
dépendre de la RAM de la machine ni risquer de tuer la JVM.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from jobs import JOBS, SCENARIOS  # noqa: E402

BASE_DIR = Path(__file__).resolve().parents[1]
DEFAULT_LOG_DIR = BASE_DIR / "data" / "logs"
DEFAULT_EVENT_DIR = BASE_DIR / "data" / "spark-events"
LOG4J_CONF = BASE_DIR / "conf" / "log4j2-scenario.properties"


def _update_labels(log_dir: Path, scenario_id: str, status: str, duration_s: float) -> None:
    labels_path = log_dir / "labels.json"
    labels: dict = {}
    if labels_path.is_file():
        try:
            labels = json.loads(labels_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            labels = {}
    entry = dict(SCENARIOS[scenario_id])
    entry.pop("driver_memory", None)
    entry.pop("spark_conf", None)
    entry.update({"last_run_status": status, "last_run_duration_s": round(duration_s, 1)})
    labels[scenario_id] = entry
    labels_path.write_text(json.dumps(labels, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _write_all_labels(log_dir: Path) -> None:
    """Régénère `labels.json` avec les seules étiquettes attendues."""
    labels = {}
    for scenario_id, meta in SCENARIOS.items():
        entry = dict(meta)
        entry.pop("driver_memory", None)
        entry.pop("spark_conf", None)
        labels[scenario_id] = entry
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / "labels.json").write_text(json.dumps(labels, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def run_scenario(scenario_id: str, log_dir: Path, event_dir: Path) -> bool:
    """Exécute un scénario ; retourne True si l'issue correspond à l'étiquette."""
    from pyspark.sql import SparkSession

    meta = SCENARIOS[scenario_id]
    log_dir.mkdir(parents=True, exist_ok=True)
    event_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{scenario_id}.log"
    extra_options = f"-Dlog4j2.configurationFile={LOG4J_CONF} -Dscenario.log.path={log_file}"
    builder = (
        SparkSession.builder.appName(f"spark-analysis-{scenario_id}")
        .master("local[*]")
        .config("spark.driver.memory", meta["driver_memory"])
        .config("spark.executor.memory", meta["driver_memory"])
        .config("spark.driver.extraJavaOptions", extra_options)
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", f"file://{event_dir}")
        .config("spark.sql.shuffle.partitions", "4")
    )
    for conf_key, conf_value in meta.get("spark_conf", {}).items():
        builder = builder.config(conf_key, conf_value)
    spark = builder.getOrCreate()
    started = time.monotonic()
    status = "success"
    try:
        message = JOBS[scenario_id](spark)
        print(f"[{scenario_id}] {message}")
    except Exception as exc:  # l'échec fait partie des scénarios d'erreur
        status = "failed"
        print(f"[{scenario_id}] échec du job : {type(exc).__name__}: {exc}", file=sys.stderr)
    finally:
        spark.stop()
    duration = time.monotonic() - started
    _update_labels(log_dir, scenario_id, status, duration)
    expected = meta["expected_outcome"]
    outcome_ok = (status == "success") == (expected == "success")
    print(f"[{scenario_id}] statut={status} attendu={expected} conforme={outcome_ok} durée={duration:.1f}s")
    print(f"[{scenario_id}] journal : {log_file}")
    return outcome_ok


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lance un scénario Spark étiqueté de génération de logs.")
    parser.add_argument("scenario", choices=[*SCENARIOS, "all"], help="Scénario à exécuter, ou « all ».")
    parser.add_argument("--labels-only", action="store_true", help="Régénère labels.json sans exécuter de job.")
    args = parser.parse_args(argv)

    log_dir = Path(os.environ.get("SPARK_LOG_DIR", str(DEFAULT_LOG_DIR)))
    event_dir = Path(os.environ.get("SPARK_EVENT_LOG_DIR", str(DEFAULT_EVENT_DIR)))
    if args.labels_only:
        _write_all_labels(log_dir)
        print(f"Étiquettes régénérées : {log_dir / 'labels.json'}")
        return 0
    scenario_ids = list(SCENARIOS) if args.scenario == "all" else [args.scenario]
    results = [run_scenario(scenario_id, log_dir, event_dir) for scenario_id in scenario_ids]
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
