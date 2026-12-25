"""Jobs Spark des scénarios étiquetés de génération de logs.

Chaque job est court, tourne en mode local dans le conteneur Jupyter et
produit de **vrais logs Spark** (event logs pour le History Server, journal
du driver). L'issue de chaque scénario est connue d'avance : c'est
l'étiquette qui sert à évaluer l'analyse (`labels.json`, voir
`run_scenario.py`).

`pyspark` n'est importé que dans les fonctions de job : ce module reste
importable sans Spark pour lire les métadonnées des scénarios.
"""

from __future__ import annotations

SCENARIOS: dict[str, dict] = {
    "nominal": {
        "description": "Job nominal — agrégation simple, aucun incident attendu",
        "expected_outcome": "success",
        "expected_category": None,
        "expected_level": "none",
        "driver_memory": "1g",
    },
    "executor-oom": {
        "description": "Dépassement mémoire — collecte d'un résultat très supérieur au plafond spark.driver.maxResultSize du driver",
        "expected_outcome": "error",
        "expected_category": "spark_executor_oom",
        "expected_level": "error",
        "driver_memory": "512m",
        "spark_conf": {"spark.driver.maxResultSize": "1m"},
    },
    "fichier-absent": {
        "description": "Fichier d'entrée absent — lecture d'un chemin Parquet inexistant",
        "expected_outcome": "error",
        "expected_category": "missing_path",
        "expected_level": "error",
        "driver_memory": "1g",
    },
    "shuffle-spill": {
        "description": "Shuffle déséquilibré — clé chaude, spill disque et avertissements attendus",
        "expected_outcome": "success",
        "expected_category": None,
        "expected_level": "warning",
        "driver_memory": "1g",
    },
}


def job_nominal(spark) -> str:
    """Agrégation simple sur des données générées : doit réussir."""
    from pyspark.sql import functions as F

    frame = spark.range(0, 200_000).withColumn("groupe", (F.col("id") % 20).cast("string"))
    result = frame.groupBy("groupe").agg(F.count("*").alias("lignes"), F.sum("id").alias("somme"))
    total = result.agg(F.sum("lignes")).collect()[0][0]
    assert total == 200_000
    return f"agrégation terminée : {total} lignes"


def job_executor_oom(spark) -> str:
    """Provoque un échec mémoire du driver, inscrit dans l'event log.

    Le scénario plafonne `spark.driver.maxResultSize` à 1 Mio (voir
    `SCENARIOS`) puis collecte un résultat très supérieur (~200 Mio de
    chaînes triées). Dès que la taille sérialisée des résultats reçus
    par le driver dépasse le plafond, Spark avorte le job avec une
    `SparkException` (« Total size of serialized results ... is bigger
    than spark.driver.maxResultSize »), inscrite dans l'event log en
    `SparkListenerJobEnd` → `JobFailed` (et en `Failure Reason` du
    stage).

    Mécanisme déterministe : le contrôle porte sur la taille mesurée
    par Spark à la réception des résultats, pas sur la RAM de la
    machine. L'ancien mécanisme (collecte de ~2 Go vers un driver à
    512 Mo) pouvait être absorbé par l'hôte et ne laisser aucune trace
    d'échec dans l'event log — constaté en conditions réelles : 3 jobs
    `JobSucceeded`, application terminée proprement, donc classée
    « ok » à juste titre par l'analyse.
    """
    from pyspark.sql import functions as F

    frame = spark.range(0, 200_000).withColumn("charge", F.repeat(F.lit("x"), 1_000))
    collected = frame.orderBy(F.rand(42)).collect()
    return f"collecte terminée (inattendu) : {len(collected)} lignes"


def job_fichier_absent(spark) -> str:
    """Lit un chemin qui n'existe pas : `AnalysisException: Path does not exist`."""
    frame = spark.read.parquet("/home/jovyan/work/spark-analysis/data/input/introuvable.parquet")
    return f"lecture terminée (inattendu) : {frame.count()} lignes"


def job_shuffle_spill(spark) -> str:
    """Shuffle déséquilibré : une clé chaude concentre la moitié des lignes.

    Le tri global d'un volume disproportionné, avec peu de partitions de
    shuffle, force le spill disque (`Spilling ...`) et les avertissements
    associés dans les logs, sans faire échouer le job.
    """
    from pyspark.sql import functions as F

    frame = (
        spark.range(0, 1_500_000)
        .withColumn("cle", F.when(F.col("id") % 2 == 0, F.lit("CHAUDE")).otherwise((F.col("id") % 997).cast("string")))
        .withColumn("charge", F.repeat(F.lit("y"), 200))
    )
    ordered = frame.orderBy(F.col("charge").desc(), F.col("cle"))
    count = ordered.count()
    return f"tri avec spill terminé : {count} lignes"


JOBS = {
    "nominal": job_nominal,
    "executor-oom": job_executor_oom,
    "fichier-absent": job_fichier_absent,
    "shuffle-spill": job_shuffle_spill,
}
