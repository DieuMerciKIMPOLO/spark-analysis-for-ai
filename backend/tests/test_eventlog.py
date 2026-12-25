"""Tests de l'extraction d'extrait depuis les event logs (fixtures)."""

from pathlib import Path

from app.eventlog import extract_excerpt

FIXTURES = Path(__file__).parent / "fixtures"


def test_extrait_propre_sans_echec():
    text = (FIXTURES / "eventlog_clean.jsonl").read_text(encoding="utf-8")
    excerpt = extract_excerpt(text, "spark-analysis-nominal")
    assert "spark-analysis-nominal" in excerpt
    assert "jobs en échec: 0" in excerpt
    assert "Aucun échec" in excerpt


def test_extrait_oom_contient_la_signature():
    text = (FIXTURES / "eventlog_oom.jsonl").read_text(encoding="utf-8")
    excerpt = extract_excerpt(text, "spark-analysis-executor-oom")
    assert "OutOfMemoryError: Java heap space" in excerpt
    assert "jobs en échec: 1" in excerpt


def test_extrait_tronque():
    text = (FIXTURES / "eventlog_oom.jsonl").read_text(encoding="utf-8")
    excerpt = extract_excerpt(text, "x", max_chars=120)
    assert len(excerpt) < 200
    assert "tronqué" in excerpt


def test_extrait_echec_tache_format_reel_spark():
    """Échec de tâche au format RÉEL d'un event log Spark 3.5.

    Dans un vrai event log (JsonProtocol), les champs d'un
    `ExceptionFailure` sont À PLAT dans `Task End Reason` :
    `Class Name`, `Description`, `Stack Trace`, `Full Stack Trace` —
    pas d'objet imbriqué « Exception Failure ». La fixture ne contient
    volontairement ni JobEnd ni StageCompleted : l'échec de tâche est
    le seul signal, il doit apparaître dans l'extrait.
    """
    text = (FIXTURES / "eventlog_task_failure.jsonl").read_text(encoding="utf-8")
    excerpt = extract_excerpt(text, "spark-analysis-executor-oom")
    assert "OutOfMemoryError: Java heap space" in excerpt
    assert "Aucun échec" not in excerpt


def test_extrait_aucun_job_soumis():
    """Application terminée sans qu'aucun job n'ait été soumis.

    Cas réel du scénario « fichier absent » : l'exception survient
    avant la soumission d'un job, l'event log ne contient donc ni
    réussite ni échec de job. L'extrait doit le dire fidèlement,
    au lieu d'affirmer seulement « aucun échec ».
    """
    text = (FIXTURES / "eventlog_aucun_job.jsonl").read_text(encoding="utf-8")
    excerpt = extract_excerpt(text, "spark-analysis-fichier-absent")
    assert "aucun job n'a été soumis" in excerpt
    assert "sans exécuter de job" in excerpt


def test_extrait_job_sans_fin_ni_application_end():
    """Job soumis sans JobEnd, et pas d'ApplicationEnd (arrêt brutal)."""
    text = "\n".join(
        [
            '{"Event": "SparkListenerLogStart", "Spark Version": "3.5.0"}',
            '{"Event": "SparkListenerApplicationStart", "App Name": "app-brutale", "App ID": "local-1", "Timestamp": 1, "User": "jovyan"}',
            '{"Event": "SparkListenerJobStart", "Job ID": 0, "Submission Time": 2, "Stage Infos": [], "Stage IDs": [0], "Properties": {}}',
        ]
    )
    excerpt = extract_excerpt(text, "app-brutale")
    assert "JobEnd absent" in excerpt
    assert "SparkListenerApplicationEnd" in excerpt
