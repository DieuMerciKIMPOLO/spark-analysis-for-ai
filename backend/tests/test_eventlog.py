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
