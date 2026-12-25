"""Tests de génération du rapport journalier."""

from app.reports import build_html, build_index_html, build_markdown

FICHES = [
    {"app_id": "local-1", "name": "spark-analysis-nominal", "history_url": "http://localhost:18080/history/local-1/1", "status": "ok", "error": None, "solution": None},
    {"app_id": "local-2", "name": "spark-analysis-executor-oom", "history_url": "http://localhost:18080/history/local-2/1", "status": "error", "error": "java.lang.OutOfMemoryError: Java heap space", "solution": "Augmenter spark.executor.memory"},
]


def test_markdown_contient_lien_cause_et_solution():
    md = build_markdown("2026-12-26", FICHES)
    assert "# Rapport d'analyse Spark — 2026-12-26" in md
    assert "**1 au vert**, **1 en erreur**" in md
    assert "[local-2](http://localhost:18080/history/local-2/1)" in md
    assert "OutOfMemoryError" in md
    assert "Augmenter spark.executor.memory" in md
    assert "spark-analysis-nominal" in md


def test_html_echappe_et_lie():
    page = build_html("2026-12-26", FICHES)
    assert "Rapport d'analyse Spark — 2026-12-26" in page
    assert 'href="http://localhost:18080/history/local-2/1"' in page
    assert "OutOfMemoryError" in page


def test_rapport_vide():
    md = build_markdown("2026-12-27", [])
    assert "Aucun log analysé ce jour." in md


def test_index_liste_les_rapports():
    page = build_index_html([{"date": "2026-12-26", "fiche_count": 2, "error_count": 1}])
    assert 'href="2026-12-26.html"' in page
