"""Tests unitaires de la logique pure de classification (prompt + parsing).

Aucun appel réseau : on vérifie le contrat d'entrée/sortie du modèle.
L'appel réel au modèle est validé séparément (voir le README,
section « Validation »).
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from workflows.classification import build_messages, parse_classification  # noqa: E402


def test_build_messages_contient_le_journal_et_le_contrat():
    messages = build_messages("INFO SparkContext: Submitted application: x", "spark-analysis-nominal")
    assert messages[0]["role"] == "system"
    assert '"status": "ok"' in messages[0]["content"]
    assert "spark-analysis-nominal" in messages[1]["content"]
    assert "Submitted application" in messages[1]["content"]


def test_build_messages_tronque_les_journaux_long():
    messages = build_messages("x" * 50_000)
    assert "tronqué" in messages[1]["content"]
    assert len(messages[1]["content"]) < 13_000


def test_parse_ok():
    assert parse_classification('{"status": "ok"}') == {"status": "ok", "error": None, "solution": None}


def test_parse_ok_dans_un_bloc_de_code():
    raw = '```json\n{"status": "ok"}\n```'
    assert parse_classification(raw)["status"] == "ok"


def test_parse_error_complet():
    raw = '{"status": "error", "error": "java.lang.OutOfMemoryError: Java heap space", "solution": "Augmenter spark.executor.memory"}'
    result = parse_classification(raw)
    assert result["status"] == "error"
    assert "OutOfMemoryError" in result["error"]
    assert "spark.executor.memory" in result["solution"]


def test_parse_error_sans_solution_est_rejete():
    with pytest.raises(ValueError):
        parse_classification('{"status": "error", "error": "boom"}')


def test_parse_reponse_non_json_est_rejetee():
    with pytest.raises(ValueError):
        parse_classification("Le job a échoué à cause de la mémoire.")


def test_parse_statut_inconnu_est_rejete():
    with pytest.raises(ValueError):
        parse_classification('{"status": "warning"}')
