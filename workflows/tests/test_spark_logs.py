"""Tests de la résolution de la clé API dans l'environnement du worker.

Sur le déploiement géré, `MISTRAL_API_KEY` est réservé par la
plateforme : le secret y est exposé sous `SPARK_MISTRAL_API_KEY`,
lu en priorité. `MISTRAL_API_KEY` reste le repli (auto-hébergé).
Aucun appel réseau ici : on ne teste que la lecture d'environnement.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from workflows.spark_logs import worker_api_key  # noqa: E402


def test_cle_prioritaire_spark(monkeypatch):
    monkeypatch.setenv("SPARK_MISTRAL_API_KEY", "cle-spark-fictive")
    monkeypatch.setenv("MISTRAL_API_KEY", "cle-classique-fictive")
    assert worker_api_key() == "cle-spark-fictive"


def test_cle_repli_mistral(monkeypatch):
    monkeypatch.delenv("SPARK_MISTRAL_API_KEY", raising=False)
    monkeypatch.setenv("MISTRAL_API_KEY", "cle-classique-fictive")
    assert worker_api_key() == "cle-classique-fictive"


def test_cle_spark_vide_tombe_sur_le_repli(monkeypatch):
    monkeypatch.setenv("SPARK_MISTRAL_API_KEY", "  ")
    monkeypatch.setenv("MISTRAL_API_KEY", "cle-classique-fictive")
    assert worker_api_key() == "cle-classique-fictive"


def test_cle_absente_erreur_explicite_mentionnant_les_deux_noms(monkeypatch):
    monkeypatch.delenv("SPARK_MISTRAL_API_KEY", raising=False)
    monkeypatch.delenv("MISTRAL_API_KEY", raising=False)
    with pytest.raises(RuntimeError) as excinfo:
        worker_api_key()
    message = str(excinfo.value)
    assert "SPARK_MISTRAL_API_KEY" in message
    assert "MISTRAL_API_KEY" in message
