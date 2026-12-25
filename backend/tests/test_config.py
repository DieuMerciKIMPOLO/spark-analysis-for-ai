"""Tests de la lecture de la clé Mistral dans la configuration.

Le backend accepte les deux noms de variable, dans le même ordre que
le worker hébergé : `SPARK_MISTRAL_API_KEY` en priorité (nom imposé
par le déploiement géré Mistral, où `MISTRAL_API_KEY` est réservé),
`MISTRAL_API_KEY` en repli.
"""

import pytest

from app.config import load_settings


@pytest.fixture(autouse=True)
def _sans_cle(monkeypatch):
    monkeypatch.delenv("SPARK_MISTRAL_API_KEY", raising=False)
    monkeypatch.delenv("MISTRAL_API_KEY", raising=False)


def test_cle_lue_depuis_spark_mistral_api_key(monkeypatch):
    monkeypatch.setenv("SPARK_MISTRAL_API_KEY", "cle-spark-fictive")
    settings = load_settings()
    assert settings.mistral_api_key == "cle-spark-fictive"
    assert settings.workflow_configured


def test_priorite_a_spark_mistral_api_key(monkeypatch):
    monkeypatch.setenv("SPARK_MISTRAL_API_KEY", "cle-spark-fictive")
    monkeypatch.setenv("MISTRAL_API_KEY", "cle-classique-fictive")
    assert load_settings().mistral_api_key == "cle-spark-fictive"


def test_repli_sur_mistral_api_key(monkeypatch):
    monkeypatch.setenv("MISTRAL_API_KEY", "cle-classique-fictive")
    assert load_settings().mistral_api_key == "cle-classique-fictive"


def test_repli_si_spark_mistral_api_key_vide(monkeypatch):
    monkeypatch.setenv("SPARK_MISTRAL_API_KEY", "  ")
    monkeypatch.setenv("MISTRAL_API_KEY", "cle-classique-fictive")
    assert load_settings().mistral_api_key == "cle-classique-fictive"


def test_aucune_cle_si_aucun_nom_defini():
    settings = load_settings()
    assert settings.mistral_api_key == ""
    assert not settings.workflow_configured
