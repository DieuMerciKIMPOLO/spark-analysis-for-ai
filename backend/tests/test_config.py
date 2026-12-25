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


@pytest.fixture(autouse=True)
def _sans_config_confluence(monkeypatch):
    for nom in ("CONFLUENCE_BASE_URL", "CONFLUENCE_USER", "CONFLUENCE_API_TOKEN", "CONFLUENCE_SPACE_KEY", "CONFLUENCE_PARENT_TITLE", "CONFLUENCE_TIMEOUT_S"):
        monkeypatch.delenv(nom, raising=False)


def test_confluence_valeurs_par_defaut():
    settings = load_settings()
    assert settings.confluence_base_url == "http://confluence:8090"
    assert settings.confluence_user == ""
    assert settings.confluence_api_token == ""
    assert settings.confluence_space_key == ""
    assert settings.confluence_parent_title == ""
    assert not settings.confluence_configured


def test_confluence_lu_depuis_environnement(monkeypatch):
    monkeypatch.setenv("CONFLUENCE_BASE_URL", "http://confluence.exemple.test:8090/")
    monkeypatch.setenv("CONFLUENCE_USER", "backend-spark")
    monkeypatch.setenv("CONFLUENCE_API_TOKEN", "jeton-fictif")
    monkeypatch.setenv("CONFLUENCE_SPACE_KEY", "SPARK")
    monkeypatch.setenv("CONFLUENCE_PARENT_TITLE", "Rapports Spark")
    monkeypatch.setenv("CONFLUENCE_TIMEOUT_S", "9")
    settings = load_settings()
    assert settings.confluence_base_url == "http://confluence.exemple.test:8090"  # slash final retiré
    assert settings.confluence_user == "backend-spark"
    assert settings.confluence_api_token == "jeton-fictif"
    assert settings.confluence_space_key == "SPARK"
    assert settings.confluence_parent_title == "Rapports Spark"
    assert settings.confluence_timeout_s == 9
    assert settings.confluence_configured


def test_confluence_incomplet_non_configure(monkeypatch):
    # Utilisateur et jeton sans espace : la publication reste désactivée.
    monkeypatch.setenv("CONFLUENCE_USER", "backend-spark")
    monkeypatch.setenv("CONFLUENCE_API_TOKEN", "jeton-fictif")
    assert not load_settings().confluence_configured
