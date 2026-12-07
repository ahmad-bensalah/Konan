"""Clé d'API optionnelle (KONAN_API_KEY) : pas besoin de Neo4j, la clé est vérifiée avant tout."""

import pytest
from fastapi.testclient import TestClient

from api.app import app

client = TestClient(app)
BAD_EVENT = [{"not": "an openlineage event"}]  # refusé AVANT d'écrire quoi que ce soit


@pytest.fixture
def key(monkeypatch):
    monkeypatch.setenv("KONAN_API_KEY", "s3cret")
    return "s3cret"


def test_sans_cle_configuree_les_routes_restent_ouvertes(monkeypatch):
    monkeypatch.delenv("KONAN_API_KEY", raising=False)
    assert client.post("/api/openlineage/events", json=BAD_EVENT).status_code != 401


@pytest.mark.parametrize("path", ["/api/projects/unload", "/api/integrations/airflow/sync",
                                  "/api/integrations/spark/sync", "/api/openlineage/events", "/api/ask"])
def test_cle_absente_ou_fausse_refusee(key, path):
    assert client.post(path, json=BAD_EVENT).status_code == 401
    assert client.post(path, json=BAD_EVENT, headers={"X-API-Key": "faux"}).status_code == 401


@pytest.mark.parametrize("headers", [{"X-API-Key": "s3cret"}, {"Authorization": "Bearer s3cret"}])
def test_bonne_cle_acceptee(key, headers):
    r = client.post("/api/openlineage/events", json=BAD_EVENT, headers=headers)
    assert r.status_code == 400  # passe l'authentification, puis refusé comme événement invalide


def test_lecture_sans_cle(key):
    assert client.get("/api/health").status_code != 401
