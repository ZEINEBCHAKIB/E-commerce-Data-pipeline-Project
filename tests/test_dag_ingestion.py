"""
Tests du DAG retail_ingestion SANS base ni réseau : les fonctions de chargement sont remplacées
par de fausses fonctions. On vérifie l'enchaînement, la branche, les retries et l'événement.
(Les vraies fonctions de chargement sont déjà couvertes par les autres tests.)
"""
import importlib.util
from pathlib import Path

import pytest

from orchestrator import DAG, Orchestrator, SqlStore, run_dag

RACINE = Path(__file__).resolve().parents[1]


class FausseConnexion:
    def close(self):
        pass


def _noter(fichier: Path, texte: str = "x") -> int:
    with open(fichier, "a") as f:
        f.write(texte + "\n")
    return len(fichier.read_text().splitlines())


@pytest.fixture
def m(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_RETRY_DELAY", "0.01")
    spec = importlib.util.spec_from_file_location("dag_retail_ingestion_test", RACINE / "dags" / "retail_ingestion.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "get_connection", lambda: FausseConnexion())
    monkeypatch.setattr(module, "record_run", lambda *a, **k: None)
    monkeypatch.setattr(module.dag, "on_failure", None)
    monkeypatch.setattr(module.loaders, "fichier_du_jour", lambda jour: tmp_path / f"transactions_{jour}.csv")
    monkeypatch.setattr(module.loaders, "load_transactions", lambda conn, jour: 120)
    monkeypatch.setattr(module.loaders, "load_catalogue", lambda conn, nom: 50)
    monkeypatch.setattr(module.loaders, "load_exchange_rates", lambda conn, jour: 2)
    monkeypatch.setattr(module.loaders, "load_crm_customers", lambda conn: 300)
    return module


@pytest.fixture
def store():
    return SqlStore.sqlite(":memory:")


def test_jour_avec_fichier(m, store, tmp_path):
    (tmp_path / "transactions_2009-12-01.csv").write_text("x")
    res = run_dag(m.dag, "2009-12-01", store, dossier_logs=tmp_path / "logs", max_workers=3)
    assert res["state"] == "success"
    assert res["tasks"]["ingest_transactions"] == "success"
    assert res["tasks"]["no_file_today"] == "skipped"
    assert store.task_states(res["run_id"])["ingest_transactions"]["result"] == 120


def test_jour_sans_fichier(m, store, tmp_path):
    res = run_dag(m.dag, "2009-12-06", store, dossier_logs=tmp_path / "logs")
    assert res["state"] == "success"
    assert res["tasks"]["ingest_transactions"] == "skipped"
    assert res["tasks"]["no_file_today"] == "success"
    assert res["tasks"]["ingestion_terminee"] == "success"


def test_api_en_panne_puis_retablie(m, store, tmp_path, monkeypatch):
    compteur = tmp_path / "appels_api"

    def api_instable(conn, jour):
        if _noter(compteur) < 3:
            raise ConnectionError("API indisponible")
        return 2

    monkeypatch.setattr(m.loaders, "load_exchange_rates", api_instable)
    res = run_dag(m.dag, "2009-12-06", store, dossier_logs=tmp_path / "logs")
    assert res["state"] == "success"
    assert store.task_states(res["run_id"])["ingest_exchange_rates"]["try_number"] == 3


def test_api_morte_les_autres_sources_sont_chargees(m, store, tmp_path, monkeypatch):
    def api_morte(conn, jour):
        raise ConnectionError("API indisponible")

    monkeypatch.setattr(m.loaders, "load_exchange_rates", api_morte)
    res = run_dag(m.dag, "2009-12-06", store, dossier_logs=tmp_path / "logs")
    assert res["state"] == "failed"
    assert res["tasks"]["ingest_exchange_rates"] == "failed"
    assert res["tasks"]["ingest_catalogue"] == "success"      # les autres sources ne sont pas bloquées
    assert res["tasks"]["ingest_crm_customers"] == "success"
    assert res["tasks"]["ingestion_terminee"] == "upstream_failed"
    assert store.task_states(res["run_id"])["ingest_exchange_rates"]["try_number"] == 4  # 1 + 3 retries


def test_parametre_catalogue_v2(m, store, tmp_path, monkeypatch):
    note = tmp_path / "catalogue_demande"
    monkeypatch.setattr(m.loaders, "load_catalogue", lambda conn, nom: _noter(note, nom))
    run_dag(m.dag, "2009-12-06", store, params={"catalogue_file": "catalogue_produits_v2.txt"},
            dossier_logs=tmp_path / "logs")
    assert note.read_text().strip() == "catalogue_produits_v2.txt"


def test_succes_declenche_les_dags_abonnes(m, store, tmp_path):
    suite = DAG("t_transformation", subscribes=["raw_transactions"])
    suite.task(name="x")(lambda ctx: ctx.run_date)
    Orchestrator([m.dag, suite], store, str(tmp_path / "logs")).trigger("retail_ingestion", "2009-12-06")
    runs = store.list_runs("t_transformation")
    assert len(runs) == 1 and runs[0]["run_date"] == "2009-12-06"
