"""
Tests du DAG retail_transformation SANS base ni réseau : les fonctions SQL/ETL sont remplacées
par de fausses fonctions. On vérifie la branche jour vide, les contrats, la réconciliation et l'événement.
"""
import importlib.util
from pathlib import Path

import pytest

from orchestrator import Orchestrator, SqlStore, run_dag
from validation.contract import ContractViolation

RACINE = Path(__file__).resolve().parents[1]


class FauxCurseur:
    def __init__(self, jours_presents: set[str]):
        self.jours_presents = jours_presents
        self._resultat = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, sql, params=None):
        jour = params[0] if params else None
        self._resultat = (1,) if jour in self.jours_presents else None

    def fetchone(self):
        return self._resultat


class FausseConnexion:
    def __init__(self, jours_presents: set[str]):
        self.jours_presents = jours_presents

    def cursor(self):
        return FauxCurseur(self.jours_presents)

    def close(self):
        pass


def _charger_module(nom: str, chemin: Path):
    spec = importlib.util.spec_from_file_location(nom, chemin)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def m(monkeypatch):
    monkeypatch.setenv("PIPELINE_RETRY_DELAY", "0.01")
    module = _charger_module("dag_retail_transformation_test", RACINE / "dags" / "retail_transformation.py")
    jours_presents = {"2009-12-01"}

    monkeypatch.setattr(module, "get_connection", lambda: FausseConnexion(jours_presents))
    monkeypatch.setattr(module, "record_run", lambda *a, **k: 1)
    monkeypatch.setattr(module.dag, "on_failure", None)
    monkeypatch.setattr(
        module.staging,
        "validate_raw_day",
        lambda conn, jour: {"jour": jour, "raw": 100, "contract_valid": 95, "contract_rejected": 5},
    )
    monkeypatch.setattr(
        module.staging,
        "load_staging_for_day",
        lambda conn, jour: {"jour": jour, "raw": 100, "clean": 92, "rejected": 8},
    )
    monkeypatch.setattr(module.staging, "validate_staging_day", lambda conn, jour: 92)
    monkeypatch.setattr(module.mart, "upsert_dimensions", lambda conn: {"dim_products": 10, "dim_customers": 5})
    monkeypatch.setattr(module.mart, "build_fact_sales_for_day", lambda conn, jour: 88)
    monkeypatch.setattr(module.mart, "build_aggregates_for_day", lambda conn, jour: None)
    monkeypatch.setattr(
        module,
        "build_quality_report",
        lambda conn, jour: {
            "jour": jour,
            "raw": 100,
            "clean": 92,
            "rejected": 8,
            "reject_rate": 0.08,
            "reconciled": True,
            "by_type": {"vente": 88, "annulation": 4},
            "rejection_reasons": {"prix_invalide": 8},
            "fact_sales": 88,
        },
    )
    return module


@pytest.fixture
def store():
    return SqlStore.sqlite(":memory:")


def test_jour_avec_donnees(m, store, tmp_path):
    res = run_dag(m.dag, "2009-12-01", store, dossier_logs=tmp_path / "logs", max_workers=2)
    assert res["state"] == "success"
    assert res["tasks"]["no_data_today"] == "skipped"
    for t in (
        "validate_input_contract",
        "clean_and_stage",
        "validate_output_contract",
        "reconcile_counts",
        "upsert_dimensions",
        "build_fact_sales",
        "build_aggregates",
        "transformation_terminee",
    ):
        assert res["tasks"][t] == "success"


def test_jour_sans_donnees_ne_plante_pas(m, store, tmp_path):
    res = run_dag(m.dag, "2009-12-12", store, dossier_logs=tmp_path / "logs")
    assert res["state"] == "success"
    assert res["tasks"]["no_data_today"] == "success"
    assert res["tasks"]["transformation_terminee"] == "success"
    for t in (
        "validate_input_contract",
        "clean_and_stage",
        "validate_output_contract",
        "reconcile_counts",
        "upsert_dimensions",
        "build_fact_sales",
        "build_aggregates",
    ):
        assert res["tasks"][t] == "skipped"


def test_contrat_viole_pas_de_retry(m, store, tmp_path, monkeypatch):
    def echec_contrat(conn, jour):
        raise ContractViolation("taux de rejet > 10%")

    monkeypatch.setattr(m.staging, "validate_raw_day", echec_contrat)
    res = run_dag(m.dag, "2009-12-01", store, dossier_logs=tmp_path / "logs")
    assert res["state"] == "failed"
    assert res["tasks"]["validate_input_contract"] == "failed"
    assert res["tasks"]["transformation_terminee"] == "upstream_failed"
    assert store.task_states(res["run_id"])["validate_input_contract"]["try_number"] == 1


def test_date_invalide_pas_de_retry(m, store, tmp_path):
    res = run_dag(m.dag, "bad-date", store, dossier_logs=tmp_path / "logs")
    assert res["state"] == "failed"
    assert res["tasks"]["check_raw_data"] == "failed"
    assert store.task_states(res["run_id"])["check_raw_data"]["try_number"] == 1


def test_evenement_raw_transactions_declenche_transformation(m, store, tmp_path, monkeypatch):
    ing = _charger_module("dag_retail_ingestion_pour_transfo", RACINE / "dags" / "retail_ingestion.py")
    monkeypatch.setattr(ing, "get_connection", lambda: FausseConnexion(set()))
    monkeypatch.setattr(ing, "record_run", lambda *a, **k: 1)
    monkeypatch.setattr(ing.dag, "on_failure", None)
    monkeypatch.setattr(ing.loaders, "fichier_du_jour", lambda jour: tmp_path / f"transactions_{jour}.csv")
    monkeypatch.setattr(ing.loaders, "load_catalogue", lambda conn, nom: 50)
    monkeypatch.setattr(ing.loaders, "load_exchange_rates", lambda conn, jour: 2)
    monkeypatch.setattr(ing.loaders, "load_crm_customers", lambda conn: 300)

    orch = Orchestrator([ing.dag, m.dag], store, str(tmp_path / "logs"))
    res = orch.trigger("retail_ingestion", "2009-12-12")
    assert res["state"] == "success"

    runs_transfo = store.list_runs("retail_transformation")
    assert len(runs_transfo) == 1
    assert runs_transfo[0]["run_date"] == "2009-12-12"
    assert runs_transfo[0]["state"] == "success"
