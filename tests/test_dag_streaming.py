"""
Tests du DAG retail_streaming SANS base ni réseau : on vérifie l'avancement
du checkpoint simulé, la conversion des paramètres CLI et les erreurs définitives.
"""
import importlib.util
from pathlib import Path

import pytest

from orchestrator import SqlStore, run_dag

RACINE = Path(__file__).resolve().parents[1]


class FausseConnexion:
    def close(self):
        pass


@pytest.fixture
def m(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_RETRY_DELAY", "0.01")
    spec = importlib.util.spec_from_file_location("dag_retail_streaming_test", RACINE / "dags" / "retail_streaming.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    (tmp_path / "transactions_2009-12-01.csv").write_text("header\nrow1\n", encoding="utf-8")
    monkeypatch.setattr(module, "INCOMING_DIR", tmp_path)
    monkeypatch.setattr(module, "get_connection", lambda: FausseConnexion())
    monkeypatch.setattr(module, "record_run", lambda *a, **k: 1)
    monkeypatch.setattr(module.dag, "on_failure", None)

    checkpoint_file = tmp_path / "checkpoint.txt"

    def faux_micro_batch(conn, source_path, stream_name, batch_size, window_minutes):
        before = int(checkpoint_file.read_text(encoding="utf-8")) if checkpoint_file.exists() else 0
        after = before + batch_size
        checkpoint_file.write_text(str(after), encoding="utf-8")
        return {
            "stream_name": stream_name,
            "source_file": source_path.name,
            "offset_before": before,
            "offset_after": after,
            "rows_read": batch_size,
            "valid_sales": batch_size - 20,
            "windows_updated": 3,
        }

    monkeypatch.setattr(module, "process_micro_batch", faux_micro_batch)
    return module


@pytest.fixture
def store():
    return SqlStore.sqlite(":memory:")


def test_micro_lots_successifs_avancent_offset(m, store, tmp_path):
    r1 = run_dag(
        m.dag,
        "2009-12-01",
        store,
        params={"source_file": "transactions_2009-12-01.csv", "batch_size": "500", "window_minutes": "15"},
        dossier_logs=tmp_path / "logs",
    )
    r2 = run_dag(
        m.dag,
        "2009-12-01",
        store,
        params={"source_file": "transactions_2009-12-01.csv", "batch_size": "500", "window_minutes": "15"},
        dossier_logs=tmp_path / "logs",
    )
    assert r1["state"] == "success"
    assert r2["state"] == "success"
    s1 = store.task_states(r1["run_id"])["consume_micro_batch"]["result"]
    s2 = store.task_states(r2["run_id"])["consume_micro_batch"]["result"]
    assert (s1["offset_before"], s1["offset_after"]) == (0, 500)
    assert (s2["offset_before"], s2["offset_after"]) == (500, 1000)


def test_source_manquante_pas_de_retry(m, store, tmp_path):
    res = run_dag(
        m.dag,
        "2009-12-01",
        store,
        params={"source_file": "inexistant.csv"},
        dossier_logs=tmp_path / "logs",
    )
    assert res["state"] == "failed"
    assert store.task_states(res["run_id"])["consume_micro_batch"]["try_number"] == 1


def test_parametre_invalide_pas_de_retry(m, store, tmp_path):
    res = run_dag(
        m.dag,
        "2009-12-01",
        store,
        params={"batch_size": "0"},
        dossier_logs=tmp_path / "logs",
    )
    assert res["state"] == "failed"
    assert store.task_states(res["run_id"])["consume_micro_batch"]["try_number"] == 1
