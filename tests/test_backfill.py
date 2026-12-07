"""Tests unitaires pour le module de backfill historique (étape 10)."""
import pytest

from ingestion.backfill import backfill_range, list_available_dates


def test_list_available_dates_filtre_et_tri(tmp_path):
    for name in (
        "transactions_2009-12-03.csv",
        "transactions_2009-12-01.csv",
        "transactions_2009-12-05.csv",
        "ignore_me.csv",
    ):
        (tmp_path / name).write_text("h\n", encoding="utf-8")

    jours = list_available_dates("2009-12-01", "2009-12-04", incoming_dir=tmp_path)
    assert jours == ["2009-12-01", "2009-12-03"]


def test_list_available_dates_plage_invalide(tmp_path):
    with pytest.raises(ValueError, match="Plage invalide"):
        list_available_dates("2009-12-10", "2009-12-01", incoming_dir=tmp_path)


def test_backfill_range_vide(tmp_path):
    res = backfill_range(
        conn=None,
        start_date="2099-01-01",
        end_date="2099-01-05",
        incoming_dir=tmp_path,
    )
    assert res["days_processed"] == 0
    assert res["details"] == []
