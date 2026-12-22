import pytest
import pandas as pd
from datetime import date
from ingestion.fda_client import fetch_window

EXPECTED_COLUMNS = {
    "safetyreportid",
    "serious",
    "receivedate",
    "patient.drug",
    "patient.reaction",
}

START = date(2024, 1, 1)
END = date(2024, 1, 1)


def test_api_returns_records():
    """API is reachable and returns a non-empty DataFrame."""
    df = fetch_window(START, END, limit=100, max_records=100)
    assert not df.empty, "Expected records, got none"


def test_expected_columns_present():
    """Raw response contains the fields our transform layer depends on."""
    df = fetch_window(START, END, limit=100, max_records=100)
    missing = EXPECTED_COLUMNS - set(df.columns)
    assert not missing, f"Missing expected columns: {missing}"


def test_serious_field_values():
    """Serious field only contains known values (1=serious, 2=not serious)."""
    df = fetch_window(START, END, limit=100, max_records=100)
    assert df["serious"].dropna().isin(["1", "2"]).all()
