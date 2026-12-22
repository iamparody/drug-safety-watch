import pytest
import pandas as pd
from datetime import date
from transform.clean import (
    parse_fda_date,
    extract_generic_name,
    _rejection_reason,
    _build_events,
    _build_drugs,
    _build_reactions,
)


# --- parse_fda_date ---

def test_parse_fda_date_valid():
    assert parse_fda_date("20240102") == date(2024, 1, 2)

def test_parse_fda_date_none():
    assert parse_fda_date(None) is None

def test_parse_fda_date_garbage():
    assert parse_fda_date("not-a-date") is None

def test_parse_fda_date_empty():
    assert parse_fda_date("") is None


# --- extract_generic_name ---

def test_extract_generic_name_from_openfda():
    import numpy as np
    drug = {"openfda": {"generic_name": np.array(["rituximab"])}, "medicinalproduct": "RITUXAN"}
    assert extract_generic_name(drug) == "RITUXIMAB"

def test_extract_generic_name_fallback_to_medicinalproduct():
    drug = {"openfda": {"generic_name": None}, "medicinalproduct": "rituxan"}
    assert extract_generic_name(drug) == "RITUXAN"

def test_extract_generic_name_no_openfda_block():
    drug = {"openfda": None, "medicinalproduct": "aspirin"}
    assert extract_generic_name(drug) == "ASPIRIN"

def test_extract_generic_name_nothing():
    drug = {"openfda": None, "medicinalproduct": None}
    assert extract_generic_name(drug) is None


# --- _rejection_reason ---

def _row(**kwargs) -> pd.Series:
    defaults = {
        "safetyreportid": "12345",
        "serious": "1",
        "receivedate": "20240102",
        "patient.drug": [{"medicinalproduct": "ASPIRIN"}],
        "patient.reaction": [{"reactionmeddrapt": "Nausea", "reactionoutcome": "1"}],
    }
    defaults.update(kwargs)
    return pd.Series(defaults)

def test_valid_row_not_rejected():
    assert _rejection_reason(_row()) is None

def test_missing_safetyreportid_rejected():
    assert _rejection_reason(_row(**{"safetyreportid": None})) == "missing_safetyreportid"

def test_missing_serious_rejected():
    assert _rejection_reason(_row(**{"serious": None})) == "missing_serious"

def test_empty_drugs_rejected():
    assert _rejection_reason(_row(**{"patient.drug": []})) == "no_drug"

def test_none_drugs_rejected():
    assert _rejection_reason(_row(**{"patient.drug": None})) == "no_drug"

def test_nan_drugs_rejected():
    import numpy as np
    assert _rejection_reason(_row(**{"patient.drug": np.nan})) == "no_drug"

def test_ndarray_drugs_not_rejected():
    import numpy as np
    # pyarrow reads list<struct> Parquet columns back as numpy arrays, not Python lists
    drugs = np.array([{"medicinalproduct": "ASPIRIN"}], dtype=object)
    assert _rejection_reason(_row(**{"patient.drug": drugs})) is None

def test_empty_reactions_rejected():
    assert _rejection_reason(_row(**{"patient.reaction": []})) == "no_reaction"

def test_bad_receivedate_rejected():
    assert _rejection_reason(_row(**{"receivedate": "baddate"})) == "unparseable_receivedate"


# --- _build_events ---

def _valid_df() -> pd.DataFrame:
    return pd.DataFrame([{
        "safetyreportid": "12345",
        "receivedate": "20240102",
        "serious": "1",
        "seriousnessdeath": "1",
        "seriousnesshospitalization": None,
        "seriousnesslifethreatening": None,
        "seriousnessdisabling": None,
        "patient.patientsex": "1",
        "patient.patientonsetage": "45",
        "patient.patientonsetageunit": "801",
        "occurcountry": "US",
        "reporttype": "1",
        "patient.drug": [{"medicinalproduct": "ASPIRIN", "openfda": None, "drugcharacterization": "1", "drugindication": "Pain", "drugadministrationroute": "065"}],
        "patient.reaction": [{"reactionmeddrapt": "Nausea", "reactionoutcome": "1"}],
    }])

def test_build_events_basic():
    df = _build_events(_valid_df())
    assert df.iloc[0]["safetyreportid"] == "12345"
    assert df.iloc[0]["receive_date"] == date(2024, 1, 2)
    assert df.iloc[0]["is_serious"] == True
    assert df.iloc[0]["is_serious_death"] == True
    assert df.iloc[0]["is_serious_hospitalization"] == False
    assert df.iloc[0]["sex"] == "male"
    assert df.iloc[0]["age"] == 45.0
    assert df.iloc[0]["age_unit"] == "years"

def test_build_events_unknown_sex():
    df = _valid_df()
    df["patient.patientsex"] = None
    result = _build_events(df)
    assert result.iloc[0]["sex"] == "unknown"

def test_build_events_not_serious():
    df = _valid_df()
    df["serious"] = "2"
    result = _build_events(df)
    assert result.iloc[0]["is_serious"] == False


# --- _build_drugs ---

def test_build_drugs_generic_name():
    import numpy as np
    df = _valid_df()
    df["patient.drug"] = [[{
        "medicinalproduct": "RITUXAN",
        "openfda": {"generic_name": np.array(["rituximab"])},
        "drugcharacterization": "1",
        "drugindication": "Cancer",
        "drugadministrationroute": "042",
    }]]
    result = _build_drugs(df)
    assert result.iloc[0]["generic_name"] == "RITUXIMAB"
    assert result.iloc[0]["drug_characterization"] == "suspect"

def test_build_drugs_multiple():
    df = _valid_df()
    df["patient.drug"] = [[
        {"medicinalproduct": "ASPIRIN", "openfda": None, "drugcharacterization": "1", "drugindication": None, "drugadministrationroute": None},
        {"medicinalproduct": "IBUPROFEN", "openfda": None, "drugcharacterization": "2", "drugindication": None, "drugadministrationroute": None},
    ]]
    result = _build_drugs(df)
    assert len(result) == 2
    assert list(result["drug_characterization"]) == ["suspect", "concomitant"]


# --- _build_reactions ---

def test_build_reactions_decoded_outcome():
    result = _build_reactions(_valid_df())
    assert result.iloc[0]["reaction_term"] == "Nausea"
    assert result.iloc[0]["outcome"] == "recovered"

def test_build_reactions_multiple():
    df = _valid_df()
    df["patient.reaction"] = [[
        {"reactionmeddrapt": "Nausea", "reactionoutcome": "1"},
        {"reactionmeddrapt": "Vomiting", "reactionoutcome": "5"},
    ]]
    result = _build_reactions(df)
    assert len(result) == 2
    assert result.iloc[1]["outcome"] == "fatal"
