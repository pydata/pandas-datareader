from unittest.mock import Mock

import pandas as pd
import pytest
import requests

from pandas_datareader import DataReader


@pytest.mark.parametrize("with_errors", [False, True])
def test_valet_reads_observation_section(monkeypatch, with_errors):
    # Valet includes metadata before the observations and may append errors.
    response = Mock(
        status_code=200,
        text=(
            '\ufeff"TERMS AND CONDITIONS"\r\n'
            '"https://www.bankofcanada.ca/terms/"\r\n\r\n'
            '"SERIES"\r\n'
            '"id","label","description","date_format"\r\n'
            '"OBSERVATIONS_TEST","Test rate","Text mentioning ERRORS", "daily"\r\n\r\n'
            '"OBSERVATIONS"\r\n'
            '"date","OBSERVATIONS_TEST"\r\n'
            '"2024-01-02","1.3316"\r\n'
            + ('\r\n"ERRORS"\r\n"UNAVAILABLE","No data"\r\n' if with_errors else "")
        ),
    )
    session = requests.Session()
    get = Mock(return_value=response)
    monkeypatch.setattr(session, "get", get)

    data = DataReader(
        "OBSERVATIONS_TEST", "bankofcanada", "2024-01-02", "2024-01-02", session=session
    )

    assert list(data.columns) == ["OBSERVATIONS_TEST"]
    assert data.loc[pd.Timestamp("2024-01-02"), "OBSERVATIONS_TEST"] == 1.3316
    assert get.call_args.args == (
        "https://www.bankofcanada.ca/valet/observations/OBSERVATIONS_TEST/csv",
    )


def test_valet_missing_observation_section_reports_no_data(monkeypatch):
    session = requests.Session()
    monkeypatch.setattr(
        session, "get", Mock(return_value=Mock(status_code=200, text='"ERRORS"\n'))
    )
    with pytest.raises(OSError, match="request returned no data"):
        DataReader("MISSING", "bankofcanada", "2024-01-02", session=session)
