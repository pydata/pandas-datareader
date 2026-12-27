import pandas as pd

from pandas_datareader import DataReader
from pandas_datareader.famafrench import FamaFrenchReader


def test_small_french_tables_are_kept_separate_from_prose(monkeypatch):
    csv = (
        "Synthetic Developed Momentum Factors\r\n\r\n"
        + "Long methodology notes. " * 40
        + "\r\n\r\n"
        ",WML\r\n202401,1.5\r\n202402,-0.5\r\n\r\n"
        "Annual Factors: January-December\r\n,WML\r\n2024,2.5\r\n"
    )
    monkeypatch.setattr(FamaFrenchReader, "_read_zipfile", lambda self, url: csv)

    tables = DataReader("Developed_Mom_Factor", "famafrench", "2024", "2024-12-31")

    assert list(tables) == [0, 1, "DESCR"]
    assert list(tables[0].index) == [pd.Period("2024-01"), pd.Period("2024-02")]
    assert list(tables[1].index) == [pd.Period("2024")]
    assert list(tables[1]["WML"]) == [2.5]
    assert "Long methodology notes." in tables["DESCR"]
    assert "Annual Factors: January-December (1 rows x 1 cols)" in tables["DESCR"]
