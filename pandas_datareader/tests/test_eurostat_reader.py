import pandas as pd

from pandas_datareader.eurostat import EurostatReader


def test_api_urls():
    reader = EurostatReader(
        "ert_h_eur_a",
        start=pd.Timestamp("2009-01-01"),
        end=pd.Timestamp("2010-01-01"),
    )

    assert reader.url.startswith(
        "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/"
    )
    assert reader.dsd_url.startswith(
        "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/datastructure/"
    )


def test_parse_statistics_payload():
    payload = {
        "id": ["geo", "time"],
        "size": [2, 2],
        "dimension": {
            "geo": {
                "label": "Geopolitical entity",
                "category": {
                    "index": {"DE": 0, "FR": 1},
                    "label": {"DE": "Germany", "FR": "France"},
                },
            },
            "time": {
                "label": "Time period",
                "category": {
                    "index": {"2020": 0, "2021": 1},
                    "label": {"2020": "2020", "2021": "2021"},
                },
            },
        },
        "value": {"0": 1.0, "1": 2.0, "2": 3.0, "3": 4.0},
    }

    result = EurostatReader._read_statistics_payload(payload)

    expected = pd.DataFrame(
        [[1.0, 3.0], [2.0, 4.0]],
        index=pd.DatetimeIndex(["2020-01-01", "2021-01-01"], name="TIME_PERIOD"),
        columns=pd.Index(["Germany", "France"], name="GEO"),
    )

    pd.testing.assert_frame_equal(result, expected)


def test_statistics_preferred_respects_monthly_date_range(monkeypatch):
    reader = EurostatReader("prc_hicp_manr", start="2020-02-01", end="2020-03-01")
    payload = {
        "id": ["time"],
        "size": [4],
        "dimension": {
            "time": {
                "category": {
                    "index": {"2020-04": 0, "2020-01": 1, "2020-03": 2, "2020-02": 3},
                    "label": {
                        "2020-04": "2020-04",
                        "2020-01": "2020-01",
                        "2020-03": "2020-03",
                        "2020-02": "2020-02",
                    },
                }
            }
        },
        "value": {"0": 4.0, "1": 1.0, "2": 3.0, "3": 2.0},
    }
    monkeypatch.setattr(reader, "_read_statistics_response", lambda: payload)
    result = reader.read()
    expected = pd.DataFrame(
        {"value": [2.0, 3.0]},
        index=pd.DatetimeIndex(["2020-02-01", "2020-03-01"], name="TIME_PERIOD"),
    )
    pd.testing.assert_frame_equal(result, expected)
