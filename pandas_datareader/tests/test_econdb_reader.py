from unittest.mock import Mock

from requests import Session

from pandas_datareader import data


def test_dataset_aligns_columns_by_metadata_key():
    metadata = [
        {"GEO:Country": "US:United States", "UNIT:Units": "IDX:Index"},
        {"UNIT:Units": "IDX:Index", "GEO:Country": "GB:United Kingdom"},
        {"GEO:Country": "DE:Germany"},
    ]
    session = Mock(spec=Session)
    session.get.return_value.json.return_value = {
        "results": [
            {
                "additional_metadata": head,
                "data": {"dates": ["2025-01-01"], "values": [101 + i * 101]},
            }
            for i, head in enumerate(metadata)
        ]
    }

    result = data.DataReader(
        "dataset=FIXTURE",
        "econdb",
        start="2025-01-01",
        end="2025-01-02",
        api_key="fake",
        session=session,
    )

    assert result.columns.names == ["Country", "Units"]
    assert list(result.columns) == [
        ("United States", "Index"),
        ("United Kingdom", "Index"),
        ("Germany", "None"),
    ]
    assert result.iloc[0].tolist() == [101, 202, 303]
    assert metadata[2] == {"GEO:Country": "DE:Germany"}
