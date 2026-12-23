# pylint: disable-msg=E1101,W0613,W0603


from collections import OrderedDict
import itertools
import re
import sys

import numpy as np
import pandas as pd

from pandas_datareader.io.util import _read_content


def read_jsdmx(path_or_buf):
    """
    Convert a SDMX-JSON string to pandas object

    Parameters
    ----------
    path_or_buf : a valid SDMX-JSON string or file-like
        https://github.com/sdmx-twg/sdmx-json

    Returns
    -------
    results : Series, DataFrame, or dictionary of Series or DataFrame.
    """

    jdata = _read_content(path_or_buf)

    try:
        import simplejson as json
    except ImportError as exc:
        if sys.version_info[:2] < (2, 7):
            raise ImportError("simplejson is required in python 2.6") from exc
        import json

    if isinstance(jdata, dict):
        data = jdata
    else:
        data = json.loads(jdata, object_pairs_hook=OrderedDict)

    if "structure" in data:
        structure = data["structure"]
        index = _parse_dimensions(structure["dimensions"]["observation"])
        columns = _parse_dimensions(structure["dimensions"]["series"])

        dataset = data["dataSets"]
        if len(dataset) != 1:
            raise ValueError("length of 'dataSets' must be 1")
        dataset = dataset[0]
        values = _parse_values(dataset, index=index, columns=columns)
    elif "data" in data and (
        "structures" in data["data"] or "structure" in data["data"]
    ):
        structure = _get_message_structure(data)
        observation_dims = _normalize_v2_dimensions(
            structure["dimensions"]["observation"]
        )
        series_dims = _normalize_v2_dimensions(structure["dimensions"]["series"])
        index = _parse_dimensions(observation_dims)
        columns = _parse_dimensions(series_dims)

        dataset = data["data"]["dataSets"]
        if len(dataset) != 1:
            raise ValueError("length of 'dataSets' must be 1")
        dataset = dataset[0]
        values = _parse_values(dataset, index=index, columns=columns)
    else:
        raise ValueError("Unsupported SDMX-JSON payload structure")

    df = pd.DataFrame(values, columns=columns, index=index)
    return df


def _get_message_structure(data):
    """Return the data structure of an SDMX-JSON message with a ``data`` envelope.

    SDMX-JSON 2.0 messages carry a list under ``data.structures``; the OECD
    endpoint, which answers with SDMX-JSON 1.0 inside the same envelope, carries
    a single object under ``data.structure``.
    """
    envelope = data["data"]
    if "structures" in envelope:
        return envelope["structures"][0]
    return envelope["structure"]


def _normalize_v2_dimensions(dimensions):
    normalized = []
    for dim in dimensions:
        item = {
            "name": dim["name"],
            "values": [{"name": value["name"]} for value in dim["values"]],
        }
        if dim.get("id") == "TIME_PERIOD":
            item["role"] = "TIME_PERIOD"
        normalized.append(item)
    return normalized


def _get_indexer(index):
    if index.nlevels == 1:
        return [str(i) for i in range(len(index))]
    else:
        it = itertools.product(*[range(len(level)) for level in index.levels])
        return [":".join(map(str, i)) for i in it]


def _fix_quarter_values(value):
    """Make raw quarter values Pandas-friendly (e.g. 'Q4-2018' -> '2018Q4')."""
    m = re.match(r"Q([1-4])-(\d\d\d\d)", value)
    if not m:
        return value
    quarter, year = m.groups()
    value = f"{quarter}Q{year}"
    return value


def _parse_values(dataset, index, columns):
    size = len(index)
    series = dataset["series"]

    values = []
    # for s_key, s_value in iteritems(series):
    for s_key in _get_indexer(columns):
        try:
            observations = series[s_key]["observations"]
            observed = []
            for o_key in _get_indexer(index):
                try:
                    observed.append(observations[o_key][0])
                except KeyError:
                    observed.append(np.nan)
        except KeyError:
            observed = [np.nan] * size

        values.append(observed)

    return np.transpose(np.array(values))


def _parse_dimensions(dimensions):
    arrays = []
    names = []
    for key in dimensions:
        values = [v["name"] for v in key["values"]]

        role = key.get("role", None)
        if role in ("time", "TIME_PERIOD"):
            values = [_fix_quarter_values(v) for v in values]
            values = pd.DatetimeIndex(values)

        arrays.append(values)
        names.append(key["name"])
    midx = pd.MultiIndex.from_product(arrays, names=names)
    if len(arrays) == 1 and isinstance(midx, pd.MultiIndex):
        # Fix for pandas >= 0.21
        midx = midx.levels[0]

    return midx
