"""
Tests for parsers.py. Each test writes a small GTFS file to pytest's tmp_path
and reads it back, so the read options in load_raw are exercised on real
bytes rather than on DataFrames built in memory.
"""
import pandas as pd
import pytest

from gtfs_static.parsers import load, load_raw


def write(tmp_path, name, text, encoding="utf-8"):
    (tmp_path / name).write_text(text, encoding=encoding, newline="")


# ---------- load_raw ----------

def test_load_raw_keeps_leading_zeros_in_ids(tmp_path):
    write(tmp_path, "stops.txt", "stop_id,stop_lat\r\n0042,51.0\r\n")
    df = load_raw("stops.txt", tmp_path)
    assert df["stop_id"].tolist() == ["0042"]
    assert df["stop_lat"].tolist() == ["51.0"]  # no numeric inference either


def test_load_raw_keeps_na_like_strings_and_nulls_only_empty_fields(tmp_path):
    write(tmp_path, "stops.txt", "stop_id,stop_code\r\nNA,NULL\r\nS2,\r\n")
    df = load_raw("stops.txt", tmp_path)
    assert df["stop_id"].tolist() == ["NA", "S2"]
    assert df["stop_code"].iloc[0] == "NULL"
    assert pd.isna(df["stop_code"].iloc[1])


def test_load_raw_strips_byte_order_mark(tmp_path):
    write(tmp_path, "stops.txt", "stop_id\r\nS1\r\n", encoding="utf-8-sig")
    df = load_raw("stops.txt", tmp_path)
    assert list(df.columns) == ["stop_id"]


def test_load_raw_raises_when_file_missing(tmp_path):
    with pytest.raises(FileNotFoundError, match="stops.txt"):
        load_raw("stops.txt", tmp_path)


# ---------- load ----------

def test_load_raises_on_missing_required_column(tmp_path):
    write(tmp_path, "routes.txt", "route_id\r\nR1\r\n")  # route_type missing
    with pytest.raises(ValueError, match="route_type"):
        load("routes.txt", tmp_path)


def test_load_rejects_file_not_in_schemas(tmp_path):
    with pytest.raises(KeyError, match="feed_info.txt"):
        load("feed_info.txt", tmp_path)
