"""Profiling must summarise without materialising rows, and must not choke on
odd column types."""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from sentinel.sources.duckdb_source import DuckDBSource


@pytest.fixture()
def source():
    with tempfile.TemporaryDirectory() as d:
        data = Path(d)
        con = duckdb.connect(":memory:")
        con.execute(
            """
            CREATE TABLE t AS SELECT * FROM (VALUES
                (1,'US',3.5,TIMESTAMP '2026-01-01 00:00:00'),
                (2,'GB',4.5,TIMESTAMP '2026-02-01 00:00:00'),
                (3,NULL,NULL,TIMESTAMP '2026-03-01 00:00:00')
            ) v(id, country, score, seen_at)
            """
        )
        con.execute(f"COPY t TO '{data / 't.parquet'}' (FORMAT PARQUET)")
        con.close()
        yield DuckDBSource(str(data))


def test_profile_reports_counts_and_stats(source):
    p = source.profile_table("t")
    assert p.row_count == 3
    cols = {c.name: c for c in p.columns}
    assert cols["country"].null_count == 1
    assert cols["country"].null_pct == pytest.approx(33.333, abs=0.01)
    assert cols["score"].mean == pytest.approx(4.0)
    assert cols["id"].distinct_count == 3
    assert cols["seen_at"].min_value is not None


def test_fingerprint_is_stable_and_shape_sensitive(source):
    a = source.profile_table("t")
    b = source.profile_table("t")
    assert a.fingerprint() == b.fingerprint()
    b.columns[0].dtype = "VARCHAR"
    assert a.fingerprint() != b.fingerprint()


def test_unknown_table_is_rejected(source):
    with pytest.raises(Exception):
        source.profile_table("no_such_table")
