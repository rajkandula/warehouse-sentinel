"""Source registry: resolve a URI to a concrete DataSource."""
from __future__ import annotations

from .base import DataSource, UnsupportedExpectation, safe_ident

__all__ = ["DataSource", "UnsupportedExpectation", "safe_ident", "open_source"]


def open_source(uri: str) -> DataSource:
    """Resolve a source URI.

    bq://project.dataset  or  project.dataset  -> BigQuery
    ./path, file://path, *.parquet, *.csv      -> DuckDB
    """
    u = (uri or "").strip()
    if u.startswith("bq://") or (u.count(".") == 1 and "/" not in u and not u.endswith((".parquet", ".csv"))):
        from .bigquery_source import BigQuerySource

        return BigQuerySource(u)

    from .duckdb_source import DuckDBSource

    return DuckDBSource(u.replace("file://", ""))
