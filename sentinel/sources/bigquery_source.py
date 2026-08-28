"""BigQuery warehouse source.

Scale + cost notes:
  * Every query carries `maximum_bytes_billed`, so a mis-planned scan fails
    loudly instead of quietly billing for a full-table read.
  * Column statistics are computed in ONE aggregate pass per table.
  * Tables above `sample_rows` are profiled via TABLESAMPLE, while violation
    counts always run against the full table so reported numbers are exact.
"""
from __future__ import annotations

from ..config import settings
from ..models import ColumnProfile, Expectation, TableProfile
from .base import DataSource, safe_ident
from .predicates import violation_predicate

_NUMERIC = {"INT64", "INTEGER", "FLOAT64", "FLOAT", "NUMERIC", "BIGNUMERIC", "DECIMAL"}
_TEMPORAL = {"TIMESTAMP", "DATE", "DATETIME", "TIME"}
_SKIP = {"RECORD", "STRUCT", "ARRAY", "JSON", "GEOGRAPHY", "BYTES"}


class BigQuerySource(DataSource):
    dialect = "bigquery"

    def __init__(self, dataset_uri: str, max_bytes_billed: int = 20 * 1024**3) -> None:
        """`dataset_uri` is `project.dataset` or `bq://project.dataset`."""
        from google.cloud import bigquery

        raw = dataset_uri.replace("bq://", "").strip()
        parts = raw.split(".")
        if len(parts) == 2:
            self.project, self.dataset = parts
        elif len(parts) == 1 and settings.project:
            self.project, self.dataset = settings.project, parts[0]
        else:
            raise ValueError(f"expected 'project.dataset', got {dataset_uri!r}")

        self._bq = bigquery
        self._client = bigquery.Client(project=self.project)
        self._max_bytes = max_bytes_billed
        self._scanned = 0

    @property
    def uri(self) -> str:
        return f"bq://{self.project}.{self.dataset}"

    def _run(self, sql: str):
        job_config = self._bq.QueryJobConfig(
            maximum_bytes_billed=self._max_bytes,
            use_query_cache=True,
        )
        job = self._client.query(sql, job_config=job_config)
        rows = list(job.result())
        self._scanned += int(job.total_bytes_processed or 0)
        return rows

    def list_tables(self) -> list[str]:
        ref = f"{self.project}.{self.dataset}"
        return sorted(t.table_id for t in self._client.list_tables(ref))

    def _fq(self, table: str) -> str:
        return f"`{self.project}.{self.dataset}.{safe_ident(table)}`"

    # -- profiling ---------------------------------------------------------
    def profile_table(self, table: str) -> TableProfile:
        t = safe_ident(table)
        tbl = self._client.get_table(f"{self.project}.{self.dataset}.{t}")
        row_count = int(tbl.num_rows or 0)

        cols: list[tuple[str, str]] = []
        for f in tbl.schema:
            if f.field_type.upper() in _SKIP or f.mode == "REPEATED":
                continue
            try:
                cols.append((safe_ident(f.name), f.field_type.upper()))
            except ValueError:
                continue
        if not cols:
            return TableProfile(table=t, row_count=row_count, bytes_scanned=int(tbl.num_bytes or 0))

        sampled = row_count > settings.sample_rows and row_count > 0
        pct = min(100.0, max(0.1, settings.sample_rows / row_count * 100)) if sampled else 100.0
        scope = self._fq(t) + (f" TABLESAMPLE SYSTEM ({pct:.2f} PERCENT)" if sampled else "")

        selects = ["COUNT(*) AS n"]
        for c, ctype in cols:
            selects.append(f"COUNTIF(`{c}` IS NULL) AS `{c}__nulls`")
            selects.append(f"APPROX_COUNT_DISTINCT(`{c}`) AS `{c}__distinct`")
            if ctype in _NUMERIC:
                selects += [
                    f"MIN(`{c}`) AS `{c}__min`",
                    f"MAX(`{c}`) AS `{c}__max`",
                    f"AVG(`{c}`) AS `{c}__mean`",
                    f"STDDEV_POP(`{c}`) AS `{c}__std`",
                ]
            else:
                selects += [
                    f"CAST(MIN(`{c}`) AS STRING) AS `{c}__min`",
                    f"CAST(MAX(`{c}`) AS STRING) AS `{c}__max`",
                ]
            selects.append(
                f"ARRAY_AGG(DISTINCT CAST(`{c}` AS STRING) IGNORE NULLS "
                f"LIMIT {settings.max_sample_values}) AS `{c}__samples`"
            )

        row = self._run(f"SELECT {', '.join(selects)} FROM {scope}")[0]
        n = int(row["n"]) or 1

        profiles = []
        for c, ctype in cols:
            nulls = int(row.get(f"{c}__nulls") or 0)
            distinct = int(row.get(f"{c}__distinct") or 0)
            profiles.append(
                ColumnProfile(
                    name=c,
                    dtype=ctype,
                    null_count=nulls,
                    null_pct=round(nulls / n * 100, 3),
                    distinct_count=distinct,
                    distinct_pct=round(distinct / n * 100, 3),
                    min_value=_s(row.get(f"{c}__min")),
                    max_value=_s(row.get(f"{c}__max")),
                    mean=_f(row.get(f"{c}__mean")),
                    stddev=_f(row.get(f"{c}__std")),
                    sample_values=[str(v)[:120] for v in (row.get(f"{c}__samples") or [])],
                )
            )

        return TableProfile(
            table=t,
            row_count=row_count,
            bytes_scanned=int(tbl.num_bytes or 0),
            columns=profiles,
            sampled=sampled,
            sample_rows=settings.sample_rows if sampled else None,
        )

    # -- validation --------------------------------------------------------
    def count_violations(self, table: str, exp: Expectation) -> tuple[int, int]:
        fq = self._fq(table)

        if exp.kind == "unique":
            c = safe_ident(exp.column)
            sql = (
                f"SELECT (SELECT COUNT(*) FROM {fq}) AS total, "
                f"COALESCE((SELECT SUM(cnt) FROM (SELECT COUNT(*) cnt FROM {fq} "
                f"WHERE `{c}` IS NOT NULL GROUP BY `{c}` HAVING COUNT(*) > 1)), 0) AS bad"
            )
        else:
            pred = violation_predicate(exp, self.dialect, lambda c: f"`{c}`")
            sql = f"SELECT COUNT(*) AS total, COUNTIF({pred}) AS bad FROM {fq}"

        row = self._run(sql)[0]
        return int(row["bad"] or 0), int(row["total"] or 0)

    @property
    def bytes_scanned(self) -> int:
        return self._scanned


def _s(v) -> str | None:
    return None if v is None else str(v)[:200]


def _f(v) -> float | None:
    try:
        return None if v is None else round(float(v), 6)
    except (TypeError, ValueError):
        return None
