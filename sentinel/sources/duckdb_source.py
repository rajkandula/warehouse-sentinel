"""Local warehouse backed by DuckDB over Parquet/CSV.

Used for development, CI and the offline demo. DuckDB executes the same
pushdown aggregate strategy as BigQuery, so the code path under test is the
code path that runs in production.
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb

from ..config import settings
from ..models import ColumnProfile, Expectation, TableProfile
from .base import DataSource, UnsupportedExpectation, safe_ident
from .predicates import violation_predicate

_NUMERIC = {"BIGINT", "INTEGER", "DOUBLE", "DECIMAL", "FLOAT", "HUGEINT", "SMALLINT", "TINYINT", "UBIGINT", "UINTEGER"}
_TEMPORAL = {"TIMESTAMP", "DATE", "TIMESTAMP WITH TIME ZONE", "TIME"}


class DuckDBSource(DataSource):
    dialect = "duckdb"

    def __init__(self, path: str) -> None:
        self._path = Path(path).expanduser().resolve()
        if not self._path.exists():
            raise FileNotFoundError(f"data path not found: {self._path}")
        self._con = duckdb.connect(":memory:")
        self._tables: dict[str, str] = {}
        self._register()

    @property
    def uri(self) -> str:
        return f"duckdb://{self._path}"

    def _register(self) -> None:
        files: list[Path] = []
        if self._path.is_file():
            files = [self._path]
        else:
            for ext in ("*.parquet", "*.csv"):
                files.extend(sorted(self._path.glob(ext)))
        if not files:
            raise ValueError(f"no .parquet or .csv files under {self._path}")
        for f in files:
            name = f.stem.replace("-", "_").replace(".", "_")
            reader = "read_parquet" if f.suffix == ".parquet" else "read_csv_auto"
            self._con.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM {reader}({_lit(str(f))})')
            self._tables[name] = str(f)

    def _cur(self):
        """A fresh cursor per call.

        A single DuckDB connection is not safe for concurrent use across
        threads, and the engine audits several tables in parallel. `cursor()`
        shares the underlying database while isolating execution state.
        """
        return self._con.cursor()

    def list_tables(self) -> list[str]:
        return sorted(self._tables)

    def close(self) -> None:
        self._con.close()

    # -- profiling ---------------------------------------------------------
    def profile_table(self, table: str) -> TableProfile:
        t = safe_ident(table)
        con = self._cur()
        row_count = con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
        schema = con.execute(f'DESCRIBE "{t}"').fetchall()

        sample_n = settings.sample_rows
        sampled = row_count > sample_n
        scope = f'(SELECT * FROM "{t}" USING SAMPLE {sample_n} ROWS)' if sampled else f'"{t}"'

        # One aggregate pass computes every column statistic at once.
        selects: list[str] = ["COUNT(*) AS __n"]
        cols = []
        for cname, ctype, *_ in schema:
            try:
                c = safe_ident(cname)
            except ValueError:
                continue
            cols.append((c, str(ctype).upper()))
            selects.append(f'SUM(CASE WHEN "{c}" IS NULL THEN 1 ELSE 0 END) AS "{c}__nulls"')
            selects.append(f'COUNT(DISTINCT "{c}") AS "{c}__distinct"')
            base = str(ctype).upper().split("(")[0]
            if base in _NUMERIC:
                selects.append(f'MIN("{c}") AS "{c}__min"')
                selects.append(f'MAX("{c}") AS "{c}__max"')
                selects.append(f'AVG("{c}") AS "{c}__mean"')
                selects.append(f'STDDEV_POP("{c}") AS "{c}__std"')
            elif base in _TEMPORAL:
                selects.append(f'CAST(MIN("{c}") AS VARCHAR) AS "{c}__min"')
                selects.append(f'CAST(MAX("{c}") AS VARCHAR) AS "{c}__max"')
            else:
                selects.append(f'MIN(CAST("{c}" AS VARCHAR)) AS "{c}__min"')
                selects.append(f'MAX(CAST("{c}" AS VARCHAR)) AS "{c}__max"')

        sql = f"SELECT {', '.join(selects)} FROM {scope}"
        cur = con.execute(sql)
        values = cur.fetchone()
        if values is None:
            return TableProfile(table=t, row_count=int(row_count), columns=[])
        # Map by cursor description rather than going through pandas: keeps the
        # dependency set small and avoids materialising a DataFrame per table.
        names = [d[0] for d in cur.description]
        row = dict(zip(names, values))
        n = int(row.get("__n") or 0) or 1

        profiles: list[ColumnProfile] = []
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
                    sample_values=self._samples(t, c),
                )
            )

        return TableProfile(
            table=t,
            row_count=int(row_count),
            bytes_scanned=os.path.getsize(self._tables[t]) if t in self._tables else 0,
            columns=profiles,
            sampled=sampled,
            sample_rows=sample_n if sampled else None,
        )

    def _samples(self, table: str, column: str) -> list[str]:
        k = settings.max_sample_values
        try:
            rows = self._cur().execute(
                f'SELECT DISTINCT CAST("{column}" AS VARCHAR) v FROM "{table}" '
                f'WHERE "{column}" IS NOT NULL LIMIT {k}'
            ).fetchall()
        except Exception:
            return []
        return [str(r[0])[:120] for r in rows]

    # -- validation --------------------------------------------------------
    def count_violations(self, table: str, exp: Expectation) -> tuple[int, int]:
        t = safe_ident(table)
        con = self._cur()
        total = int(con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0])

        if exp.kind == "unique":
            c = safe_ident(exp.column)
            dup = con.execute(
                f'SELECT COALESCE(SUM(cnt), 0) FROM (SELECT COUNT(*) cnt FROM "{t}" '
                f'WHERE "{c}" IS NOT NULL GROUP BY "{c}" HAVING COUNT(*) > 1) d'
            ).fetchone()[0]
            return int(dup or 0), total

        pred = violation_predicate(exp, self.dialect, lambda c: f'"{c}"')
        bad = con.execute(f'SELECT COUNT(*) FROM "{t}" WHERE {pred}').fetchone()[0]
        return int(bad or 0), total


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _s(v) -> str | None:
    return None if v is None else str(v)[:200]


def _f(v) -> float | None:
    try:
        return None if v is None else round(float(v), 6)
    except (TypeError, ValueError):
        return None
