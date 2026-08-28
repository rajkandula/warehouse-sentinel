"""Translate an Expectation into a SQL predicate matching VIOLATING rows.

Kept separate from the sources so DuckDB and BigQuery share one audited code
path, and so the translation is unit-testable without a warehouse.

Identifier quoting is injected by the caller (`quote`) rather than patched into
the finished string: a regex pattern may legitimately contain the column name,
and naive substitution would corrupt it.
"""
from __future__ import annotations

from typing import Callable

from ..models import Expectation
from .base import UnsupportedExpectation, safe_ident, sql_str

Quoter = Callable[[str], str]


def violation_predicate(exp: Expectation, dialect: str, quote: Quoter) -> str:
    col = quote(safe_ident(exp.column))
    kind = exp.kind
    str_cast = "STRING" if dialect == "bigquery" else "VARCHAR"

    if kind == "not_null":
        return f"{col} IS NULL"

    if kind == "range":
        if exp.min_value is None and exp.max_value is None:
            raise UnsupportedExpectation("range expectation without bounds")
        parts = []
        if exp.min_value is not None:
            parts.append(f"{col} < {float(exp.min_value)}")
        if exp.max_value is not None:
            parts.append(f"{col} > {float(exp.max_value)}")
        return f"{col} IS NOT NULL AND ({' OR '.join(parts)})"

    if kind == "allowed_values":
        if not exp.allowed_values:
            raise UnsupportedExpectation("allowed_values expectation with empty set")
        vals = ", ".join(sql_str(v) for v in exp.allowed_values[:500])
        return f"{col} IS NOT NULL AND CAST({col} AS {str_cast}) NOT IN ({vals})"

    if kind == "regex":
        if not exp.pattern:
            raise UnsupportedExpectation("regex expectation without pattern")
        pat = sql_str(exp.pattern)
        if dialect == "bigquery":
            return f"{col} IS NOT NULL AND NOT REGEXP_CONTAINS(CAST({col} AS STRING), r{pat})"
        return f"{col} IS NOT NULL AND NOT regexp_matches(CAST({col} AS VARCHAR), {pat})"

    if kind == "freshness":
        hours = int(float(exp.max_age_hours or 24.0))
        if dialect == "bigquery":
            return (
                f"{col} IS NOT NULL AND {col} < "
                f"TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {hours} HOUR)"
            )
        return f"{col} IS NOT NULL AND {col} < (now() - INTERVAL {hours} HOUR)"

    if kind == "unique":
        # Requires an aggregate; the source handles it with a GROUP BY query.
        raise UnsupportedExpectation("unique is evaluated via aggregate query")

    raise UnsupportedExpectation(f"unsupported expectation kind: {kind}")
