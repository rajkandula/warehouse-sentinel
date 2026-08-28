"""The SQL translation layer is the security boundary: expectations are authored
by an LLM, so these tests pin down what is and is not allowed through."""
from __future__ import annotations

import pytest

from sentinel.models import Expectation
from sentinel.sources.base import UnsupportedExpectation, safe_ident, sql_str
from sentinel.sources.predicates import violation_predicate

Q = lambda c: f'"{c}"'  # noqa: E731


def test_safe_ident_accepts_normal_columns():
    assert safe_ident("customer_id") == "customer_id"


@pytest.mark.parametrize("bad", ["a b", "drop table", "x;--", "", "1col", "a'b", "a-b"])
def test_safe_ident_rejects_injection(bad):
    with pytest.raises(ValueError):
        safe_ident(bad)


def test_sql_str_escapes_quotes_but_not_backslashes():
    # Backslashes must survive: SQL treats them literally and doubling them
    # silently breaks every regex expectation.
    assert sql_str("O'Brien") == "'O''Brien'"
    assert sql_str(r"^\d+$") == r"'^\d+$'"


def test_not_null_predicate():
    e = Expectation(column="email", kind="not_null", rationale="r")
    assert violation_predicate(e, "duckdb", Q) == '"email" IS NULL'


def test_range_predicate_both_bounds():
    e = Expectation(column="pct", kind="range", min_value=0, max_value=100, rationale="r")
    sql = violation_predicate(e, "duckdb", Q)
    assert '"pct" < 0.0' in sql and '"pct" > 100.0' in sql


def test_range_without_bounds_is_rejected():
    e = Expectation(column="pct", kind="range", rationale="r")
    with pytest.raises(UnsupportedExpectation):
        violation_predicate(e, "duckdb", Q)


def test_allowed_values_quotes_literals():
    e = Expectation(column="status", kind="allowed_values",
                    allowed_values=["paid", "o'hare"], rationale="r")
    sql = violation_predicate(e, "duckdb", Q)
    assert "'paid'" in sql and "'o''hare'" in sql


def test_regex_dialects_differ():
    e = Expectation(column="email", kind="regex", pattern=r"^\S+@\S+$", rationale="r")
    assert "regexp_matches" in violation_predicate(e, "duckdb", Q)
    assert "REGEXP_CONTAINS" in violation_predicate(e, "bigquery", lambda c: f"`{c}`")


def test_unique_is_deferred_to_the_source():
    e = Expectation(column="id", kind="unique", rationale="r")
    with pytest.raises(UnsupportedExpectation):
        violation_predicate(e, "duckdb", Q)


def test_injection_via_column_name_is_blocked():
    e = Expectation(column="id; DROP TABLE users --", kind="not_null", rationale="r")
    with pytest.raises(ValueError):
        violation_predicate(e, "duckdb", Q)
