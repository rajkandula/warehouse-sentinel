"""DataSource contract.

Both implementations push aggregate SQL down to the engine. Sentinel never
materialises table rows in Python, which is what lets a single Cloud Run
instance audit tables far larger than its memory.
"""
from __future__ import annotations

import re
from abc import ABC, abstractmethod

from ..models import ColumnProfile, Expectation, TableProfile

# Conservative identifier allow-list. Expectations are authored by an LLM, so
# every identifier is re-validated against the real schema before it reaches
# a query string.
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


class UnsupportedExpectation(Exception):
    """Raised for expectation kinds this source cannot evaluate in SQL."""


def safe_ident(name: str) -> str:
    if not _IDENT_RE.match(name or ""):
        raise ValueError(f"unsafe identifier: {name!r}")
    return name


def sql_str(value: str) -> str:
    """Single-quote a SQL literal.

    Only the quote character is doubled. Backslashes are NOT escaped: both
    DuckDB and BigQuery treat a backslash in a standard string literal as a
    literal character, and doubling it silently corrupts regex patterns
    (``\\s`` would become ``\\\\s`` and match nothing).
    """
    return "'" + str(value).replace("'", "''") + "'"


class DataSource(ABC):
    """A queryable collection of tables."""

    dialect: str = "generic"

    @property
    @abstractmethod
    def uri(self) -> str: ...

    @abstractmethod
    def list_tables(self) -> list[str]: ...

    @abstractmethod
    def profile_table(self, table: str) -> TableProfile: ...

    @abstractmethod
    def count_violations(self, table: str, exp: Expectation) -> tuple[int, int]:
        """Return (violating_rows, total_rows) for one expectation."""

    def close(self) -> None:  # pragma: no cover - optional hook
        return None

    # -- shared helpers ---------------------------------------------------
    @staticmethod
    def _column_index(profile: TableProfile) -> dict[str, ColumnProfile]:
        return {c.name: c for c in profile.columns}
