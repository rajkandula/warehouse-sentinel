"""Domain models for Warehouse Sentinel.

Every object that crosses a process boundary (queue message, checkpoint row,
API response) is defined here as a Pydantic model so that the local and cloud
backends serialise identically.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Severity(str, Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"

    @property
    def rank(self) -> int:
        return {"critical": 0, "high": 1, "medium": 2, "low": 3}[self.value]


class TaskState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    SKIPPED = "skipped"


class JobState(str, Enum):
    QUEUED = "queued"
    PLANNING = "planning"
    SCANNING = "scanning"
    SYNTHESIZING = "synthesizing"
    COMPLETE = "complete"
    FAILED = "failed"
    BUDGET_EXCEEDED = "budget_exceeded"


# --------------------------------------------------------------------------
# Profiling: the compact statistical fingerprint we send to Gemini.
# Raw rows never leave the warehouse.
# --------------------------------------------------------------------------

class ColumnProfile(BaseModel):
    name: str
    dtype: str
    null_count: int = 0
    null_pct: float = 0.0
    distinct_count: int | None = None
    distinct_pct: float | None = None
    min_value: str | None = None
    max_value: str | None = None
    mean: float | None = None
    stddev: float | None = None
    sample_values: list[str] = Field(default_factory=list)
    top_patterns: list[str] = Field(default_factory=list)


class TableProfile(BaseModel):
    table: str
    row_count: int
    bytes_scanned: int = 0
    columns: list[ColumnProfile] = Field(default_factory=list)
    profiled_at: datetime = Field(default_factory=utcnow)
    sampled: bool = False
    sample_rows: int | None = None

    def fingerprint(self) -> str:
        """Stable hash of the shape. Used to skip re-inference when a table
        has not structurally changed since the last run (idempotency)."""
        basis = "|".join(
            f"{c.name}:{c.dtype}:{round(c.null_pct, 2)}:{c.distinct_count}"
            for c in sorted(self.columns, key=lambda c: c.name)
        )
        return hashlib.sha256(f"{self.table}|{basis}".encode()).hexdigest()[:16]


# --------------------------------------------------------------------------
# Expectations: what Gemini believes should be true of the data.
# --------------------------------------------------------------------------

ExpectationKind = Literal[
    "not_null",
    "unique",
    "range",
    "allowed_values",
    "regex",
    "freshness",
    "referential",
    "monotonic",
]


class Expectation(BaseModel):
    """A single machine-checkable assertion about a column."""
    id: str = ""
    column: str
    kind: ExpectationKind
    rationale: str = Field(description="Why the agent believes this should hold")
    confidence: float = Field(ge=0.0, le=1.0, default=0.5)
    # kind-specific parameters
    min_value: float | None = None
    max_value: float | None = None
    allowed_values: list[str] | None = None
    pattern: str | None = None
    max_null_pct: float | None = None
    max_age_hours: float | None = None

    def stable_id(self, table: str) -> str:
        basis = f"{table}|{self.column}|{self.kind}|{self.pattern}|{self.allowed_values}|{self.min_value}|{self.max_value}"
        return hashlib.sha256(basis.encode()).hexdigest()[:16]


class ExpectationSet(BaseModel):
    """Structured output contract for the expectation-inference agent."""
    expectations: list[Expectation] = Field(default_factory=list)
    table_summary: str = ""


# --------------------------------------------------------------------------
# Findings: an expectation that failed against real data.
# --------------------------------------------------------------------------

class Finding(BaseModel):
    id: str
    job_id: str
    table: str
    column: str
    kind: str
    severity: Severity = Severity.MEDIUM
    title: str = ""
    detail: str = ""
    violating_rows: int = 0
    total_rows: int = 0
    violation_pct: float = 0.0
    rationale: str = ""
    remediation: str = ""
    confidence: float = 0.5
    detected_at: datetime = Field(default_factory=utcnow)

    @property
    def is_material(self) -> bool:
        return self.violating_rows > 0


class Triage(BaseModel):
    """Structured output contract for the triage agent."""
    severity: Severity
    title: str
    remediation: str
    business_impact: str = ""


# --------------------------------------------------------------------------
# Job + task orchestration
# --------------------------------------------------------------------------

class TableTask(BaseModel):
    """One unit of resumable work: audit exactly one table."""
    job_id: str
    table: str
    state: TaskState = TaskState.PENDING
    attempts: int = 0
    priority: int = 50
    reason: str = ""
    error: str | None = None
    profile_fingerprint: str | None = None
    findings_count: int = 0
    tokens_used: int = 0
    started_at: datetime | None = None
    finished_at: datetime | None = None

    @property
    def task_id(self) -> str:
        return f"{self.job_id}:{self.table}"


class AuditPlan(BaseModel):
    """Structured output contract for the planner agent."""
    tables: list[dict[str, Any]] = Field(default_factory=list)
    strategy: str = ""


class Job(BaseModel):
    id: str
    source_uri: str
    state: JobState = JobState.QUEUED
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)
    finished_at: datetime | None = None
    tables_total: int = 0
    tables_done: int = 0
    tables_failed: int = 0
    findings_count: int = 0
    tokens_used: int = 0
    cost_usd: float = 0.0
    bytes_scanned: int = 0
    strategy: str = ""
    report_markdown: str | None = None
    error: str | None = None

    @property
    def progress(self) -> float:
        if not self.tables_total:
            return 0.0
        return round((self.tables_done + self.tables_failed) / self.tables_total, 4)

    @property
    def is_terminal(self) -> bool:
        return self.state in {JobState.COMPLETE, JobState.FAILED, JobState.BUDGET_EXCEEDED}
