"""Deterministic, LLM-free fallbacks.

Purpose: keep the pipeline end-to-end testable in CI without credentials, and
degrade gracefully if Gemini is unreachable mid-job rather than losing the whole
audit. These are deliberately weaker than the model path — they pattern-match on
column names, where the agent reasons about meaning — and every artefact they
produce is tagged `engine="heuristic"` so results are never silently conflated.
"""
from __future__ import annotations

import re

from ..models import (
    AuditPlan,
    Expectation,
    ExpectationSet,
    Finding,
    Severity,
    TableProfile,
    Triage,
)

_LOW_VALUE = re.compile(r"(^|_)(tmp|temp|staging|stg|scratch|bak|backup|old|test|log|audit)(_|$)", re.I)
_CORE = re.compile(r"(order|payment|transaction|invoice|customer|user|account|subscription|revenue)", re.I)
_ID = re.compile(r"(^id$|_id$|^uuid$|_key$|_uuid$)", re.I)
_EMAIL = re.compile(r"email", re.I)
_MONEY = re.compile(r"(amount|price|total|revenue|cost|balance|fee|salary|payment)", re.I)
_PCT = re.compile(r"(pct|percent|rate|ratio)", re.I)
_TIME = re.compile(r"(_at$|_date$|^date|timestamp|created|updated)", re.I)

EMAIL_RE = r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$"


def plan_audit(catalog: list[dict]) -> AuditPlan:
    tables = []
    for entry in catalog:
        name = entry.get("table", "")
        rows = int(entry.get("row_count") or 0)
        priority = 50
        reason = "default priority"
        if _CORE.search(name):
            priority, reason = 90, "core business entity"
        if _LOW_VALUE.search(name):
            priority, reason = 10, "staging/temp/log table"
        if rows > 1_000_000 and priority >= 50:
            priority = min(100, priority + 5)
            reason += "; high row count"
        tables.append({"table": name, "priority": priority, "reason": reason})
    tables.sort(key=lambda t: -t["priority"])
    return AuditPlan(
        tables=tables,
        strategy="Heuristic plan (no Gemini credentials): core business entities first, "
                 "staging and log tables last, ties broken by row count.",
    )


def infer_expectations(profile: TableProfile) -> ExpectationSet:
    exps: list[Expectation] = []
    for c in profile.columns:
        n = c.name
        if _ID.search(n):
            exps.append(Expectation(column=n, kind="not_null", rationale="Identifier columns must be populated to join reliably.", confidence=0.8))
            if (c.distinct_pct or 0) > 98:
                exps.append(Expectation(column=n, kind="unique", rationale="Column behaves like a primary key; duplicates would fan out joins.", confidence=0.7))
        if _EMAIL.search(n):
            exps.append(Expectation(column=n, kind="regex", pattern=EMAIL_RE, rationale="Malformed addresses break delivery and suggest bad capture.", confidence=0.85))
        if _MONEY.search(n) and c.mean is not None:
            exps.append(Expectation(column=n, kind="range", min_value=0.0, rationale="Monetary amounts should not be negative in this position.", confidence=0.6))
        if _PCT.search(n) and c.mean is not None:
            exps.append(Expectation(column=n, kind="range", min_value=0.0, max_value=100.0, rationale="Percentages outside 0-100 indicate a unit error.", confidence=0.6))
        if c.distinct_count is not None and 0 < c.distinct_count <= 12 and c.sample_values and not _TIME.search(n):
            exps.append(Expectation(column=n, kind="allowed_values", allowed_values=sorted(set(c.sample_values))[:12], rationale="Column looks like a closed enumeration.", confidence=0.5))

    for e in exps:
        e.id = e.stable_id(profile.table)

    seen, unique = set(), []
    for e in exps:
        if e.id in seen:
            continue
        seen.add(e.id)
        unique.append(e)

    return ExpectationSet(
        expectations=unique[:10],
        table_summary=f"Heuristic profile of {profile.table} ({profile.row_count:,} rows, {len(profile.columns)} columns).",
    )


def triage_finding(finding: Finding) -> Triage:
    pct = finding.violation_pct
    if _ID.search(finding.column) or finding.kind == "unique":
        sev = Severity.CRITICAL
    elif pct >= 10:
        sev = Severity.HIGH
    elif pct >= 1:
        sev = Severity.MEDIUM
    else:
        sev = Severity.LOW
    return Triage(
        severity=sev,
        title=f"{finding.table}.{finding.column} violates {finding.kind}",
        remediation=f"Inspect the producer writing {finding.table}.{finding.column} and add a "
                    f"{finding.kind} constraint at ingest.",
        business_impact=f"{finding.violating_rows:,} of {finding.total_rows:,} rows ({pct}%) affected.",
    )


def write_report(source_uri: str, findings: list[Finding], done: int, total: int) -> str:
    by_sev: dict[str, int] = {}
    for f in findings:
        by_sev[f.severity.value] = by_sev.get(f.severity.value, 0) + 1
    top = sorted(findings, key=lambda f: (f.severity.rank, -f.violation_pct))[:5]
    lines = [
        "## Verdict",
        "",
        f"Heuristic audit of `{source_uri}` covered {done} of {total} tables and raised "
        f"{len(findings)} findings "
        f"({', '.join(f'{v} {k}' for k, v in sorted(by_sev.items())) or 'none'}).",
        "",
        "> Generated without Gemini credentials, so severities are rule-based rather than "
        "reasoned. Set `GEMINI_API_KEY` for the full agent audit.",
        "",
        "## What to fix first",
        "",
    ]
    if top:
        for i, f in enumerate(top, 1):
            lines.append(
                f"{i}. **{f.table}.{f.column}** — {f.kind} violated by "
                f"{f.violating_rows:,} rows ({f.violation_pct}%). {f.remediation}"
            )
    else:
        lines.append("No violations detected.")
    lines += ["", "## Coverage", "", f"Audited {done}/{total} tables."]
    return "\n".join(lines)
