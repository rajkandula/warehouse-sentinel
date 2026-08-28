"""The three bulk-path agents: plan, infer expectations, triage findings,
plus final report synthesis.

These run on the GenAI SDK directly (not ADK) because they are high-volume,
single-shot, strictly-schema'd calls where a hard token ceiling and predictable
cost matter more than conversational tooling.
"""
from __future__ import annotations

import json

from ..llm import GeminiClient
from ..models import AuditPlan, ExpectationSet, Finding, TableProfile, Triage
from ..telemetry import span
from . import heuristics
from .prompts import EXPECTATION_SYSTEM, PLANNER_SYSTEM, REPORT_SYSTEM, TRIAGE_SYSTEM


# ---------------------------------------------------------------- planner ---
def plan_audit(client: GeminiClient, catalog: list[dict], *, use_llm: bool = True) -> AuditPlan:
    if not (use_llm and client.available) or not catalog:
        return heuristics.plan_audit(catalog)

    payload = json.dumps(catalog[:400], indent=None)
    with span("agent.planner", tables=len(catalog)):
        plan = client.structured(
            prompt=f"Table catalog:\n{payload}\n\nProduce the audit plan.",
            schema=AuditPlan,
            system=PLANNER_SYSTEM,
            thinking="low",
            step="planner",
        )
    known = {c["table"] for c in catalog}
    plan.tables = [t for t in plan.tables if t.get("table") in known]
    if not plan.tables:
        return heuristics.plan_audit(catalog)
    return plan


# ----------------------------------------------------------- expectations ---
def infer_expectations(
    client: GeminiClient, profile: TableProfile, *, use_llm: bool = True
) -> ExpectationSet:
    if not (use_llm and client.available):
        return heuristics.infer_expectations(profile)

    with span("agent.expectations", table=profile.table, columns=len(profile.columns)):
        result = client.structured(
            prompt=f"Table profile:\n{_profile_digest(profile)}\n\nInfer the expectations.",
            schema=ExpectationSet,
            system=EXPECTATION_SYSTEM,
            thinking="medium",
            step="expectations",
        )

    # Reject expectations naming columns that do not exist: the model is not
    # trusted to stay inside the schema.
    valid = {c.name for c in profile.columns}
    kept = []
    for e in result.expectations:
        if e.column not in valid:
            continue
        e.id = e.stable_id(profile.table)
        kept.append(e)
    result.expectations = kept[:10]
    return result


# ----------------------------------------------------------------- triage ---
def triage_finding(
    client: GeminiClient, finding: Finding, profile: TableProfile, *, use_llm: bool = True
) -> Triage:
    if not (use_llm and client.available):
        return heuristics.triage_finding(finding)

    col = next((c for c in profile.columns if c.name == finding.column), None)
    ctx = {
        "table": finding.table,
        "column": finding.column,
        "dtype": col.dtype if col else "unknown",
        "rule": finding.kind,
        "rule_rationale": finding.rationale,
        "violating_rows": finding.violating_rows,
        "total_rows": finding.total_rows,
        "violation_pct": finding.violation_pct,
        "distinct_pct": col.distinct_pct if col else None,
        "sample_values": (col.sample_values[:6] if col else []),
    }
    with span("agent.triage", table=finding.table, column=finding.column):
        return client.structured(
            prompt=f"Failed expectation:\n{json.dumps(ctx, default=str, indent=None)}\n\nTriage it.",
            schema=Triage,
            system=TRIAGE_SYSTEM,
            thinking="low",
            step="triage",
        )


# ----------------------------------------------------------------- report ---
def write_report(
    client: GeminiClient,
    *,
    source_uri: str,
    findings: list[Finding],
    tables_done: int,
    tables_total: int,
    tables_failed: int,
    use_llm: bool = True,
) -> str:
    if not (use_llm and client.available):
        return heuristics.write_report(source_uri, findings, tables_done, tables_total)

    top = sorted(findings, key=lambda f: (f.severity.rank, -f.violation_pct))[:40]
    payload = [
        {
            "table": f.table,
            "column": f.column,
            "severity": f.severity.value,
            "title": f.title,
            "rule": f.kind,
            "violating_rows": f.violating_rows,
            "total_rows": f.total_rows,
            "violation_pct": f.violation_pct,
            "remediation": f.remediation,
        }
        for f in top
    ]
    ctx = {
        "source": source_uri,
        "tables_audited": tables_done,
        "tables_total": tables_total,
        "tables_failed": tables_failed,
        "findings_total": len(findings),
        "findings": payload,
    }
    with span("agent.report", findings=len(findings)):
        from pydantic import BaseModel

        class _Report(BaseModel):
            markdown: str

        out = client.structured(
            prompt=f"Audit results:\n{json.dumps(ctx, default=str)}\n\nWrite the summary.",
            schema=_Report,
            system=REPORT_SYSTEM,
            thinking="medium",
            max_output_tokens=4096,
            step="report",
        )
    return out.markdown


# ----------------------------------------------------------------- helpers --
def _profile_digest(profile: TableProfile) -> str:
    """Compact, token-cheap rendering of a table profile (~1-2 KB)."""
    lines = [
        f"table: {profile.table}",
        f"row_count: {profile.row_count:,}"
        + (f" (profiled on a {profile.sample_rows:,}-row sample)" if profile.sampled else ""),
        "columns:",
    ]
    for c in profile.columns:
        bits = [f"  - {c.name} ({c.dtype})", f"nulls={c.null_pct}%"]
        if c.distinct_pct is not None:
            bits.append(f"distinct={c.distinct_pct}%")
        if c.min_value is not None:
            bits.append(f"min={_trunc(c.min_value)}")
        if c.max_value is not None:
            bits.append(f"max={_trunc(c.max_value)}")
        if c.mean is not None:
            bits.append(f"mean={c.mean}")
        line = " ".join(bits)
        if c.sample_values:
            line += "\n    examples: " + ", ".join(_trunc(v) for v in c.sample_values[:8])
        lines.append(line)
    return "\n".join(lines)


def _trunc(v: str, n: int = 48) -> str:
    v = str(v)
    return v if len(v) <= n else v[: n - 1] + "…"
