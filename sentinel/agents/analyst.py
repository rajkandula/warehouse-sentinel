"""The Analyst: a conversational ADK agent over completed audit results.

Why ADK here and the raw GenAI SDK on the bulk path:

  * The bulk path (profile -> expectations -> triage) is high-volume,
    single-shot and strictly schema'd. It needs a hard token ceiling and
    predictable per-table cost, so it calls the GenAI SDK directly.
  * The Analyst is multi-turn, needs tool routing and session memory, and its
    volume is bounded by how much a human types. That is exactly what ADK's
    Runner and SessionService give for free.

Using both deliberately is cheaper and simpler than forcing one abstraction to
cover both traffic shapes.
"""
from __future__ import annotations

from typing import Any

from ..config import settings
from ..store import Store, open_store
from ..telemetry import log

_STORE: Store | None = None

ANALYST_INSTRUCTION = """\
You are the Warehouse Sentinel analyst. You answer questions about completed
data-quality audits by calling the tools available to you. You never invent
table names, columns, or numbers: if a tool did not return it, say you do not
have it.

Guidance:
- Always ground an answer in specific tables, columns and counts from the tools.
- When asked "what should I fix first", rank by severity, then by how many rows
  are affected, and explain the reasoning in one line per item.
- If the user names a table you have no findings for, say so plainly rather
  than speculating; absence of findings is a real and useful answer.
- Be concise. An engineer is reading this between other tasks.
"""


def _store() -> Store:
    global _STORE
    if _STORE is None:
        _STORE = open_store()
    return _STORE


# ------------------------------------------------------------------- tools --
def list_recent_jobs() -> dict[str, Any]:
    """List recent audit jobs with their status and finding counts.

    Returns:
        A dict with a "jobs" list; each entry has id, source, state,
        tables_done, tables_total and findings_count.
    """
    jobs = _store().list_jobs(limit=20)
    return {
        "jobs": [
            {
                "id": j.id,
                "source": j.source_uri,
                "state": j.state.value,
                "tables_done": j.tables_done,
                "tables_total": j.tables_total,
                "findings_count": j.findings_count,
            }
            for j in jobs
        ]
    }


def list_findings(job_id: str, severity: str = "") -> dict[str, Any]:
    """List data-quality findings for one audit job, worst first.

    Args:
        job_id: The audit job id, for example "job_1a2b3c4d5e".
        severity: Optional filter, one of "critical", "high", "medium", "low".
                  Pass an empty string for all severities.

    Returns:
        A dict with "count" and a "findings" list holding table, column, rule
        kind, severity, violating_rows, total_rows, violation_pct and
        remediation.
    """
    findings = _store().get_findings(job_id, limit=200)
    if severity:
        findings = [f for f in findings if f.severity.value == severity.lower().strip()]
    return {
        "count": len(findings),
        "findings": [
            {
                "table": f.table,
                "column": f.column,
                "kind": f.kind,
                "severity": f.severity.value,
                "violating_rows": f.violating_rows,
                "total_rows": f.total_rows,
                "violation_pct": f.violation_pct,
                "title": f.title,
                "remediation": f.remediation,
                "rationale": f.rationale,
            }
            for f in findings[:60]
        ],
    }


def describe_table_findings(job_id: str, table: str) -> dict[str, Any]:
    """Get every finding recorded against one specific table in an audit job.

    Args:
        job_id: The audit job id.
        table: The table name, for example "orders".

    Returns:
        A dict with "table", "count" and the matching "findings".
    """
    findings = [f for f in _store().get_findings(job_id, limit=500) if f.table == table]
    return {
        "table": table,
        "count": len(findings),
        "findings": [
            {
                "column": f.column,
                "kind": f.kind,
                "severity": f.severity.value,
                "violating_rows": f.violating_rows,
                "violation_pct": f.violation_pct,
                "remediation": f.remediation,
            }
            for f in findings
        ],
    }


def get_audit_report(job_id: str) -> dict[str, Any]:
    """Retrieve the written executive summary produced at the end of an audit.

    Args:
        job_id: The audit job id.

    Returns:
        A dict with "report_markdown", or an "error" key if the job is unknown.
    """
    job = _store().get_job(job_id)
    if job is None:
        return {"error": f"no such job: {job_id}"}
    return {
        "job_id": job.id,
        "state": job.state.value,
        "report_markdown": job.report_markdown or "(no report generated yet)",
    }


# ------------------------------------------------------------------- agent --
def build_analyst():
    """Construct the ADK analyst agent."""
    from google.adk.agents import LlmAgent

    return LlmAgent(
        name="warehouse_analyst",
        model=settings.model,
        description="Answers questions about completed data-warehouse audits.",
        instruction=ANALYST_INSTRUCTION,
        tools=[list_recent_jobs, list_findings, describe_table_findings, get_audit_report],
    )


class AnalystSession:
    """Thin wrapper over the ADK Runner with a persistent session per user."""

    APP_NAME = "warehouse-sentinel"

    def __init__(self, store: Store | None = None) -> None:
        global _STORE
        if store is not None:
            _STORE = store
        from google.adk.runners import Runner
        from google.adk.sessions import InMemorySessionService

        self._sessions = InMemorySessionService()
        self._runner = Runner(
            app_name=self.APP_NAME,
            agent=build_analyst(),
            session_service=self._sessions,
            auto_create_session=True,
        )

    async def ask(self, question: str, *, user_id: str = "local", session_id: str = "default") -> str:
        """Send one turn to the analyst and return its final text answer."""
        from google.genai import types

        message = types.Content(role="user", parts=[types.Part(text=question)])
        chunks: list[str] = []
        async for event in self._runner.run_async(
            user_id=user_id, session_id=session_id, new_message=message
        ):
            if getattr(event, "content", None) and event.content.parts:
                for part in event.content.parts:
                    text = getattr(part, "text", None)
                    if text and getattr(event, "author", None) != "user":
                        chunks.append(text)
        answer = "\n".join(c.strip() for c in chunks if c and c.strip())
        if not answer:
            log().warning("analyst produced no text for question=%r", question[:80])
        return answer or "(no answer produced)"

    async def close(self) -> None:
        try:
            await self._runner.close()
        except Exception:  # pragma: no cover
            pass
