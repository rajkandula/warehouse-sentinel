"""The audit engine.

Lifecycle of a job:

    plan  ->  fan out one task per table  ->  per table:
                profile (pushdown SQL)
                infer expectations (Gemini, structured output)
                validate each expectation (pushdown SQL)
                triage each violation (Gemini)
              ->  synthesise report (Gemini)

Every stage checkpoints to the Store. A job can be killed at any point and
resumed with `resume_job`; completed tables are never re-audited because
`Store.claim_task` refuses to hand back a DONE task.
"""
from __future__ import annotations

import asyncio
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Callable

from .agents import inference
from .budget import BudgetExceeded, TokenBudget
from .config import Settings, settings as default_settings
from .llm import GeminiClient
from .models import (
    Expectation,
    Finding,
    Job,
    JobState,
    Severity,
    TableProfile,
    TableTask,
    TaskState,
)
from .sources import DataSource, UnsupportedExpectation, open_source
from .store import Store, open_store
from .telemetry import log, span

EventSink = Callable[[dict[str, Any]], None]


class AuditEngine:
    def __init__(
        self,
        store: Store | None = None,
        config: Settings | None = None,
        on_event: EventSink | None = None,
    ) -> None:
        self.settings = config or default_settings
        self.store = store or open_store()
        self.on_event = on_event or (lambda _e: None)

    # ------------------------------------------------------------------ API
    def create_job(self, source_uri: str, *, job_id: str | None = None) -> Job:
        job = Job(id=job_id or f"job_{uuid.uuid4().hex[:10]}", source_uri=source_uri)
        self.store.put_job(job)
        self._emit(job.id, "job.created", {"source": source_uri})
        return job

    async def run_job(self, job_id: str, *, use_llm: bool = True) -> Job:
        """Run (or resume) a job to completion."""
        job = self.store.get_job(job_id)
        if job is None:
            raise KeyError(f"unknown job: {job_id}")

        budget = TokenBudget(self.settings.job_token_budget, self.settings.cost_per_mtok)
        budget.charge(job.tokens_used)  # resumed jobs keep their prior spend
        client = GeminiClient(budget, self.settings)
        source = open_source(job.source_uri)

        try:
            await self._plan(job, source, client, use_llm=use_llm)
            await self._scan(job, source, client, budget, use_llm=use_llm)
            await self._synthesise(job, client, budget, use_llm=use_llm)
        except BudgetExceeded as exc:
            job.state = JobState.BUDGET_EXCEEDED
            job.error = str(exc)
            log().warning("job %s halted: %s", job.id, exc)
        except Exception as exc:  # noqa: BLE001
            job.state = JobState.FAILED
            job.error = f"{type(exc).__name__}: {exc}"
            log().exception("job %s failed", job.id)
        finally:
            snap = budget.snapshot()
            job.tokens_used = int(snap["tokens_used"])
            job.cost_usd = float(snap["cost_usd"])
            job.finished_at = datetime.now(timezone.utc)
            self.store.put_job(job)
            self._emit(job.id, "job.finished", {"state": job.state.value, **snap})
            source.close()
        return job

    async def resume_job(self, job_id: str, *, use_llm: bool = True) -> Job:
        """Continue an interrupted job.

        Completion is judged from the durable task rows, not the job's status
        field. A worker can die after finishing a table but before the job row
        is updated, so the tasks are the authority — otherwise a job stuck at
        COMPLETE with unfinished tables could never be recovered.
        """
        job = self.store.get_job(job_id)
        if job is None:
            raise KeyError(f"unknown job: {job_id}")

        outstanding = [
            t for t in self.store.get_tasks(job_id)
            if t.state not in (TaskState.DONE, TaskState.SKIPPED)
        ]
        if not outstanding and job.state is JobState.COMPLETE:
            return job
        return await self.run_job(job_id, use_llm=use_llm)

    # -------------------------------------------------------------- stages
    async def _plan(self, job: Job, source: DataSource, client: GeminiClient, *, use_llm: bool) -> None:
        existing = self.store.get_tasks(job.id)
        if existing:
            # Resuming: the plan is already durable, do not pay for it twice.
            job.tables_total = len(existing)
            job.state = JobState.SCANNING
            self.store.put_job(job)
            pending = sum(1 for t in existing if t.state is not TaskState.DONE)
            self._emit(job.id, "job.resumed", {"pending": pending, "total": len(existing)})
            return

        job.state = JobState.PLANNING
        self.store.put_job(job)

        tables = await asyncio.to_thread(source.list_tables)
        tables = tables[: self.settings.max_tables]
        catalog = [{"table": t, "row_count": None} for t in tables]

        plan = await asyncio.to_thread(inference.plan_audit, client, catalog, use_llm=use_llm)
        prio = {e["table"]: (int(e.get("priority", 50)), str(e.get("reason", ""))) for e in plan.tables}

        tasks = [
            TableTask(
                job_id=job.id,
                table=t,
                priority=prio.get(t, (50, ""))[0],
                reason=prio.get(t, (50, ""))[1],
            )
            for t in tables
        ]
        tasks.sort(key=lambda t: -t.priority)
        self.store.put_tasks(tasks)

        job.tables_total = len(tasks)
        job.strategy = plan.strategy
        job.state = JobState.SCANNING
        self.store.put_job(job)
        self._emit(job.id, "job.planned", {"tables": len(tasks), "strategy": plan.strategy})

    async def _scan(
        self, job: Job, source: DataSource, client: GeminiClient, budget: TokenBudget, *, use_llm: bool
    ) -> None:
        tasks = [t for t in self.store.get_tasks(job.id) if t.state is not TaskState.DONE]
        tasks.sort(key=lambda t: -t.priority)
        sem = asyncio.Semaphore(self.settings.max_concurrency)
        halted = asyncio.Event()

        async def worker(task: TableTask) -> None:
            if halted.is_set():
                return
            async with sem:
                if halted.is_set():
                    return
                try:
                    await asyncio.wait_for(
                        self._audit_table(job, task.table, source, client, use_llm=use_llm),
                        timeout=self.settings.task_timeout_s,
                    )
                except BudgetExceeded:
                    halted.set()
                except asyncio.TimeoutError:
                    self._fail_task(job, task.table, "timeout")
                except Exception as exc:  # noqa: BLE001
                    self._fail_task(job, task.table, f"{type(exc).__name__}: {exc}")

        await asyncio.gather(*(worker(t) for t in tasks))

        refreshed = self.store.get_tasks(job.id)
        job.tables_done = sum(1 for t in refreshed if t.state is TaskState.DONE)
        job.tables_failed = sum(1 for t in refreshed if t.state is TaskState.FAILED)
        job.findings_count = len(self.store.get_findings(job.id, limit=10_000))
        self.store.put_job(job)

        if halted.is_set():
            raise BudgetExceeded(budget.used, budget.limit)

    async def _audit_table(
        self, job: Job, table: str, source: DataSource, client: GeminiClient, *, use_llm: bool
    ) -> None:
        # Atomic claim: a redelivered message for a finished table is a no-op.
        task = await asyncio.to_thread(self.store.claim_task, job.id, table)
        if task is None:
            return
        if task.attempts > self.settings.max_attempts:
            task.state = TaskState.SKIPPED
            task.error = "max attempts exceeded"
            await asyncio.to_thread(self.store.finish_task, task)
            return

        self._emit(job.id, "table.started", {"table": table, "attempt": task.attempts})

        with span("audit.table", table=table, job=job.id) as sp:
            profile: TableProfile = await asyncio.to_thread(source.profile_table, table)
            task.profile_fingerprint = profile.fingerprint()
            sp["rows"] = profile.row_count
            sp["columns"] = len(profile.columns)

            expectations = await asyncio.to_thread(
                inference.infer_expectations, client, profile, use_llm=use_llm
            )
            sp["expectations"] = len(expectations.expectations)

            findings = await self._validate(job, table, profile, expectations.expectations, source)
            for f in findings:
                f.job_id = job.id

            # Triage only real violations, and only the worst ones, so a badly
            # broken table cannot blow the budget on its own.
            material = [f for f in findings if f.is_material]
            material.sort(key=lambda f: -f.violation_pct)
            for f in material[:8]:
                try:
                    t = await asyncio.to_thread(
                        inference.triage_finding, client, f, profile, use_llm=use_llm
                    )
                    f.severity = t.severity
                    f.title = t.title
                    f.remediation = t.remediation
                    f.detail = t.business_impact
                except BudgetExceeded:
                    raise
                except Exception as exc:  # noqa: BLE001
                    log().warning("triage failed for %s.%s: %s", table, f.column, exc)

            await asyncio.to_thread(self.store.put_findings, material)
            sp["findings"] = len(material)

            task.state = TaskState.DONE
            task.findings_count = len(material)
            task.error = None
            await asyncio.to_thread(self.store.finish_task, task)

        self._bump_progress(job)
        self._emit(
            job.id,
            "table.done",
            {"table": table, "findings": len(material), "rows": profile.row_count},
        )

    async def _validate(
        self,
        job: Job,
        table: str,
        profile: TableProfile,
        expectations: list[Expectation],
        source: DataSource,
    ) -> list[Finding]:
        out: list[Finding] = []
        for exp in expectations:
            try:
                bad, total = await asyncio.to_thread(source.count_violations, table, exp)
            except UnsupportedExpectation:
                continue
            except Exception as exc:  # noqa: BLE001
                log().debug("expectation %s on %s.%s failed: %s", exp.kind, table, exp.column, exc)
                continue
            if bad <= 0:
                continue
            out.append(
                Finding(
                    id=f"{job.id}:{exp.stable_id(table)}",
                    job_id=job.id,
                    table=table,
                    column=exp.column,
                    kind=exp.kind,
                    violating_rows=bad,
                    total_rows=total,
                    violation_pct=round(bad / total * 100, 4) if total else 0.0,
                    rationale=exp.rationale,
                    confidence=exp.confidence,
                    severity=Severity.MEDIUM,
                    title=f"{table}.{exp.column} violates {exp.kind}",
                )
            )
        return out

    async def _synthesise(
        self, job: Job, client: GeminiClient, budget: TokenBudget, *, use_llm: bool
    ) -> None:
        job.state = JobState.SYNTHESIZING
        self.store.put_job(job)

        findings = self.store.get_findings(job.id, limit=10_000)
        try:
            job.report_markdown = await asyncio.to_thread(
                inference.write_report,
                client,
                source_uri=job.source_uri,
                findings=findings,
                tables_done=job.tables_done,
                tables_total=job.tables_total,
                tables_failed=job.tables_failed,
                use_llm=use_llm,
            )
        except BudgetExceeded:
            from .agents import heuristics

            job.report_markdown = heuristics.write_report(
                job.source_uri, findings, job.tables_done, job.tables_total
            )

        job.findings_count = len(findings)
        job.state = JobState.COMPLETE
        self.store.put_job(job)
        self._emit(job.id, "job.report", {"findings": len(findings)})

    # -------------------------------------------------------------- helpers
    def _fail_task(self, job: Job, table: str, error: str) -> None:
        tasks = {t.table: t for t in self.store.get_tasks(job.id)}
        task = tasks.get(table)
        if not task:
            return
        task.state = TaskState.FAILED
        task.error = error
        self.store.finish_task(task)
        self._emit(job.id, "table.failed", {"table": table, "error": error})

    def _bump_progress(self, job: Job) -> None:
        tasks = self.store.get_tasks(job.id)
        job.tables_done = sum(1 for t in tasks if t.state is TaskState.DONE)
        job.tables_failed = sum(1 for t in tasks if t.state is TaskState.FAILED)
        self.store.put_job(job)

    def _emit(self, job_id: str, event: str, data: dict[str, Any]) -> None:
        try:
            self.on_event({"job_id": job_id, "event": event, "data": data,
                           "ts": datetime.now(timezone.utc).isoformat()})
        except Exception:  # pragma: no cover - a broken sink must not kill a job
            log().debug("event sink raised", exc_info=True)


def summarise_by_severity(findings: list[Finding]) -> dict[str, int]:
    out: dict[str, int] = defaultdict(int)
    for f in findings:
        out[f.severity.value] += 1
    return dict(out)
