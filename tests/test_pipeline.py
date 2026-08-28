"""End-to-end audit over a tiny generated warehouse, with no Gemini calls.

Runs in heuristic mode so CI needs no credentials, while still exercising the
real profiler, the real SQL validation path and the real checkpoint store.
"""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

import duckdb
import pytest

from sentinel.config import Settings
from sentinel.models import JobState, TaskState
from sentinel.orchestrator import AuditEngine
from sentinel.store.sqlite_store import SQLiteStore


@pytest.fixture()
def workspace():
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        data = root / "data"
        data.mkdir()
        con = duckdb.connect(":memory:")
        # Ground truth: 100 rows, order_id 50 duplicated (so 2 rows violate
        # uniqueness), and exactly 4 negative totals. 99/100 distinct ids keeps
        # the column above the heuristic's 98% threshold for asserting a key.
        con.execute(
            """
            CREATE TABLE orders AS
            SELECT
                CASE WHEN i = 100 THEN 50 ELSE i END          AS order_id,
                CASE WHEN i % 37 = 0 THEN NULL
                     ELSE 'user' || i || '@example.com' END   AS email,
                CASE WHEN i IN (7, 19, 43, 88) THEN -1.0 * i
                     ELSE 10.0 + i END                        AS total_amount
            FROM range(1, 101) t(i)
            """
        )
        con.execute(f"COPY orders TO '{data / 'orders.parquet'}' (FORMAT PARQUET)")
        con.close()

        store = SQLiteStore(str(root / "s.db"))
        store.init()
        cfg = Settings()
        cfg.max_concurrency = 2
        yield data, store, cfg
        store.close()


def test_audit_completes_and_finds_planted_defects(workspace):
    data, store, cfg = workspace
    engine = AuditEngine(store=store, config=cfg)
    job = engine.create_job(str(data))

    result = asyncio.run(engine.run_job(job.id, use_llm=False))

    assert result.state is JobState.COMPLETE, result.error
    assert result.tables_done == 1
    assert result.tables_failed == 0

    findings = {(f.column, f.kind): f for f in store.get_findings(job.id)}
    assert ("order_id", "unique") in findings
    assert findings[("order_id", "unique")].violating_rows == 2  # both rows of the dup
    assert ("total_amount", "range") in findings
    assert findings[("total_amount", "range")].violating_rows == 4
    assert result.report_markdown


def test_rerunning_a_finished_job_is_idempotent(workspace):
    """The resume path must not re-audit completed tables or duplicate findings."""
    data, store, cfg = workspace
    engine = AuditEngine(store=store, config=cfg)
    job = engine.create_job(str(data))

    asyncio.run(engine.run_job(job.id, use_llm=False))
    first = store.get_findings(job.id)
    attempts_before = store.get_tasks(job.id)[0].attempts

    asyncio.run(engine.resume_job(job.id, use_llm=False))
    second = store.get_findings(job.id)

    assert len(first) == len(second)
    assert store.get_tasks(job.id)[0].attempts == attempts_before
    assert store.get_tasks(job.id)[0].state is TaskState.DONE


def test_interrupted_job_resumes_from_checkpoint(workspace):
    """Simulate a crash: mark the table pending again and confirm resume finishes it."""
    data, store, cfg = workspace
    engine = AuditEngine(store=store, config=cfg)
    job = engine.create_job(str(data))
    asyncio.run(engine.run_job(job.id, use_llm=False))

    task = store.get_tasks(job.id)[0]
    task.state = TaskState.PENDING
    store.finish_task(task)

    resumed = asyncio.run(engine.resume_job(job.id, use_llm=False))
    assert resumed.state is JobState.COMPLETE
    assert store.get_tasks(job.id)[0].state is TaskState.DONE
