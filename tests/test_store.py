"""Checkpointing and the idempotency contract that makes resume safe."""
from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from sentinel.models import Finding, Job, Severity, TableTask, TaskState
from sentinel.store.sqlite_store import SQLiteStore


@pytest.fixture()
def store():
    with tempfile.TemporaryDirectory() as d:
        s = SQLiteStore(str(Path(d) / "t.db"))
        s.init()
        yield s
        s.close()


def test_job_roundtrip(store):
    job = Job(id="j1", source_uri="./data")
    store.put_job(job)
    assert store.get_job("j1").source_uri == "./data"
    assert store.get_job("nope") is None


def test_claim_task_is_exclusive(store):
    store.put_tasks([TableTask(job_id="j1", table="orders")])
    first = store.claim_task("j1", "orders")
    assert first is not None and first.state is TaskState.RUNNING
    # A second worker (or a redelivered message) must get nothing.
    assert store.claim_task("j1", "orders") is None


def test_completed_task_is_never_reclaimed(store):
    store.put_tasks([TableTask(job_id="j1", table="orders")])
    t = store.claim_task("j1", "orders")
    t.state = TaskState.DONE
    store.finish_task(t)
    assert store.claim_task("j1", "orders") is None


def test_failed_task_can_be_retried(store):
    store.put_tasks([TableTask(job_id="j1", table="orders")])
    t = store.claim_task("j1", "orders")
    t.state = TaskState.FAILED
    store.finish_task(t)
    again = store.claim_task("j1", "orders")
    assert again is not None
    assert again.attempts == 2


def test_put_tasks_never_clobbers_progress(store):
    """Re-planning a resumed job must not reset finished work."""
    store.put_tasks([TableTask(job_id="j1", table="orders")])
    t = store.claim_task("j1", "orders")
    t.state = TaskState.DONE
    store.finish_task(t)

    store.put_tasks([TableTask(job_id="j1", table="orders")])  # replay
    assert store.get_tasks("j1")[0].state is TaskState.DONE


def test_findings_upsert_by_id(store):
    f = Finding(id="f1", job_id="j1", table="orders", column="total",
                kind="range", severity=Severity.HIGH, violating_rows=5, total_rows=100)
    store.put_findings([f, f])          # a retried table re-emits the same id
    assert len(store.get_findings("j1")) == 1


def test_findings_sorted_by_severity(store):
    rows = [
        Finding(id="a", job_id="j", table="t", column="c", kind="k", severity=Severity.LOW),
        Finding(id="b", job_id="j", table="t", column="c", kind="k", severity=Severity.CRITICAL),
        Finding(id="c", job_id="j", table="t", column="c", kind="k", severity=Severity.MEDIUM),
    ]
    store.put_findings(rows)
    assert [f.severity for f in store.get_findings("j")][0] is Severity.CRITICAL
