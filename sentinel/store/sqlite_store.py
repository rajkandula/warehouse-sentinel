"""SQLite checkpoint store for local and single-instance deployments.

Uses WAL mode plus an IMMEDIATE transaction for `claim_task`, giving the same
atomic-claim semantics as the Firestore implementation.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime

from ..models import Finding, Job, JobState, TableTask, TaskState
from .base import Store

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
    job_id TEXT NOT NULL,
    table_name TEXT NOT NULL,
    payload TEXT NOT NULL,
    state TEXT NOT NULL,
    PRIMARY KEY (job_id, table_name)
);
CREATE TABLE IF NOT EXISTS findings (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_findings_job ON findings(job_id);
CREATE INDEX IF NOT EXISTS idx_tasks_job ON tasks(job_id);
"""


class SQLiteStore(Store):
    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._con = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30.0)
        self._con.row_factory = sqlite3.Row
        self._con.execute("PRAGMA journal_mode=WAL")
        self._con.execute("PRAGMA busy_timeout=30000")

    def init(self) -> None:
        with self._lock:
            self._con.executescript(_SCHEMA)

    def close(self) -> None:
        self._con.close()

    # -- jobs --------------------------------------------------------------
    def put_job(self, job: Job) -> None:
        job.updated_at = datetime.now(job.created_at.tzinfo)
        with self._lock:
            self._con.execute(
                "INSERT INTO jobs(id, payload, created_at) VALUES(?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                (job.id, job.model_dump_json(), job.created_at.isoformat()),
            )

    def get_job(self, job_id: str) -> Job | None:
        row = self._con.execute("SELECT payload FROM jobs WHERE id=?", (job_id,)).fetchone()
        return Job.model_validate_json(row["payload"]) if row else None

    def list_jobs(self, limit: int = 50) -> list[Job]:
        rows = self._con.execute(
            "SELECT payload FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [Job.model_validate_json(r["payload"]) for r in rows]

    # -- tasks -------------------------------------------------------------
    def put_tasks(self, tasks: list[TableTask]) -> None:
        with self._lock:
            self._con.execute("BEGIN IMMEDIATE")
            try:
                for t in tasks:
                    # DO NOTHING on conflict: never clobber progress on resume.
                    self._con.execute(
                        "INSERT INTO tasks(job_id, table_name, payload, state) VALUES(?,?,?,?) "
                        "ON CONFLICT(job_id, table_name) DO NOTHING",
                        (t.job_id, t.table, t.model_dump_json(), t.state.value),
                    )
                self._con.execute("COMMIT")
            except Exception:
                self._con.execute("ROLLBACK")
                raise

    def get_tasks(self, job_id: str) -> list[TableTask]:
        rows = self._con.execute(
            "SELECT payload FROM tasks WHERE job_id=? ORDER BY table_name", (job_id,)
        ).fetchall()
        return [TableTask.model_validate_json(r["payload"]) for r in rows]

    def claim_task(self, job_id: str, table: str) -> TableTask | None:
        with self._lock:
            self._con.execute("BEGIN IMMEDIATE")
            try:
                row = self._con.execute(
                    "SELECT payload FROM tasks WHERE job_id=? AND table_name=?", (job_id, table)
                ).fetchone()
                if row is None:
                    self._con.execute("COMMIT")
                    return None
                task = TableTask.model_validate_json(row["payload"])
                if task.state in (TaskState.DONE, TaskState.RUNNING, TaskState.SKIPPED):
                    self._con.execute("COMMIT")
                    return None
                task.state = TaskState.RUNNING
                task.attempts += 1
                task.started_at = datetime.now()
                self._con.execute(
                    "UPDATE tasks SET payload=?, state=? WHERE job_id=? AND table_name=?",
                    (task.model_dump_json(), task.state.value, job_id, table),
                )
                self._con.execute("COMMIT")
                return task
            except Exception:
                self._con.execute("ROLLBACK")
                raise

    def finish_task(self, task: TableTask) -> None:
        task.finished_at = datetime.now()
        with self._lock:
            self._con.execute(
                "UPDATE tasks SET payload=?, state=? WHERE job_id=? AND table_name=?",
                (task.model_dump_json(), task.state.value, task.job_id, task.table),
            )

    # -- findings ----------------------------------------------------------
    def put_findings(self, findings: list[Finding]) -> None:
        if not findings:
            return
        with self._lock:
            self._con.executemany(
                "INSERT INTO findings(id, job_id, payload) VALUES(?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                [(f.id, f.job_id, f.model_dump_json()) for f in findings],
            )

    def get_findings(self, job_id: str, limit: int = 500) -> list[Finding]:
        rows = self._con.execute(
            "SELECT payload FROM findings WHERE job_id=? LIMIT ?", (job_id, limit)
        ).fetchall()
        out = [Finding.model_validate_json(r["payload"]) for r in rows]
        out.sort(key=lambda f: (f.severity.rank, -f.violation_pct))
        return out
