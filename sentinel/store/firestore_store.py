"""Firestore checkpoint store for the Cloud Run deployment.

`claim_task` runs inside a Firestore transaction, so several concurrent worker
instances pulling the same Pub/Sub message can never audit one table twice.
"""
from __future__ import annotations

from datetime import datetime, timezone

from ..models import Finding, Job, TableTask, TaskState
from .base import Store


class FirestoreStore(Store):
    def __init__(self, collection: str = "sentinel", project: str | None = None) -> None:
        from google.cloud import firestore

        self._fs = firestore
        self._db = firestore.Client(project=project) if project else firestore.Client()
        self._root = collection

    def init(self) -> None:
        # Firestore is schemaless; nothing to create.
        return None

    # -- collection helpers -------------------------------------------------
    def _jobs(self):
        return self._db.collection(f"{self._root}_jobs")

    def _tasks(self):
        return self._db.collection(f"{self._root}_tasks")

    def _findings(self):
        return self._db.collection(f"{self._root}_findings")

    @staticmethod
    def _task_key(job_id: str, table: str) -> str:
        return f"{job_id}__{table}"

    # -- jobs --------------------------------------------------------------
    def put_job(self, job: Job) -> None:
        job.updated_at = datetime.now(timezone.utc)
        self._jobs().document(job.id).set(job.model_dump(mode="json"))

    def get_job(self, job_id: str) -> Job | None:
        snap = self._jobs().document(job_id).get()
        return Job.model_validate(snap.to_dict()) if snap.exists else None

    def list_jobs(self, limit: int = 50) -> list[Job]:
        q = self._jobs().order_by("created_at", direction=self._fs.Query.DESCENDING).limit(limit)
        return [Job.model_validate(d.to_dict()) for d in q.stream()]

    # -- tasks -------------------------------------------------------------
    def put_tasks(self, tasks: list[TableTask]) -> None:
        batch = self._db.batch()
        n = 0
        for t in tasks:
            ref = self._tasks().document(self._task_key(t.job_id, t.table))
            # create() would raise on an existing doc; check-then-set keeps
            # resume idempotent without clobbering prior progress.
            if ref.get().exists:
                continue
            batch.set(ref, t.model_dump(mode="json"))
            n += 1
            if n % 400 == 0:
                batch.commit()
                batch = self._db.batch()
        if n % 400:
            batch.commit()

    def get_tasks(self, job_id: str) -> list[TableTask]:
        q = self._tasks().where(filter=self._fs.FieldFilter("job_id", "==", job_id))
        return sorted(
            (TableTask.model_validate(d.to_dict()) for d in q.stream()),
            key=lambda t: t.table,
        )

    def claim_task(self, job_id: str, table: str) -> TableTask | None:
        ref = self._tasks().document(self._task_key(job_id, table))
        transaction = self._db.transaction()

        @self._fs.transactional
        def _claim(tx) -> TableTask | None:
            snap = ref.get(transaction=tx)
            if not snap.exists:
                return None
            task = TableTask.model_validate(snap.to_dict())
            if task.state in (TaskState.DONE, TaskState.RUNNING, TaskState.SKIPPED):
                return None
            task.state = TaskState.RUNNING
            task.attempts += 1
            task.started_at = datetime.now(timezone.utc)
            tx.set(ref, task.model_dump(mode="json"))
            return task

        return _claim(transaction)

    def finish_task(self, task: TableTask) -> None:
        task.finished_at = datetime.now(timezone.utc)
        self._tasks().document(self._task_key(task.job_id, task.table)).set(
            task.model_dump(mode="json")
        )

    # -- findings ----------------------------------------------------------
    def put_findings(self, findings: list[Finding]) -> None:
        if not findings:
            return
        batch = self._db.batch()
        for i, f in enumerate(findings, 1):
            batch.set(self._findings().document(f.id), f.model_dump(mode="json"))
            if i % 400 == 0:
                batch.commit()
                batch = self._db.batch()
        if len(findings) % 400:
            batch.commit()

    def get_findings(self, job_id: str, limit: int = 500) -> list[Finding]:
        q = self._findings().where(filter=self._fs.FieldFilter("job_id", "==", job_id)).limit(limit)
        out = [Finding.model_validate(d.to_dict()) for d in q.stream()]
        out.sort(key=lambda f: (f.severity.rank, -f.violation_pct))
        return out
