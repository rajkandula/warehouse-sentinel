"""Checkpoint store contract.

The store is the single source of truth for job progress. A worker crash, a
Cloud Run instance eviction, or a Pub/Sub redelivery must all be recoverable by
reading state back from here.
"""
from __future__ import annotations

from abc import ABC, abstractmethod

from ..models import Finding, Job, TableTask


class Store(ABC):
    @abstractmethod
    def init(self) -> None: ...

    # -- jobs --------------------------------------------------------------
    @abstractmethod
    def put_job(self, job: Job) -> None: ...

    @abstractmethod
    def get_job(self, job_id: str) -> Job | None: ...

    @abstractmethod
    def list_jobs(self, limit: int = 50) -> list[Job]: ...

    # -- tasks -------------------------------------------------------------
    @abstractmethod
    def put_tasks(self, tasks: list[TableTask]) -> None:
        """Insert tasks idempotently. Existing tasks must NOT be reset."""

    @abstractmethod
    def get_tasks(self, job_id: str) -> list[TableTask]: ...

    @abstractmethod
    def claim_task(self, job_id: str, table: str) -> TableTask | None:
        """Atomically transition a task to RUNNING and return it.

        Returns None if the task is already DONE or currently claimed by
        another worker. This is the guard against duplicate work on queue
        redelivery — the idempotency contract the whole system rests on.
        """

    @abstractmethod
    def finish_task(self, task: TableTask) -> None: ...

    # -- findings ----------------------------------------------------------
    @abstractmethod
    def put_findings(self, findings: list[Finding]) -> None:
        """Upsert by finding id so a retried table does not duplicate rows."""

    @abstractmethod
    def get_findings(self, job_id: str, limit: int = 500) -> list[Finding]: ...

    def close(self) -> None:  # pragma: no cover
        return None
