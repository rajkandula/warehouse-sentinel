"""Task queue contract: how table-audit work fans out to workers."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterator


class TaskQueue(ABC):
    @abstractmethod
    def publish(self, job_id: str, table: str, priority: int = 50) -> None: ...

    @abstractmethod
    def consume(self, timeout: float = 30.0) -> Iterator[tuple[str, str]]:
        """Yield (job_id, table) pairs. Ack semantics are per-implementation."""

    def close(self) -> None:  # pragma: no cover
        return None
