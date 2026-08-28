"""In-process queue for local runs and single-instance Cloud Run.

Priority-ordered so that if a job is cut short, the highest-value tables have
already been audited.
"""
from __future__ import annotations

import heapq
import itertools
import threading
from typing import Iterator

from .base import TaskQueue


class LocalQueue(TaskQueue):
    def __init__(self) -> None:
        self._heap: list[tuple[int, int, str, str]] = []
        self._counter = itertools.count()
        self._cv = threading.Condition()

    def publish(self, job_id: str, table: str, priority: int = 50) -> None:
        with self._cv:
            # negated: heapq is a min-heap, we want highest priority first
            heapq.heappush(self._heap, (-priority, next(self._counter), job_id, table))
            self._cv.notify()

    def consume(self, timeout: float = 30.0) -> Iterator[tuple[str, str]]:
        while True:
            with self._cv:
                if not self._heap and not self._cv.wait_for(lambda: bool(self._heap), timeout=timeout):
                    return
                _, _, job_id, table = heapq.heappop(self._heap)
            yield job_id, table

    def __len__(self) -> int:
        with self._cv:
            return len(self._heap)
