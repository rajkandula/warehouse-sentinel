"""Queue registry."""
from __future__ import annotations

from ..config import settings
from .base import TaskQueue

__all__ = ["TaskQueue", "open_queue"]


def open_queue(backend: str | None = None) -> TaskQueue:
    kind = (backend or settings.backend).lower()
    if kind == "cloud":
        from .pubsub import PubSubQueue

        return PubSubQueue()
    from .local import LocalQueue

    return LocalQueue()
