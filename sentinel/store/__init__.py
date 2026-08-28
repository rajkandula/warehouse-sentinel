"""Store registry."""
from __future__ import annotations

from ..config import settings
from .base import Store

__all__ = ["Store", "open_store"]


def open_store(backend: str | None = None) -> Store:
    kind = (backend or settings.backend).lower()
    if kind == "cloud":
        from .firestore_store import FirestoreStore

        store = FirestoreStore(settings.firestore_collection, settings.project)
    else:
        from .sqlite_store import SQLiteStore

        store = SQLiteStore(settings.sqlite_path)
    store.init()
    return store
