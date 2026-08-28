"""Runtime configuration. Everything is env-driven so the same image runs
locally, on Cloud Run, or in a worker pool without code changes."""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _b(key: str, default: bool = False) -> bool:
    return os.getenv(key, str(default)).lower() in {"1", "true", "yes", "on"}


def _i(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


def _f(key: str, default: float) -> float:
    try:
        return float(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


@dataclass
class Settings:
    # --- Gemini -----------------------------------------------------------
    # The hackathon requires Gemini 3.5 or newer.
    model: str = field(default_factory=lambda: os.getenv("SENTINEL_MODEL", "gemini-3.5-flash"))
    model_heavy: str = field(default_factory=lambda: os.getenv("SENTINEL_MODEL_HEAVY", "gemini-3.5-pro"))
    gemini_api_key: str | None = field(default_factory=lambda: os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY"))
    use_vertex: bool = field(default_factory=lambda: _b("GOOGLE_GENAI_USE_VERTEXAI"))
    project: str | None = field(default_factory=lambda: os.getenv("GOOGLE_CLOUD_PROJECT"))
    location: str = field(default_factory=lambda: os.getenv("GOOGLE_CLOUD_LOCATION", "global"))

    # --- Backends ---------------------------------------------------------
    # "local"  -> SQLite store + in-process asyncio queue
    # "cloud"  -> Firestore store + Pub/Sub queue
    backend: str = field(default_factory=lambda: os.getenv("SENTINEL_BACKEND", "local"))
    sqlite_path: str = field(default_factory=lambda: os.getenv("SENTINEL_DB", "./sentinel.db"))
    firestore_collection: str = field(default_factory=lambda: os.getenv("SENTINEL_FS_COLLECTION", "sentinel"))
    pubsub_topic: str = field(default_factory=lambda: os.getenv("SENTINEL_PUBSUB_TOPIC", "sentinel-tasks"))
    pubsub_subscription: str = field(default_factory=lambda: os.getenv("SENTINEL_PUBSUB_SUB", "sentinel-tasks-sub"))

    # --- Scale / cost guardrails -----------------------------------------
    max_concurrency: int = field(default_factory=lambda: _i("SENTINEL_CONCURRENCY", 6))
    max_tables: int = field(default_factory=lambda: _i("SENTINEL_MAX_TABLES", 200))
    sample_rows: int = field(default_factory=lambda: _i("SENTINEL_SAMPLE_ROWS", 50_000))
    max_sample_values: int = field(default_factory=lambda: _i("SENTINEL_SAMPLE_VALUES", 12))
    job_token_budget: int = field(default_factory=lambda: _i("SENTINEL_TOKEN_BUDGET", 400_000))
    max_attempts: int = field(default_factory=lambda: _i("SENTINEL_MAX_ATTEMPTS", 3))
    task_timeout_s: float = field(default_factory=lambda: _f("SENTINEL_TASK_TIMEOUT", 180.0))

    # Approximate blended $/1M tokens, used for the live cost meter.
    cost_per_mtok: float = field(default_factory=lambda: _f("SENTINEL_COST_PER_MTOK", 0.90))

    # --- Observability ----------------------------------------------------
    otel_enabled: bool = field(default_factory=lambda: _b("SENTINEL_OTEL", True))
    log_level: str = field(default_factory=lambda: os.getenv("SENTINEL_LOG_LEVEL", "INFO"))

    @property
    def has_llm(self) -> bool:
        return bool(self.gemini_api_key) or (self.use_vertex and bool(self.project))

    def describe_llm(self) -> str:
        if self.use_vertex and self.project:
            return f"Vertex AI ({self.project}/{self.location}) model={self.model}"
        if self.gemini_api_key:
            return f"Gemini API model={self.model}"
        return "NO CREDENTIALS (heuristic fallback only)"


settings = Settings()
