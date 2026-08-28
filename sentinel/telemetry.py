"""OpenTelemetry-compatible tracing with a zero-dependency fallback.

The Fortified-Enterprise-Fleet criteria ask for auditable reasoning chains, so
every agent step emits a span carrying the model, token usage and outcome. If
the OTel SDK is absent we degrade to structured JSON logs rather than failing.
"""
from __future__ import annotations

import json
import logging
import sys
import time
from contextlib import contextmanager
from typing import Any, Iterator

from .config import settings

_LOG = logging.getLogger("sentinel")


def configure_logging() -> None:
    if _LOG.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s | %(message)s"))
    _LOG.addHandler(handler)
    _LOG.setLevel(settings.log_level.upper())
    _LOG.propagate = False


try:  # pragma: no cover - exercised only when the OTel SDK is installed
    from opentelemetry import trace as _otel_trace

    _TRACER = _otel_trace.get_tracer("warehouse-sentinel")
    _HAS_OTEL = True
except Exception:  # pragma: no cover
    _TRACER = None
    _HAS_OTEL = False


@contextmanager
def span(name: str, **attrs: Any) -> Iterator[dict[str, Any]]:
    """Emit a trace span. Attributes mutated inside the block are recorded."""
    configure_logging()
    bag: dict[str, Any] = dict(attrs)
    started = time.perf_counter()
    if _HAS_OTEL and _TRACER is not None:
        with _TRACER.start_as_current_span(name) as otel_span:
            try:
                yield bag
            except Exception as exc:
                otel_span.record_exception(exc)
                raise
            finally:
                for k, v in bag.items():
                    try:
                        otel_span.set_attribute(k, v)
                    except Exception:
                        otel_span.set_attribute(k, str(v))
        return

    status = "ok"
    try:
        yield bag
    except Exception as exc:
        status = f"error:{type(exc).__name__}"
        raise
    finally:
        elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
        _LOG.info(
            "span %s",
            json.dumps({"span": name, "status": status, "ms": elapsed_ms, **_jsonable(bag)}, default=str),
        )


def _jsonable(d: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in d.items():
        out[k] = v if isinstance(v, (str, int, float, bool, type(None))) else str(v)
    return out


def log() -> logging.Logger:
    configure_logging()
    return _LOG
