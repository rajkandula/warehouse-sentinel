"""HTTP surface: submit audits, stream progress, read findings, ask the analyst.

Deployed as a single Cloud Run service. Audits run as background tasks so the
POST returns immediately with a job id — the client watches progress over SSE
rather than holding a request open for the length of a multi-minute audit.
"""
from __future__ import annotations

import asyncio
import json
import os
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .config import settings
from .orchestrator import AuditEngine, summarise_by_severity
from .store import open_store
from .telemetry import configure_logging, log

WEB_DIR = Path(__file__).resolve().parent.parent / "web"

# job_id -> subscriber queues, for server-sent progress events
_subscribers: dict[str, list[asyncio.Queue]] = defaultdict(list)
_loop: asyncio.AbstractEventLoop | None = None


def _fanout(event: dict[str, Any]) -> None:
    """Called from worker threads; hop back onto the event loop safely."""
    if _loop is None:
        return
    for q in list(_subscribers.get(event.get("job_id", ""), [])):
        try:
            _loop.call_soon_threadsafe(q.put_nowait, event)
        except RuntimeError:
            pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _loop
    configure_logging()
    _loop = asyncio.get_running_loop()
    app.state.store = open_store()
    app.state.engine = AuditEngine(store=app.state.store, on_event=_fanout)
    app.state.analyst = None
    log().info("sentinel API up | backend=%s | llm=%s", settings.backend, settings.describe_llm())
    yield
    try:
        app.state.store.close()
    except Exception:
        pass


app = FastAPI(
    title="Warehouse Sentinel",
    description="Autonomous background agents that audit a data warehouse for quality defects.",
    version="1.0.0",
    lifespan=lifespan,
)


class CreateJob(BaseModel):
    source_uri: str = Field(
        description="./data, file://path, or bq://project.dataset",
        examples=["./data", "bq://my-project.analytics"],
    )
    use_llm: bool = True


class Ask(BaseModel):
    question: str
    session_id: str = "default"


# ------------------------------------------------------------------ routes --
@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "backend": settings.backend,
        "model": settings.model,
        "llm_configured": settings.has_llm,
        "llm": settings.describe_llm(),
    }


@app.post("/api/jobs", status_code=202)
async def create_job(body: CreateJob, bg: BackgroundTasks, request: Request) -> dict[str, Any]:
    engine: AuditEngine = request.app.state.engine
    try:
        job = engine.create_job(body.source_uri)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=f"cannot open source: {exc}") from exc

    bg.add_task(_run_job_bg, engine, job.id, body.use_llm)
    return {"job_id": job.id, "state": job.state.value, "source_uri": job.source_uri}


async def _run_job_bg(engine: AuditEngine, job_id: str, use_llm: bool) -> None:
    try:
        await engine.run_job(job_id, use_llm=use_llm)
    except Exception:  # noqa: BLE001
        log().exception("background job %s crashed", job_id)


@app.post("/api/jobs/{job_id}/resume", status_code=202)
async def resume_job(job_id: str, bg: BackgroundTasks, request: Request) -> dict[str, Any]:
    engine: AuditEngine = request.app.state.engine
    job = engine.store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="unknown job")
    bg.add_task(_resume_bg, engine, job_id)
    return {"job_id": job_id, "resuming_from": job.state.value}


async def _resume_bg(engine: AuditEngine, job_id: str) -> None:
    try:
        await engine.resume_job(job_id)
    except Exception:  # noqa: BLE001
        log().exception("resume of %s crashed", job_id)


@app.get("/api/jobs")
async def list_jobs(request: Request, limit: int = 25) -> dict[str, Any]:
    jobs = request.app.state.store.list_jobs(limit=limit)
    return {
        "jobs": [
            {
                "id": j.id,
                "source_uri": j.source_uri,
                "state": j.state.value,
                "progress": j.progress,
                "tables_done": j.tables_done,
                "tables_total": j.tables_total,
                "findings_count": j.findings_count,
                "tokens_used": j.tokens_used,
                "cost_usd": j.cost_usd,
                "created_at": j.created_at.isoformat(),
            }
            for j in jobs
        ]
    }


@app.get("/api/jobs/{job_id}")
async def get_job(job_id: str, request: Request) -> dict[str, Any]:
    store = request.app.state.store
    job = store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="unknown job")
    findings = store.get_findings(job_id, limit=500)
    tasks = store.get_tasks(job_id)
    return {
        "job": json.loads(job.model_dump_json()),
        "progress": job.progress,
        "severity_counts": summarise_by_severity(findings),
        "tasks": [
            {
                "table": t.table,
                "state": t.state.value,
                "priority": t.priority,
                "reason": t.reason,
                "findings": t.findings_count,
                "attempts": t.attempts,
                "error": t.error,
            }
            for t in sorted(tasks, key=lambda x: -x.priority)
        ],
        "findings": [json.loads(f.model_dump_json()) for f in findings],
    }


@app.get("/api/jobs/{job_id}/events")
async def stream_events(job_id: str, request: Request) -> StreamingResponse:
    """Server-sent events carrying live audit progress."""
    queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
    _subscribers[job_id].append(queue)

    async def gen():
        try:
            store = request.app.state.store
            job = store.get_job(job_id)
            if job:
                yield _sse({"event": "snapshot", "job_id": job_id,
                            "data": {"state": job.state.value, "progress": job.progress}})
            while True:
                if await request.is_disconnected():
                    break
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                yield _sse(event)
                if event.get("event") == "job.finished":
                    break
        finally:
            try:
                _subscribers[job_id].remove(queue)
            except ValueError:
                pass

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"},
    )


def _sse(payload: dict[str, Any]) -> str:
    return f"data: {json.dumps(payload, default=str)}\n\n"


@app.post("/api/ask")
async def ask(body: Ask, request: Request) -> dict[str, Any]:
    """Ask the ADK analyst agent about audit results."""
    if not settings.has_llm:
        raise HTTPException(status_code=503, detail="analyst requires Gemini credentials")
    if request.app.state.analyst is None:
        from .agents.analyst import AnalystSession

        request.app.state.analyst = AnalystSession(store=request.app.state.store)
    answer = await request.app.state.analyst.ask(body.question, session_id=body.session_id)
    return {"answer": answer}


# ------------------------------------------------------------- static web --
@app.get("/")
async def index() -> FileResponse:
    path = WEB_DIR / "index.html"
    if not path.exists():
        return JSONResponse({"error": "web UI not bundled"}, status_code=404)
    return FileResponse(path)


def main() -> None:
    import uvicorn

    uvicorn.run(
        "sentinel.api:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8080")),
        log_level=settings.log_level.lower(),
    )


if __name__ == "__main__":
    main()
