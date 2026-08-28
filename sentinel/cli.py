"""Command-line interface.

    sentinel doctor                       # verify credentials and model access
    sentinel audit ./data                 # run an audit to completion
    sentinel resume job_abc123            # continue an interrupted audit
    sentinel report job_abc123            # print the written summary
    sentinel ask "what should I fix?"     # query the ADK analyst
    sentinel serve                        # start the API + dashboard
    sentinel worker                       # run a queue-consuming worker
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys

from .config import settings
from .orchestrator import AuditEngine, summarise_by_severity
from .store import open_store
from .telemetry import configure_logging

_SEV_COLOR = {"critical": "\033[91m", "high": "\033[93m", "medium": "\033[96m", "low": "\033[90m"}
_RESET = "\033[0m"


def _c(text: str, sev: str) -> str:
    if not sys.stdout.isatty():
        return text
    return f"{_SEV_COLOR.get(sev, '')}{text}{_RESET}"


# ----------------------------------------------------------------- commands --
def cmd_doctor(_args) -> int:
    print("Warehouse Sentinel — environment check\n")
    print(f"  backend        : {settings.backend}")
    print(f"  store          : {settings.sqlite_path if settings.backend == 'local' else settings.firestore_collection}")
    print(f"  model          : {settings.model}")
    print(f"  credentials    : {settings.describe_llm()}")
    print(f"  token budget   : {settings.job_token_budget:,}")
    print(f"  concurrency    : {settings.max_concurrency}")

    if not settings.has_llm:
        print("\n  ✗ No Gemini credentials found.")
        print("    Set GEMINI_API_KEY=<key from https://aistudio.google.com/apikey>")
        print("    or GOOGLE_GENAI_USE_VERTEXAI=true with GOOGLE_CLOUD_PROJECT=<project>.")
        print("    Audits still run in heuristic mode, but without the agent reasoning.")
        return 1

    print("\n  probing model ...")
    try:
        from .budget import TokenBudget
        from .llm import GeminiClient
        from pydantic import BaseModel

        class Ping(BaseModel):
            ok: bool
            model_note: str

        client = GeminiClient(TokenBudget(10_000, settings.cost_per_mtok))
        out = client.structured(
            prompt="Reply with ok=true and a two-word note naming yourself.",
            schema=Ping,
            thinking="minimal",
            max_output_tokens=512,
            step="doctor",
        )
        print(f"  ✓ {settings.model} reachable — {out.model_note}")
        print(f"    tokens used: {client.budget.used}")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"  ✗ model call failed: {type(exc).__name__}: {exc}")
        return 1


def cmd_audit(args) -> int:
    engine = AuditEngine(store=open_store(), on_event=_print_event if args.verbose else None)
    job = engine.create_job(args.source)
    print(f"job {job.id}  source={args.source}  llm={'on' if not args.no_llm else 'off'}")
    result = asyncio.run(engine.run_job(job.id, use_llm=not args.no_llm))
    _print_summary(engine, result)
    return 0 if result.state.value == "complete" else 2


def cmd_resume(args) -> int:
    engine = AuditEngine(store=open_store(), on_event=_print_event if args.verbose else None)
    result = asyncio.run(engine.resume_job(args.job_id))
    _print_summary(engine, result)
    return 0 if result.state.value == "complete" else 2


def cmd_report(args) -> int:
    store = open_store()
    job = store.get_job(args.job_id)
    if job is None:
        print(f"unknown job: {args.job_id}", file=sys.stderr)
        return 1
    print(job.report_markdown or "(no report generated)")
    return 0


def cmd_jobs(_args) -> int:
    store = open_store()
    jobs = store.list_jobs(limit=25)
    if not jobs:
        print("no jobs yet — run: sentinel audit ./data")
        return 0
    print(f"{'JOB':16s} {'STATE':16s} {'TABLES':>10s} {'FINDINGS':>9s} {'COST':>9s}  SOURCE")
    for j in jobs:
        print(f"{j.id:16s} {j.state.value:16s} {j.tables_done:>4}/{j.tables_total:<5} "
              f"{j.findings_count:>9} {'$%.4f' % j.cost_usd:>9}  {j.source_uri}")
    return 0


def cmd_ask(args) -> int:
    if not settings.has_llm:
        print("the analyst requires Gemini credentials; run `sentinel doctor`", file=sys.stderr)
        return 1
    from .agents.analyst import AnalystSession

    async def go() -> str:
        session = AnalystSession(store=open_store())
        try:
            return await session.ask(" ".join(args.question))
        finally:
            await session.close()

    print(asyncio.run(go()))
    return 0


def cmd_serve(_args) -> int:
    from .api import main

    main()
    return 0


def cmd_worker(args) -> int:
    """Consume the task queue. Used for the multi-instance Cloud Run topology."""
    from .jobqueue import open_queue

    configure_logging()
    engine = AuditEngine(store=open_store())
    queue = open_queue()
    print(f"worker online | backend={settings.backend}")

    async def drain() -> None:
        from .sources import open_source

        for job_id, table in queue.consume(timeout=args.idle_timeout):
            job = engine.store.get_job(job_id)
            if job is None:
                continue
            source = open_source(job.source_uri)
            try:
                from .budget import TokenBudget
                from .llm import GeminiClient

                budget = TokenBudget(settings.job_token_budget, settings.cost_per_mtok)
                client = GeminiClient(budget, settings)
                await engine._audit_table(job, table, source, client, use_llm=settings.has_llm)
            finally:
                source.close()

    asyncio.run(drain())
    return 0


# ------------------------------------------------------------------ helpers --
def _print_event(event: dict) -> None:
    name = event.get("event", "")
    data = event.get("data", {})
    print(f"  · {name:16s} {json.dumps(data, default=str)[:120]}")


def _print_summary(engine: AuditEngine, job) -> None:
    findings = engine.store.get_findings(job.id, limit=1000)
    counts = summarise_by_severity(findings)
    print(f"\nstate={job.state.value}  tables={job.tables_done}/{job.tables_total}"
          f"  failed={job.tables_failed}  findings={len(findings)}"
          f"  tokens={job.tokens_used:,}  cost=${job.cost_usd:.4f}")
    if counts:
        print("  " + "  ".join(_c(f"{k}:{v}", k) for k, v in sorted(counts.items())))
    if job.error:
        print(f"  error: {job.error}")

    for f in findings[:12]:
        print(f"  {_c('●', f.severity.value)} {f.table}.{f.column} — {f.kind}: "
              f"{f.violating_rows:,}/{f.total_rows:,} ({f.violation_pct}%)")
        if f.remediation:
            print(f"      → {f.remediation}")
    if len(findings) > 12:
        print(f"  … {len(findings) - 12} more (see `sentinel report {job.id}`)")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="sentinel", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("doctor", help="verify credentials and model access").set_defaults(fn=cmd_doctor)

    a = sub.add_parser("audit", help="audit a data source")
    a.add_argument("source", help="./data, file://path, or bq://project.dataset")
    a.add_argument("--no-llm", action="store_true", help="heuristic mode, no Gemini calls")
    a.add_argument("-v", "--verbose", action="store_true")
    a.set_defaults(fn=cmd_audit)

    r = sub.add_parser("resume", help="resume an interrupted audit")
    r.add_argument("job_id")
    r.add_argument("-v", "--verbose", action="store_true")
    r.set_defaults(fn=cmd_resume)

    rp = sub.add_parser("report", help="print an audit's written summary")
    rp.add_argument("job_id")
    rp.set_defaults(fn=cmd_report)

    sub.add_parser("jobs", help="list recent jobs").set_defaults(fn=cmd_jobs)

    ask = sub.add_parser("ask", help="ask the ADK analyst agent")
    ask.add_argument("question", nargs="+")
    ask.set_defaults(fn=cmd_ask)

    sub.add_parser("serve", help="start the API and dashboard").set_defaults(fn=cmd_serve)

    w = sub.add_parser("worker", help="consume the task queue")
    w.add_argument("--idle-timeout", type=float, default=30.0)
    w.set_defaults(fn=cmd_worker)
    return p


def main() -> None:
    configure_logging()
    args = build_parser().parse_args()
    sys.exit(args.fn(args))


if __name__ == "__main__":
    main()
