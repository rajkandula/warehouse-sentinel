# Warehouse Sentinel

**Autonomous background agents that audit a data warehouse for quality defects — at warehouse scale, without ever reading your data.**

Submission for the [All Things Agentic Hackathon](https://allthingsagentichackathon.devpost.com/) · Track: **The Taskmaster**

---

## The problem

Data teams discover broken data the same way every time: a dashboard looks wrong, someone spends a day bisecting pipelines, and the root cause turns out to be a producer that started writing refunds as negative totals three weeks ago.

The tooling that exists — dbt tests, Great Expectations — works, but somebody has to *write the assertions first*. Nobody writes assertions for the 400-column table they inherited. So coverage tracks whatever the last engineer had time for, and the gaps are exactly where the incidents come from.

**Warehouse Sentinel removes the authoring step.** Point it at a dataset and a fleet of background agents profiles every table, reasons about what each column *means*, infers the rules a healthy pipeline would satisfy, validates them against the real data, and hands back a triaged, ranked remediation plan.

## What makes it work at scale

The central design decision: **raw rows never leave the warehouse, and never reach the model.**

For each table, Sentinel pushes a single aggregate query down to the engine and gets back a ~2 KB statistical fingerprint — types, null rates, distinct counts, min/max, a dozen example values. Gemini reasons about *that*. Validation is likewise a pushdown `COUNTIF`, not a scan in Python.

The consequences are the whole point:

| | |
|---|---|
| **Cost is flat in table size** | A 3-billion-row table costs the same in tokens as a 300-row one. |
| **Memory is flat in table size** | One 2 GB Cloud Run instance audits tables far larger than itself. |
| **Your data stays put** | Customer PII is never in a prompt. Only aggregate statistics are. |
| **Counts are exact** | Profiling may sample; violation counts always run against the full table. |

## Architecture

```mermaid
flowchart TB
    subgraph Client
        UI[Dashboard<br/>SSE live progress]
        CLI[sentinel CLI]
    end

    subgraph CloudRun["Cloud Run · warehouse-sentinel"]
        API[FastAPI<br/>202 + background task]
        ENG[Audit Engine<br/>plan · fan out · checkpoint]
        ANALYST["Analyst Agent<br/>Google ADK · 4 tools"]
    end

    subgraph Agents["Bulk path · Gemini 3.5 via GenAI SDK"]
        PLAN[Planner<br/>prioritise by blast radius]
        EXP[Expectation Inference<br/>structured output]
        TRI[Triage<br/>severity + remediation]
        REP[Report Synthesis]
    end

    subgraph GCP["Google Cloud"]
        PS[(Pub/Sub<br/>task fan-out)]
        FS[(Firestore<br/>checkpoints + findings)]
        BQ[(BigQuery<br/>the warehouse)]
    end

    UI --> API
    CLI --> ENG
    API --> ENG
    API --> ANALYST
    ENG --> PLAN --> ENG
    ENG -->|"one task per table"| PS
    PS --> ENG
    ENG -->|"profile: 1 aggregate query"| BQ
    BQ -->|"~2KB fingerprint"| EXP
    EXP -->|"expectations"| ENG
    ENG -->|"validate: pushdown COUNTIF"| BQ
    BQ -->|"violation counts"| TRI
    TRI --> FS
    ENG --> REP --> FS
    ANALYST -->|"tool calls"| FS
    ENG <-->|"claim / checkpoint"| FS
```

### The audit lifecycle

```
plan  →  fan out one task per table  →  for each table:
             profile          (1 pushdown aggregate query)
             infer            (Gemini → structured Expectation[])
             validate         (1 pushdown COUNTIF per expectation)
             triage           (Gemini → severity + remediation)
         →  synthesise executive report
```

Every stage checkpoints. Kill the process at any point and `sentinel resume <job_id>` continues from the last completed table.

## Why two Google frameworks

Sentinel uses the **GenAI SDK** on the bulk path and **ADK** for the analyst, deliberately:

- The bulk path is high-volume, single-shot, and strictly schema'd. It needs a hard token ceiling and predictable per-table cost, so it calls the GenAI SDK directly through one metered choke point.
- The Analyst is multi-turn, needs tool routing and session memory, and its volume is bounded by how fast a human types. That is exactly what ADK's `Runner` and `SessionService` provide.

Forcing one abstraction across both traffic shapes would have cost either control or convenience.

## Quickstart

Runs locally against Parquet/CSV with **no cloud account required**.

```bash
git clone https://github.com/rajkandula/warehouse-sentinel.git
cd warehouse-sentinel
make install
```

Add a Gemini API key from [AI Studio](https://aistudio.google.com/apikey):

```bash
cp .env.example .env && echo "GEMINI_API_KEY=your-key-here" >> .env
export $(grep -v '^#' .env | xargs)
```

Verify credentials and model access:

```bash
make doctor
```

Generate a demo warehouse with **documented, planted defects**, then audit it:

```bash
make seed
make audit
```

Or use the dashboard at http://localhost:8080:

```bash
make serve
```

Ask the ADK analyst about the results:

```bash
.venv/bin/sentinel ask "which table should I fix first, and why?"
```

### Proving resumability

```bash
.venv/bin/sentinel audit ./data -v     # Ctrl-C partway through
.venv/bin/sentinel jobs                # note the job id
.venv/bin/sentinel resume job_xxxxxxx  # finished tables are not re-audited
```

## Deploy to Google Cloud

```bash
./deploy/setup_gcp.sh    YOUR_PROJECT_ID us-central1   # APIs, Firestore, Pub/Sub, service account
./deploy/deploy_cloudrun.sh YOUR_PROJECT_ID us-central1
```

The deploy sets `--min-instances=0` (scales to zero, no idle spend) and `--max-instances=5` (bounded blast radius). The runtime service account gets `bigquery.dataViewer` — **read-only on your warehouse**; Sentinel writes only its own findings.

Then audit a real BigQuery dataset:

```bash
curl -X POST "$SERVICE_URL/api/jobs" \
  -H 'Content-Type: application/json' \
  -d '{"source_uri":"bq://your-project.your_dataset"}'
```

## Verifying it actually works

Claims about an auditing agent are worth nothing without ground truth, so `scripts/seed_demo_data.py` **plants seven documented defect classes** and writes them to `data/GROUND_TRUTH.json`:

| Table | Column | Defect | Planted |
|---|---|---|---|
| customers | email | Malformed addresses from a broken CSV import | ~2.1% |
| customers | country_code | Partner feed omits the field | ~3.5% |
| customers | customer_id | Backfill replayed, duplicating primary keys | ~0.4% |
| orders | total_amount | Refunds written as negative totals | ~0.8% |
| orders | order_status | Casing drift and undocumented statuses | ~0.5% |
| orders | customer_id | Orders referencing deleted customers | ~1.2% |
| orders | discount_pct | Discount stored as basis points in some rows | ~0.3% |

Compare what Sentinel reports against that file. Nothing is graded on the agent's own say-so.

```bash
make test    # 32 tests, no credentials required
```

The suite runs the real profiler, the real SQL validation path and the real checkpoint store in heuristic mode, and pins down the security boundary: expectations are authored by an LLM, so `tests/test_predicates.py` asserts that identifier injection is rejected and that SQL literals are escaped correctly.

## Operational guardrails

Building an agent that loops over a warehouse means building the brakes first.

- **Hard token ceiling.** Every model call is metered through one choke point (`sentinel/budget.py`). Crossing `SENTINEL_TOKEN_BUDGET` halts the job and still emits a report from whatever completed — it does not fail open.
- **Idempotent task claiming.** `Store.claim_task` atomically refuses to hand back a `DONE` table (SQLite `BEGIN IMMEDIATE`, Firestore transaction). Pub/Sub is at-least-once; redelivery is therefore a no-op rather than a double charge.
- **Bounded triage.** At most 8 findings per table reach the triage agent, so one catastrophically broken table cannot consume the whole budget.
- **Query cost cap.** Every BigQuery query carries `maximum_bytes_billed`, so a mis-planned scan fails loudly instead of quietly billing a full-table read.
- **Injection defence.** Expectations come from a model, so every identifier is re-validated against the real schema (`safe_ident`) before it reaches a query string, and literals are quoted through one audited helper.
- **Bounded retries.** Transient errors retry with exponential backoff; schema violations do not (retrying a malformed response rarely helps).
- **Traced reasoning.** Every agent step emits an OpenTelemetry span with model, token count and outcome, degrading to structured JSON logs when the SDK is absent.

## Hackathon requirements

| Requirement | How it is met |
|---|---|
| Gemini 3.5 or newer | `gemini-3.5-flash` via `SENTINEL_MODEL`, through the Gemini API or Vertex AI |
| A Google agent framework | **Both** — GenAI SDK on the bulk path, **ADK** for the analyst agent |
| A Google Cloud service | **Cloud Run** (host), **Firestore** (checkpoints), **Pub/Sub** (fan-out), **BigQuery** (warehouse) |
| Setup instructions | This README + `make help` |
| Architecture diagram | Above |

## Configuration

Everything is env-driven; the same image runs locally and on Cloud Run. See `.env.example`.

| Variable | Default | Purpose |
|---|---|---|
| `GEMINI_API_KEY` | — | Gemini API credentials |
| `GOOGLE_GENAI_USE_VERTEXAI` | `false` | Use Vertex AI instead of the Gemini API |
| `SENTINEL_MODEL` | `gemini-3.5-flash` | Model id |
| `SENTINEL_BACKEND` | `local` | `local` (SQLite) or `cloud` (Firestore + Pub/Sub) |
| `SENTINEL_CONCURRENCY` | `6` | Tables audited in parallel |
| `SENTINEL_TOKEN_BUDGET` | `400000` | Hard per-job token ceiling |
| `SENTINEL_SAMPLE_ROWS` | `50000` | Profiling sample size above which tables are sampled |
| `SENTINEL_MAX_TABLES` | `200` | Safety cap on tables per job |

## Project layout

```
sentinel/
  models.py         Pydantic domain models — every cross-boundary object
  orchestrator.py   The resumable audit engine
  llm.py            Metered, retrying Gemini choke point
  budget.py         Hard token ceiling
  telemetry.py      OpenTelemetry spans with a zero-dependency fallback
  agents/
    prompts.py      Prompt templates
    inference.py    Planner, expectation inference, triage, report
    heuristics.py   Deterministic LLM-free fallback (CI + degradation)
    analyst.py      Google ADK conversational agent
  sources/          DataSource contract, DuckDB + BigQuery, SQL predicates
  store/            Checkpoint contract, SQLite + Firestore
  jobqueue/         Queue contract, in-process + Pub/Sub
  api.py            FastAPI: submit, stream, query
  cli.py            sentinel command
```

## Known limits

Stated plainly, because a submission that claims no weaknesses is not credible:

- **Referential integrity is detected but not yet validated.** The planted orphaned-FK defect is not caught: cross-table expectations need a join-planning step that is not built. Single-table rules are complete.
- **Expectation quality depends on column naming.** Semantics are inferred from names and sample values, so `col_47` yields nothing useful. Warehouses with opaque naming get thinner coverage.
- **`unique` is asserted conservatively** — only above 98% observed distinctness — so a key column already heavily duplicated may not be flagged as one.
- **No incremental mode.** Every run audits from scratch rather than diffing against the previous run's fingerprints. The fingerprints are stored; the diffing is not implemented.

## License

Apache 2.0
