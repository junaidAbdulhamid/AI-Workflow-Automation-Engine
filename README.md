# AI-Workflow-Automation-Engine

An AI automation engine powered by [Temporal](https://temporal.io). It gives AI workflows durable, persistent execution.

- **Module 1.1: Temporal Fundamentals.** A small Temporal application that shows durable workflow execution, activities, workers, task queues, persistent event history, and recovery after a worker crash.
- **Module 1.2: Workflow Execution Engine.** A FastAPI and PostgreSQL service for creating workflow definitions from allowlisted activities. A generic `DynamicWorkflow` runs them asynchronously on Temporal, and the API reports their status and results. [Jump to Module 1.2](#module-12-workflow-execution-engine).

All activities are simulated with fixture data and sleeps, so there are no external APIs and no cost.

---

# Module 1.1: Temporal Fundamentals

## Architecture

```
 ┌──────────────────────┐   start_workflow / result   ┌─────────────────────────────────┐
 │ scripts/             │ ──────────── gRPC ────────▶ │ Temporal Server (dev)           │
 │ start_workflow.py    │                             │  • event history per workflow   │
 │  └ app/temporal/     │ ◀────────────────────────── │    (persisted: temporal-dev.db) │
 │    client.py         │                             │  • timers, retries, timeouts    │
 └──────────────────────┘                             │  • task queue:                  │
                                                      │    "research-task-queue"        │
                                                      └───────────────┬─────────────────┘
                                                        poll tasks ▲  │ ▼ commands / results
                                                      ┌───────────────┴─────────────────┐
                                                      │ Worker (app/temporal/worker.py) │
                                                      │ ResearchWorkflow (workflow)     │
                                                      │   ├─ research_company (activity)│
                                                      │   └─ generate_report  (activity)│
                                                      └─────────────────────────────────┘
                                             Web UI: http://localhost:8233
```

**Execution flow:** the CLI starts `ResearchWorkflow`, and the server records `WorkflowExecutionStarted`. A worker polls the task queue, runs the workflow code, and reaches `execute_activity(research_company)`. The server records `ActivityTaskScheduled`, a worker picks up the activity task and runs it, and the server records `ActivityTaskCompleted` with the result. The workflow then resumes and does the same for `generate_report`. Finally the server records `WorkflowExecutionCompleted` with the report.

## Concepts and where they live

| Concept | Responsibility | In this repo |
|---|---|---|
| **Temporal Server** | Stores state and coordinates work. It persists each workflow's event history, keeps task queues, and runs timers, timeouts and retry schedules. It does **not** run your code. | `temporal server start-dev` |
| **Client** | Talks to the server over gRPC: starts workflows, gets their results, and sends signals and queries. | [app/temporal/client.py](app/temporal/client.py) |
| **Workflow** | Deterministic orchestration code. Its state is rebuilt by *replaying* the event history, so it must not do I/O, use randomness or wall-clock time, or touch threads. | [app/workflows/research_workflow.py](app/workflows/research_workflow.py) |
| **Activity** | Ordinary code that does side effects (APIs, LLMs, databases). It can fail and be retried, so it must be idempotent. | [app/activities/research.py](app/activities/research.py) |
| **Worker** | Your process. It polls a task queue and runs the workflow and activity code registered with it. Workers are stateless: any worker can continue any workflow. | [app/temporal/worker.py](app/temporal/worker.py) |
| **Task queue** | A named queue on the server that connects the work being scheduled to the workers that can run it. Workers poll it, so there is no push and no load balancer. | `research-task-queue` |
| **Event history** | An append-only log of everything that happened to a workflow execution. It is the source of truth for durability and replay. | Web UI → workflow → *Event History* |

## Reliability configuration

Set in [app/workflows/research_workflow.py](app/workflows/research_workflow.py):

| Activity | start_to_close | heartbeat | Retry policy |
|---|---|---|---|
| `research_company` (~10s) | 30s | 5s (heartbeats every 1s) | max 3 attempts, 1s → 2s → … ≤ 10s backoff |
| `generate_report` (~3s) | 15s | — | same |

- An invalid company name (blank, not a string, or over 200 characters) raises `ApplicationError(type="InvalidCompanyError", non_retryable=True)`. It fails at once, because retrying can't fix bad input. The CLI rejects these names before it starts a workflow.
- An invalid delay setting raises a non-retryable `InvalidConfigError` in the same way. The worker also checks both delays at startup and refuses to start if either is invalid.
- Any other exception is retried up to 3 attempts in total. After that the activity fails and so does the workflow.
- **The heartbeat timeout is what makes crash recovery fast.** If a worker dies while running `research_company`, the server notices the missed heartbeats after about 5s and schedules a retry. `generate_report` doesn't heartbeat, so a crash during it is detected only when its 15s `start_to_close_timeout` expires.

## Setup

Requires:
- Python 3.11+ (developed on 3.12)
- the [Temporal CLI](https://docs.temporal.io/cli) (`brew install temporal`)
- Docker, for Module 1.2's PostgreSQL

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Running it

Use three terminals, each run from the repo root with the venv activated.

```bash
# 1. Temporal dev server with persistent storage (history survives server restarts)
temporal server start-dev --db-filename temporal-dev.db
#    gRPC: localhost:7233   Web UI: http://localhost:8233

# 2. Worker
python -m app.temporal.worker

# 3. Start a workflow
python scripts/start_workflow.py "Acme Corp" --wait        # wait and print the report
python scripts/start_workflow.py "Globex"                  # fire and forget; prints the ID
python scripts/start_workflow.py "Wayne Enterprises" --wait  # unknown name -> synthetic profile
```

Fixture companies are `Acme Corp`, `Globex` and `Initech`. Other names get a synthetic profile derived from a hash of the name, so the same name always gives the same profile. Names are limited to 200 characters, because each activity result copies the name into the event history.

Configuration (environment variables):

| Variable | Default |
|---|---|
| `TEMPORAL_ADDRESS` | `localhost:7233` |
| `TEMPORAL_NAMESPACE` | `default` |
| `TEMPORAL_TASK_QUEUE` | `research-task-queue` |
| `TEMPORAL_UI_URL` | `http://localhost:8233` |
| `RESEARCH_DELAY_SECONDS` | `10`. Read by the worker; must be at least 0 and under 30 (the activity timeout) |
| `REPORT_DELAY_SECONDS` | `3`. Read by the worker; must be at least 0 and under 15 (the activity timeout) |

Stop the worker with Ctrl-C or SIGTERM. That is a graceful shutdown: it stops polling and gives in-flight activities up to 10s to finish.

## Crash-recovery experiment

1. Start the server (with `--db-filename`) and the worker as shown above.
2. Start a workflow without waiting:
   ```bash
   python scripts/start_workflow.py "Initech" --workflow-id research-crash-demo
   ```
3. Within about 5s, while the worker logs `research_company started ... (attempt 1)`, **kill the worker hard**. Use `kill -9 $(pgrep -f app.temporal.worker)`. Ctrl-C won't do, because it shuts down gracefully and lets the activity finish. A hard kill simulates a real crash, because no graceful drain happens.
4. Open http://localhost:8233 → `research-crash-demo`. The workflow is still **Running**. Under *Pending Activities*, `research_company` shows attempt 1. After about 5s the heartbeat timeout fires and the activity is rescheduled.
5. Restart the worker: `python -m app.temporal.worker`. It logs `research_company started ... (attempt 2)`, then `generate_report`, and the workflow completes.
6. Inspect the history: `temporal workflow show --workflow-id research-crash-demo`.

**Variant: crash during the second activity.** Kill the worker about 12s after starting a workflow, while `generate_report` is running. After the restart, the logs show **only** `generate_report ... (attempt 2)`. `research_company` is not run again.

### Why completed work isn't repeated, but interrupted work is

- When a worker picks up a workflow, it **replays** the workflow code against the event history. When the code reaches `execute_activity(research_company)` and history already holds `ActivityTaskCompleted` for it, the SDK returns the **recorded result** and doesn't run the activity again. Completed activities are never re-executed by replay.
- An activity that was **started but not completed** when the worker died has no result in history. The server sees a heartbeat or start-to-close timeout and **retries** it according to the retry policy. The retry starts from the beginning, so an activity may run more than once. That's why activities must be idempotent (Temporal gives at-least-once execution for activities).
- Workflow code may be replayed many times, so it must be deterministic. Running the same code against the same history must produce the same sequence of commands.

---

# Module 1.2: Workflow Execution Engine

Users store **workflow definitions**: ordered lists of steps, where each step names an allowlisted activity. They **execute** a definition asynchronously, then poll for **status** and **results**. Temporal runs the steps and is the source of truth for status. PostgreSQL stores the definitions and an immutable record of every execution request.

## Architecture

```
  HTTP client
      │  POST /workflows, POST /workflows/{id}/execute, GET /executions/...
      ▼
 ┌──────────────────────── FastAPI (app/api) ─────────────────────────┐
 │ routes ─► services ─► registry (allowlist, schemas, validation)    │
 │            │   workflow_service: validate + version definitions    │
 │            │   execution_service: idempotent start, reconcile,     │
 │            │                      status (describe), results       │
 │   one SQLAlchemy engine + one Temporal client (created in lifespan) │
 └───────┬──────────────────────────────────────┬─────────────────────┘
         │ definitions, execution rows           │ start / describe / result
         ▼                                       ▼
 ┌──────────────────┐                  ┌────────────────────────────┐
 │ PostgreSQL       │                  │ Temporal server            │
 │ workflows        │                  │ status + event history     │
 │ executions       │                  │ (authoritative)            │
 │  (input, frozen  │                  └─────────────┬──────────────┘
 │   snapshot)      │                                │ task queue
 └──────────────────┘                  ┌─────────────┴──────────────┐
                                       │ Worker (app/temporal)      │
                                       │ DynamicWorkflow ─► steps:  │
                                       │  dynamic.research_company  │
                                       │  dynamic.analyze_research  │
                                       │  dynamic.generate_report   │
                                       │ + Module 1.1 workflow      │
                                       └────────────────────────────┘
```

| Layer | Files |
|---|---|
| API (routes, schemas, error envelope, local-only guard) | [app/api/](app/api/) |
| Services | [app/services/workflow_service.py](app/services/workflow_service.py), [app/services/execution_service.py](app/services/execution_service.py) |
| Activity registry and definition validation | [app/registry/activities.py](app/registry/activities.py), [app/registry/definitions.py](app/registry/definitions.py) |
| Generic workflow and its data contract | [app/workflows/dynamic_workflow.py](app/workflows/dynamic_workflow.py), [app/workflows/dynamic_types.py](app/workflows/dynamic_types.py) |
| Simulated step activities and schemas | [app/activities/pipeline.py](app/activities/pipeline.py), [app/activities/schemas.py](app/activities/schemas.py) |
| Database models, migrations | [app/db/models.py](app/db/models.py), [migrations/](migrations/) |
| Settings (env and `.env`) | [app/settings.py](app/settings.py), [.env.example](.env.example) |

### Definitions and the activity registry

```json
{
  "name": "company-research",
  "definition": {
    "steps": [
      {"id": "research", "activity": "research_company"},
      {"id": "analyze",  "activity": "analyze_research"},
      {"id": "report",   "activity": "generate_report"}
    ]
  }
}
```

| Activity | Input schema | Output schema |
|---|---|---|
| `research_company` | `ResearchCompanyInput` (`company_name`, 1–200 characters) | `CompanyProfile` |
| `analyze_research` | `CompanyProfile` | `ResearchAnalysis` |
| `generate_report` | `ResearchAnalysis` | `CompanyReport` |

A definition is rejected with `422` before anything is stored or run if it has any of these problems:
- an **unknown activity**. Names are looked up in a fixed allowlist. There is no dynamic import, so a value like `os.system` or a module path can't run code.
- **duplicate step IDs**
- **incompatible sequences**, where a step's input schema isn't the previous step's output schema (e.g. `research_company → generate_report`)
- **more than 10 steps**, or zero steps
- a malformed step ID or unknown fields

At execute time, the initial `input` is validated against the first step's input schema.

**Versioning:** posting an existing name creates version n+1 with a new ID. Definitions are never edited in place.

**Snapshots:** each execution stores a frozen, fully resolved snapshot: each step's Temporal activity type, timeouts and retry settings. `DynamicWorkflow` runs from that snapshot alone and never reads the registry. Later registry changes or new versions therefore can't affect an execution that's in progress or being replayed.

### DynamicWorkflow

Steps run in order with `workflow.execute_activity`. Each step's output becomes the next step's input, and every step's result is kept. Each step has:
- explicit `start_to_close` timeouts (30s for research, 15s for the others)
- a 5s heartbeat timeout
- bounded retries: 3 attempts, with 1s, 2s, … backoff capped at 10s

Invalid input or configuration errors are non-retryable. When a step fails, the workflow fails with `StepFailedError`, naming the step and including the completed steps' results.

### Idempotent startup and reconciliation

1. The execution row (input, snapshot, `start_state=pending`) is committed **before** Temporal is called, so a Temporal workflow never exists without its row.
2. Temporal is started with the stable ID `dynamic-execution-{execution_id}`, using `id_conflict_policy=USE_EXISTING` and `id_reuse_policy=REJECT_DUPLICATE`. Repeating the start can only attach to the same single workflow.
3. **Idempotency-Key:** send the header to make retries safe.
   - The execution ID is derived from (workflow ID, key).
   - Repeating the request returns the same execution, with `202` and `Idempotent-Replayed: true`.
   - Reusing the key with a different input returns `409 idempotency_key_reused`.
   - Concurrent duplicates collapse into a single execution.
   - Requests without the header always create new executions.
4. **What happens depending on how the start call ends:**

| Start result | Row state | Response |
|---|---|---|
| Success | `started` | `202` |
| Definite rejection (can't connect, invalid argument, …) | `failed` | `503 temporal_start_failed`. Retry with the same key to start it. |
| Ambiguous (timeout, connection lost mid-call) | `pending` | `202` with status `PENDING_START` |

5. **Reconciliation:** reading a `pending` execution (`GET /executions/{id}`, a duplicate POST, or `python -m scripts.reconcile_executions`) asks Temporal what happened. If the workflow exists, the row becomes `started`. If it doesn't, the start is retried, which is safe because of step 2.

### Status and results

Status is never stored; it comes from Temporal's `describe`. Values are Temporal's (`RUNNING`, `COMPLETED`, `FAILED`, `TERMINATED`, `CANCELED`, `TIMED_OUT`) plus:
- `PENDING_START`: the start is not yet confirmed
- `START_FAILED`: Temporal rejected the start
- `NOT_FOUND`: the execution was started but Temporal no longer retains it
- `UNKNOWN`: Temporal was unreachable (list view only)

`GET /executions/{id}/result` **never waits for a running workflow**:
- **`202` + `Retry-After: 2`** while the execution is unfinished, with `"finished": false`
- **`200`** once it's finished, with either `result` (step outputs and final output) or `error` (type, message, failed step)
- **`503`** if Temporal is unreachable

### Error format

Every error uses the same envelope: `{"error": {"code": "...", "message": "...", "details": ...}}`.

| Status | Codes |
|---|---|
| 404 | `not_found` |
| 409 | `idempotency_key_reused`, `conflict` |
| 413 | `payload_too_large` (bodies over 64 KB) |
| 422 | `invalid_workflow_definition`, `invalid_execution_input`, `request_validation_failed` |
| 403 | `forbidden` (non-local client) |
| 503 | `temporal_unavailable`, `temporal_start_failed`, `database_unavailable` (with `Retry-After`) |
| 500 | `internal_error` (no stack traces in responses) |

## Running Module 1.2

```bash
# 1. PostgreSQL on 127.0.0.1:5433 (creates workflow_engine and workflow_engine_test)
docker compose up -d --wait

# 2. Apply migrations
alembic upgrade head

# 3. Temporal dev server (unchanged from Module 1.1)
temporal server start-dev --db-filename temporal-dev.db

# 4. Worker: serves Module 1.1's ResearchWorkflow and DynamicWorkflow
python -m app.temporal.worker

# 5. API, bound to loopback only
uvicorn app.api.main:app --host 127.0.0.1 --port 8000
```

Interactive docs are at http://127.0.0.1:8000/docs. Settings are read from the environment or `.env`; see [.env.example](.env.example).

**Migrations:**
- `alembic upgrade head` applies them, and `alembic downgrade -1` rolls back one.
- After changing [app/db/models.py](app/db/models.py), run `alembic revision --autogenerate -m "..."`, review the generated file in `migrations/versions/`, then upgrade.
- `alembic check` reports drift between the models and the migrations.

## API walkthrough (manual lifecycle check)

```bash
# Create a workflow (201; posting the same name again creates version 2)
curl -s -X POST localhost:8000/workflows -H 'content-type: application/json' -d '{
  "name": "company-research",
  "definition": {"steps": [
    {"id": "research", "activity": "research_company"},
    {"id": "analyze",  "activity": "analyze_research"},
    {"id": "report",   "activity": "generate_report"}]}}'
WID=<id from the response>

curl -s localhost:8000/workflows
curl -s localhost:8000/workflows/$WID

# Execute: returns 202 immediately with execution_id and status RUNNING
curl -s -X POST localhost:8000/workflows/$WID/execute \
  -H 'content-type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"input": {"company_name": "Acme Corp"}}'
EID=<execution_id from the response>

# Same request again: same execution_id, header Idempotent-Replayed: true
# Poll
curl -s localhost:8000/executions/$EID            # status from Temporal
curl -s -i localhost:8000/executions/$EID/result  # 202 while running, then 200
curl -s "localhost:8000/executions?workflow_id=$WID"
```

More things to try:
- **Failure path:** use `{"company_name": "simulate-failure"}`. After 3 attempts (about 3s), the status becomes `FAILED`, and `/result` shows `StepFailedError` with `failed_step: "research"`.
- **Validation:** post a step with `"activity": "os.system"`, or execute with `{"input": {}}`. Both return `422` with details.
- **Crash recovery:** set `DYNAMIC_STEP_DELAY_SECONDS=5` for the worker, start an execution, `kill -9` the worker, then restart it. The status stays `RUNNING`, and then the execution completes.
- **Temporal outage:** stop the dev server. `GET /executions/{id}` returns `503 temporal_unavailable`, and a POST returns `503 temporal_start_failed`. Retry with the same Idempotency-Key once it's back.

## Tests

```bash
docker compose up -d --wait   # PostgreSQL, needed by the API tests
pytest -v
```

The Module 1.2 integration tests start their own Temporal dev server on a random port, using the installed `temporal` CLI, and use the `workflow_engine_test` database. That database is migrated down and back up through Alembic at the start of each run, and its tables are truncated before each test. A running local dev server or your development database is never touched. If PostgreSQL isn't reachable, the database tests are **skipped** with a message.

**Module 1.1:**

- `tests/test_activities.py` uses the SDK's `ActivityEnvironment`, with no server. It covers fixture output, case-insensitive lookup, deterministic synthetic profiles, non-retryable validation and heartbeating.
- `tests/test_research_workflow.py` uses `WorkflowEnvironment.start_time_skipping()`, a real Temporal test server in which retry backoff timers are skipped. It covers:
  - a successful run and correct report fields
  - a non-retryable failure, which makes exactly 1 attempt
  - bounded retries, where an always-failing mock makes exactly 3 attempts and then the workflow fails
  - transient failures that recover on attempt 3

- `tests/test_cli.py` covers the CLI's workflow IDs, failure messages and URL escaping.

The first run downloads the Temporal time-skipping test-server binary, so it needs network access once.

**Module 1.2:**
- `tests/test_registry.py` (unit) covers:
  - valid definitions and snapshot resolution
  - rejecting unknown activities and import paths, duplicate step IDs, incompatible sequences, 0 or 11 steps, malformed IDs and extra fields
  - initial-input validation
  - that the registry is read-only
- `tests/test_pipeline_activities.py` (unit) covers the step chain's schemas, invalid payloads being non-retryable, the simulated failure being retryable, and bad delay configuration.
- `tests/test_dynamic_workflow.py` (Temporal dev server) covers:
  - sequential execution with output passing
  - a step failure carrying partial results
  - retries bounded by the snapshot
  - exhausting retries on the simulated failure
  - the guard against empty definitions
  - deterministic replay of a recorded history
- `tests/test_api_workflows.py` (PostgreSQL) covers create/get, versioning, list filtering and pagination, the 422 envelopes, 404, the local-only guard and the body-size limit.
- `tests/test_api_executions.py` (PostgreSQL + Temporal) covers:
  - the full lifecycle, including an immutable snapshot across new versions
  - incompatible inputs, with nothing recorded
  - workflow failure reporting
  - duplicate and concurrent-duplicate requests
  - a key reused with a different input (409)
  - a definite start failure followed by a retry
  - a lost start response, reconciled without a duplicate
  - an ambiguous start completed when the execution is read
  - the reconciliation sweep
  - Temporal outages (503 and `UNKNOWN`)
  - the result endpoint not blocking (202 within milliseconds while running)
  - list filtering

## Limitations

- Activities are simulated. There are no real research sources or LLM calls.
- **No authentication or tenant isolation.** The API rejects non-loopback clients (`ALLOW_NON_LOCAL_CLIENTS=false`) and should only be bound to `127.0.0.1`. Don't expose it.
- Steps run sequentially only. There's no parallelism, branching, human approval or LangGraph yet.
- Reconciliation happens when an execution is read, plus a manual sweep script. There's no background scheduler.
- `GET /executions` makes one Temporal `describe` call per item, so page size is capped at 100.
- The body-size limit is enforced from `Content-Length`. Chunked bodies are bounded only by schema validation.
- `/health` is liveness only; it doesn't check PostgreSQL or Temporal.
- Module 1.1's `generate_report` doesn't heartbeat, so recovering from a crash during it takes up to its 15s timeout.
- It runs only against a local dev server, with no TLS.
