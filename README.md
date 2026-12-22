# AI-Workflow-Automation-Engine

An AI automation engine powered by [Temporal](https://temporal.io). It gives AI workflows durable, persistent execution.

- **Module 1.1: Temporal Fundamentals.** A small Temporal application that shows durable workflow execution, activities, workers, task queues, persistent event history, and recovery after a worker crash.
- **Module 1.2: Workflow Execution Engine.** A FastAPI and PostgreSQL service for creating workflow definitions from allowlisted activities. A generic `DynamicWorkflow` runs them asynchronously on Temporal, and the API reports their status and results. [Jump to Module 1.2](#module-12-workflow-execution-engine).
- **Module 1.3: AI Agent Integration.** LLM activities (OpenAI async SDK), a bounded LangGraph research agent, an HTTP client for the Agentic RAG service, an approved web-search tool, a versioned activity registry, and `$input` / `$steps` input mapping between steps. [Jump to Module 1.3](#module-13-ai-agent-integration).

- **Module 2.1: Failure Recovery and Fault Tolerance.** Versioned retry and timeout policies, an error catalog that classifies every failure, reusable heartbeats with checkpointed resume, an idempotency ledger in PostgreSQL, and Saga compensation in `DynamicWorkflow`. [Jump to Module 2.1](#module-21-failure-recovery-and-fault-tolerance).
- **Module 2.2: Advanced Workflow Orchestration.** Graph (DAG) workflow definitions with explicit dependencies, declarative conditions, branch joins and versioned child workflows; a deterministic, completion-driven scheduler (`GraphWorkflow`) with bounded concurrency, fail-fast or finish-independent failure handling and Saga compensation; separate orchestration, LLM and data worker pools on Temporal task queues. [Jump to Module 2.2](#module-22-advanced-workflow-orchestration).

Modules 1.1 and 1.2 use simulated activities only. Module 1.3's AI activities default to deterministic **mock** providers, so nothing paid or external runs until you switch a provider on in `.env`. Module 2.1's notification activity has **only** a mock provider: no real e-mail can be sent.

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

- Module 1.2's own activities are simulated. (Module 1.3 adds real LLM, agent, RAG and search activities.)
- **No authentication or tenant isolation.** The API rejects non-loopback clients (`ALLOW_NON_LOCAL_CLIENTS=false`) and should only be bound to `127.0.0.1`. Don't expose it.
- Steps run sequentially only. There's no parallelism, branching, human approval or LangGraph yet.
- Reconciliation happens when an execution is read, plus a manual sweep script. There's no background scheduler.
- `GET /executions` makes one Temporal `describe` call per item, so page size is capped at 100.
- The body-size limit is enforced from `Content-Length`. Chunked bodies are bounded only by schema validation.
- `/health` is liveness only; it doesn't check PostgreSQL or Temporal.
- Module 1.1's `generate_report` doesn't heartbeat, so recovering from a crash during it takes up to its 15s timeout.
- It runs only against a local dev server, with no TLS.

---

# Module 1.3: AI Agent Integration

Module 1.3 turns `DynamicWorkflow` into an AI workflow engine. Steps can now call an LLM, run a bounded LangGraph research agent, query the separate **Agentic RAG** service over HTTP, run an approved web search, and validate a generated report. Every one of these is an ordinary Temporal **activity**, registered in the allowlist under a name and version. Workflow code still does no I/O.

Module 1.2's endpoints, database schema and three-step definitions are unchanged and keep working. In-flight 1.2 executions replay against the new code (this is tested against a recorded 1.2 history).

## Architecture

```
 POST /workflows  ──►  definitions.py: registry lookup (name, version), side-effect gate,
 (definition with       mapping check ($input / $steps types), declared inputs
  inputs + mappings)             │
                                 ▼
 POST /workflows/{id}/execute ─► execution input validated ─► immutable snapshot
                                 (per step: versioned activity type, timeouts, retry policy,
                                  frozen non-retryable error types, input mapping)
                                 │ start_workflow(snapshot, input)
                                 ▼
 ┌─────────────────────────── Temporal worker ───────────────────────────────┐
 │ DynamicWorkflow (deterministic: no I/O, clock or registry reads)          │
 │   for each step: resolve_mapping(input, earlier outputs)  ◄── pure function│
 │                  execute_activity(step.activity_type, retry=snapshot)     │
 ├───────────────────────────────────────────────────────────────────────────┤
 │ Activities (all I/O lives here; credentials read from worker env)         │
 │  agent.research.v1 ─► LangGraph graph (in memory)                         │
 │        plan → retrieve → analyze → evaluate ─┬─ sufficient / limit → END  │
 │                  ▲                           └─ refine ─┐                 │
 │                  └──────────────────────────────────────┘                 │
 │        retrieve uses ToolExecutor: company_lookup, web_search, rag_query  │
 │  llm.summarize.v1 / llm.classify.v1 / llm.generate_report.v1 ─► OpenAI     │
 │  rag.query.v1 ─► HttpRAGClient ─► POST {RAG_SERVICE_URL}/query             │
 │  tools.web_search.v1 ─► Tavily (fixed endpoint)                           │
 │  report.validate.v1 (deterministic, no I/O)                               │
 └───────────────────────────────────────────────────────────────────────────┘
          │ (mock providers by default)          │
          ▼                                      ▼
   OpenAI API / Tavily                  Agentic RAG service (separate project)
```

| Layer | Files |
|---|---|
| AI activities | [app/activities/llm.py](app/activities/llm.py), [agent.py](app/activities/agent.py), [retrieval.py](app/activities/retrieval.py), [quality.py](app/activities/quality.py), [common.py](app/activities/common.py) (payload limits, error conversion, heartbeats), [ai_schemas.py](app/activities/ai_schemas.py) |
| LangGraph agent and prompts (no Temporal imports) | [app/agents/research_agent.py](app/agents/research_agent.py), [app/agents/prompts.py](app/agents/prompts.py) |
| Provider clients and settings | [app/integrations/](app/integrations/): `llm.py` (OpenAI + mock), `rag.py`, `search.py`, `settings.py`, `errors.py`, `factory.py` |
| Approved tools | [app/tools/registry.py](app/tools/registry.py) |
| Versioned registry, definition validation, mapping checks | [app/registry/activities.py](app/registry/activities.py), [definitions.py](app/registry/definitions.py), [mapping_check.py](app/registry/mapping_check.py) |
| Runtime mapping resolver (workflow-safe) | [app/workflows/mapping.py](app/workflows/mapping.py) |
| Registry endpoint | [app/api/routes/activities.py](app/api/routes/activities.py) (`GET /activities`) |
| Example workflow | [examples/ai_research_workflow.json](examples/ai_research_workflow.json) |

## Activity registry

Each entry has a name, version, category, input and output schemas, a timeout policy, a retry policy, the error types a retry can't fix, permission metadata and a side-effect class. `GET /activities` lists all of it, including the JSON schemas.

| Activity (v1) | Category | Timeout / heartbeat | Attempts | Permissions | Purpose |
|---|---|---|---|---|---|
| `research_company`, `analyze_research`, `generate_report` | simulated | 30s or 15s / 5s | 3 | none | Module 1.2 steps, unchanged |
| `llm.summarize` | llm | 60s / 10s | 3 | `llm:invoke` | Summary and key points (structured output) |
| `llm.classify` | llm | 60s / 10s | 3 | `llm:invoke` | Labels from a caller-supplied set only |
| `llm.generate_report` | llm | 90s / 10s | 3 | `llm:invoke` | Cited report; citations are built from retrieved sources, not invented by the model |
| `agent.research` | agent | 180s / 15s | 2 | `llm:invoke`, `network:web_search`, `network:rag_service` | Bounded LangGraph research agent |
| `rag.query` | rag | 45s / 10s | 3 | `network:rag_service` | Agentic RAG answer with citations |
| `tools.web_search` | tool | 20s / 10s | 3 | `network:web_search` | Approved web search |
| `report.validate` | quality | 10s / none | 2 | none | Structure and citation checks |

**Versions:** each version's Temporal activity type is frozen as `<name>.v<n>`. A changed implementation ships as a new version, so executions that already froze the old type keep calling it. A step may pin `"version": 1`. An unpinned step resolves to the latest version when the execution's snapshot is built.

**Side effects:** an activity marked `write_external` (sending email, updating a CRM, …) is refused at definition validation, and the tool executor refuses such tools too. None are registered. They stay disabled until idempotency keys and authorization exist for them.

**Permissions** are metadata for now: they're listed per activity, but the API has no users to grant them to (see Limitations).

## Input/output mapping

Each step may declare `input`: a map from fields of its activity's input to either a **reference** or a **JSON literal**.

| Reference | Resolves to |
|---|---|
| `$input` / `$input.company` | the execution input, or a field of it |
| `$steps.research` | an earlier step's whole output |
| `$steps.research.findings`, `$steps.research.sources.0.url` | a field, or list index, inside an earlier step's output |
| `"$$5"` | the literal string `"$5"` (escape) |

References are split on `.` and walked one segment at a time. There's no expression language, `eval`, templating or code execution, and strings nested inside literal objects or lists are never interpreted.

**Checked before anything runs (422 `invalid_workflow_definition`):** reference syntax, unknown steps, references to the step itself or a later step (`reference_not_executed`), unknown fields along the path (`invalid_path`), type compatibility (e.g. `list[str]` into `str`, or an optional value into a required field), required input fields left unmapped, unknown input fields, invalid literals, duplicate step IDs, and unknown activity versions.

**Checked at run time:** list indexes and anything else that depends on actual values. A failure ends the workflow with a non-retryable `InputMappingError` that names the step and keeps the completed steps' results. The activity then validates its own input schema as well.

**Declared inputs:** a definition can declare its execution inputs (`string`, `integer`, `number`, `boolean` or `string_list`, with `required` and `max_length`). The execution input is validated against them with unknown fields rejected. When `inputs` are declared, the first step must map them.

**Backward compatibility:** a step without `input` behaves exactly as in Module 1.2: it receives the previous step's output, and its schema must match. A legacy first step's input schema doubles as `$input`, so mapped steps can be appended to an old pipeline. 1.2 definitions are stored and returned byte-for-byte as before.

## Complete example: research → RAG → report → validation

[examples/ai_research_workflow.json](examples/ai_research_workflow.json):

```json
{
  "name": "ai-company-research",
  "definition": {
    "inputs": {
      "company":           {"type": "string", "max_length": 200},
      "questions":         {"type": "string_list", "max_length": 300},
      "internal_question": {"type": "string", "max_length": 2000}
    },
    "steps": [
      {"id": "research", "activity": "agent.research", "version": 1,
       "input": {"topic": "$input.company", "questions": "$input.questions",
                 "use_web": true, "use_rag": false, "min_sources": 3}},
      {"id": "knowledge", "activity": "rag.query", "version": 1,
       "input": {"question": "$input.internal_question"}},
      {"id": "report", "activity": "llm.generate_report", "version": 1,
       "input": {"topic": "$input.company",
                 "findings": "$steps.research.findings",
                 "analysis": "$steps.research.analysis",
                 "sources": "$steps.research.sources",
                 "rag_answer": "$steps.knowledge.answer",
                 "rag_citations": "$steps.knowledge.citations",
                 "audience": "executive", "max_words": 600}},
      {"id": "validate", "activity": "report.validate", "version": 1,
       "input": {"report": "$steps.report", "min_sections": 2,
                 "require_citations": true}}
    ]
  }
}
```

The final output is the validation verdict plus the report it checked. Every report citation carries its provenance: `W*` web results keep their URL, `P*` is the curated company profile, and `K*`/`R*` RAG chunks keep `filename`, `page_number`, `source_id` and `chunk_id` exactly as the RAG service returned them.

## The research agent

[app/agents/research_agent.py](app/agents/research_agent.py) is a compiled LangGraph `StateGraph`:

- **plan:** the LLM turns the topic and questions into up to 3 search queries.
- **retrieve:** runs approved tools only, through `ToolExecutor`: `company_lookup` (local reference data), `web_search`, and `rag_query` when `use_rag` is set.
- **analyze:** the LLM condenses the evidence into findings tagged with evidence IDs.
- **evaluate:** the LLM judges whether the context is sufficient, then **code** decides: stop if sufficient, if `AGENT_MAX_REFINEMENTS` is reached, if the tool budget is spent, or if the suggested query was already run.
- **refine:** queues the refined query for another retrieval round.

Limits enforced in code:
- `AGENT_MAX_REFINEMENTS` (default 2)
- `AGENT_MAX_TOOL_CALLS` per run (default 8). Rejected calls don't consume budget.
- LangGraph `recursion_limit` (default 25) as a backstop against routing bugs. The worker refuses to start if it's below the `5 + 4 × refinements` super-steps a full run needs.
- `AGENT_TIMEOUT_SECONDS` wall clock per attempt (default 150, which must fit within the activity's 180s timeout)
- caps on queries, findings (8), sources (15) and text lengths

Exceeding the recursion limit fails with a non-retryable `AgentLimitExceeded`. A timeout fails with a retryable `AgentTimeout`.

### Activity-level recovery vs. node-level checkpointing

The whole graph runs **inside one activity**. Temporal records the activity's *result*, not the agent's intermediate state:

- If the worker crashes, or an attempt fails retryably, the next attempt runs the graph **again from START**: plan, retrieve, and so on. LLM and search calls made by the failed attempt are made again (and billed again). That's why `agent.research` allows only 2 attempts.
- Temporal does **not** checkpoint individual LangGraph nodes. Heartbeats carry the current node name, which helps diagnosis and detects a dead worker within 15s, but they aren't used to resume.
- LangGraph's own node-level checkpointing would need a checkpointer (for example a Postgres saver) keyed by a stable thread ID such as the workflow and step ID. The agent would then resume from its last completed super-step on retry. That isn't enabled here: no checkpointer is configured and agent state is in memory only.
- The alternative is to model each node as its own Temporal activity, so that Temporal records each node's result. That's a workflow-level design change and isn't done in this module.

Once the activity completes, its output is durable in Temporal history like any other step, so later steps never re-run the agent.

## Integrations

**LLM (OpenAI async SDK).**
- The model names `LLM_MODEL` and `LLM_REPORT_MODEL` come from configuration.
- The key comes from the worker's environment.
- Each call has an explicit timeout (`LLM_TIMEOUT_SECONDS`, and 10s to connect) and an output-token cap.
- Responses use structured output: `response_format` is a strict Pydantic schema.
- **SDK retries are off (`max_retries=0`).** Temporal's retry policy is the only retry layer. With both enabled, one step could make 3 × 3 = 9 billed calls, and the SDK's backoff would eat into the activity timeout.
- Errors are mapped to stable types with an explicit retry decision. The upstream message is dropped, because OpenAI's 401 text contains a key fragment and 400 bodies can echo the prompt. The HTTP status and request ID are kept.

**Agentic RAG service.**
- `POST {RAG_SERVICE_URL}/query` with `{"question": ...}` and `Authorization: Bearer RAG_SERVICE_TOKEN`.
- The response is validated: unknown extra fields are ignored, and a missing or mistyped field is `RAGResponseInvalid`.
- The response is capped at 1 MB, and the answer and citations are truncated with `truncated: true`.
- An answer with no sources is an abstention (`abstained: true`).
- Redirects aren't followed, so the token never goes to another host.
- The worker refuses a plain-`http` URL with a token unless the host is loopback, and refuses URLs with embedded credentials.
- Tests use `httpx.MockTransport` against the service's documented contract, so the previous project doesn't need to be running.

**Web search.** Tavily is called at a fixed endpoint. A workflow supplies only the query text and a result count, which is capped by `SEARCH_MAX_RESULTS`. Result URLs are returned as data and never fetched.

**Approved tools.** Only three tools exist: `web_search`, `rag_query` and `company_lookup`. None accepts a URL. Nothing executes Python or shell commands, and nothing has unrestricted network access.

## Reliability and security

| Concern | How it's handled |
|---|---|
| Bounded retries | Attempts (2–3), backoff and timeouts are frozen into each step's snapshot |
| Non-retryable failures | Invalid input, payload too large, missing configuration, authentication, quota, bad request, refusal, response-schema mismatch, agent limit, tool not allowed. Each activity's list is frozen in the snapshot, so the classification holds even if an error is raised without `non_retryable=True` |
| Retryable failures | Timeouts, connection errors, 5xx, rate limits (with `Retry-After`, up to 60s, used as Temporal's next retry delay) |
| Secrets | `SecretStr` in worker settings only, read inside activities, never in payloads, never logged, never in error messages. Tests assert they're absent from history. Blank `KEY=` lines mean unset |
| Logs | Sizes, counts, model names and node names only; never prompt or response text |
| Prompt injection | Retrieved content is sent as a JSON document, with an instruction to treat it as untrusted data. Labels and citations are checked against the allowed sets in code |
| Side effects | `write_external` activities and tools are refused (see above) |
| Startup checks | The worker exits if credentials are missing for an enabled provider, the RAG URL is unsafe, a provider timeout doesn't fit its activity's timeout, or the recursion limit is too low |

### Payload limits and large artifacts

Every step input and output is a Temporal payload, so it's stored in event history and kept in workflow state until the run ends. Limits:
- execution input: 64 KB
- mapped step input: 128 KB
- AI step output: 32 KB
- a definition's mapping: 16 KB
- text fields have their own caps

Going over a limit fails fast with a non-retryable `PayloadTooLargeError`.

Large artifacts (documents, full LLM transcripts, embeddings, files) must not travel through the workflow. Store them in an external store (an object store, or a PostgreSQL table) from inside an activity, keyed by a deterministic ID such as `{execution_id}/{step_id}` so retries overwrite rather than duplicate. Return only that ID plus small metadata, and pass the ID to later steps with a mapping. No such store exists yet; current outputs are small by construction.

## Running Module 1.3

```bash
pip install -r requirements.txt        # adds openai, langgraph, httpx
cp .env.example .env                   # every provider defaults to mock
docker compose up -d --wait
alembic upgrade head                   # no new migrations in 1.3
temporal server start-dev --db-filename temporal-dev.db
python -m app.temporal.worker          # logs "AI providers: llm=mock ..." or exits on bad config
uvicorn app.api.main:app --host 127.0.0.1 --port 8000
```

To use real providers, set these in `.env` for the **worker** (the API never calls them):

| Variable | Default | Notes |
|---|---|---|
| `LLM_PROVIDER` | `mock` | `openai` requires `OPENAI_API_KEY` |
| `OPENAI_API_KEY` | (none) | |
| `LLM_MODEL` / `LLM_REPORT_MODEL` | `gpt-4.1-mini` / same | |
| `LLM_TIMEOUT_SECONDS` | 45 | at most 55 |
| `LLM_MAX_OUTPUT_TOKENS` | 1500 | |
| `RAG_PROVIDER` | `mock` | `http` calls the Agentic RAG service |
| `RAG_SERVICE_URL` | `http://localhost:8000` | https required off-loopback when a token is set. If the RAG service also uses port 8000, run one of the two on another port |
| `RAG_SERVICE_TOKEN` | (none) | |
| `RAG_TIMEOUT_SECONDS` | 30 | at most 40 |
| `SEARCH_PROVIDER` | `mock` | `tavily` requires `TAVILY_API_KEY` |
| `TAVILY_API_KEY` | (none) | |
| `SEARCH_TIMEOUT_SECONDS` | 10 | at most 15 |
| `SEARCH_MAX_RESULTS` | 5 | |
| `AGENT_MAX_REFINEMENTS` / `AGENT_MAX_TOOL_CALLS` / `AGENT_RECURSION_LIMIT` / `AGENT_TIMEOUT_SECONDS` | 2 / 8 / 25 / 150 | |

Restart the worker after changing these. Settings are read once per process.

## API walkthrough (AI workflow)

```bash
# What can a definition use?
curl -s localhost:8000/activities | jq '.items[] | {name, version, category, permissions}'

# Create the example workflow
jq '{name, definition}' examples/ai_research_workflow.json \
  | curl -s -X POST localhost:8000/workflows -H 'content-type: application/json' -d @-
WID=<id from the response>

# Execute with the example input
jq '{input: .example_input}' examples/ai_research_workflow.json \
  | curl -s -X POST localhost:8000/workflows/$WID/execute \
      -H 'content-type: application/json' -H 'Idempotency-Key: ai-demo-1' -d @-
EID=<execution_id from the response>

curl -s localhost:8000/executions/$EID/result | jq '.result.output | {valid, issues, citation_count}'
curl -s localhost:8000/executions/$EID/result | jq '.result.output.report.citations'
```

Things to try:
- **Static validation:** change `"$steps.research.findings"` to `"$steps.validate.report"` and re-post. You get `422` with `reference_not_executed`.
- **Input validation:** execute with `{"input": {"company": "Acme"}}`. You get `422 invalid_execution_input` listing the missing inputs.
- **Non-retryable auth failure:** set `LLM_PROVIDER=openai` with an invalid `OPENAI_API_KEY`. The worker starts (the key is present), and the `research` step fails after **one** attempt with `LLMAuthError`. The message has no key in it.
- **Retryable outage:** set `RAG_PROVIDER=http` with nothing listening at `RAG_SERVICE_URL`. The `knowledge` step makes 3 attempts with backoff, then the workflow fails with `RAGUnavailable` and keeps `research` in `completed_steps`.
- **Crash during the agent:** with real providers, `kill -9` the worker while `research` is running, then restart it. The attempt times out on its heartbeat (15s), and attempt 2 re-runs the graph from the start.

## Tests (Module 1.3)

`pytest` runs everything (286 tests). Paid providers are never called: a fixture in `conftest.py` forces every provider to `mock` regardless of `.env`.

| File | What it covers |
|---|---|
| `tests/test_mapping.py` | The resolver (references, list indexes, `$$` escape, determinism, no expression language) and static checks (missing and unknown fields, incompatible and nullable types, unknown steps and steps not yet executed) |
| `tests/test_registry_ai.py` | Registry completeness and bounds, error classification, version lookup, startup config checks and RAG URL rules, the example definition, snapshot contents and round-trip, 1.2 compatibility, invalid mapped definitions, the side-effect gate, declared-input validation, payload limits |
| `tests/test_integrations.py` | The real OpenAI SDK on a mock transport: structured output, `max_retries=0` (one request per attempt), each status mapped and sanitised, timeouts, refusals. The RAG client: auth header, citation fields preserved, abstention, every failure class, redirects not followed, truncation. Tavily: fixed endpoint, URL filtering, failure classes. Secrets kept out of reprs |
| `tests/test_agent.py` | Agent stop reasons (sufficient, max refinements, tool budget, repeated query), the recursion backstop, timeout, RAG provenance, disallowed tools, LLM failure propagation, output bounds, the exact minimum recursion limit, and the tool executor's allowlist, budget and side-effect refusal |
| `tests/test_ai_activities.py` | Each AI activity in `ActivityEnvironment`: outputs, label allowlist, citation construction, error conversion (including `Retry-After`), missing credentials, invalid input, payload limits, agent heartbeats naming nodes, agent limits, report validation |
| `tests/test_ai_workflow.py` | Real Temporal dev server: the full example workflow (with no secrets in history, and replaying deterministically), runtime mapping failure, retry policy by error type (auth/quota: 1 attempt; rate limit/unavailable: 3), RAG outage, recovery from a transient failure, mixing 1.2 steps with mapped steps |
| `tests/test_replay_compat.py` | A recorded **Module 1.2** history replays with the current workflow code |
| `tests/test_api_ai_workflows.py` | PostgreSQL + Temporal through the API: `GET /activities`, the example end to end, 422 for invalid mappings, declared-input validation, credential-like fields rejected |

## Limitations (Module 1.3)

- **No node-level checkpointing** for the agent. A retry re-runs the whole graph (see above).
- **Permissions are metadata only.** The API is still unauthenticated and loopback-only, so there's no per-user authorization of activities or tools.
- No external side effects yet (by design). There's also no artifact store, so large outputs are rejected rather than offloaded.
- Unpinned steps follow the latest activity version for *new* executions. Pin `version` to fix behaviour.
- Mock providers are deterministic stand-ins. They exercise the plumbing, not model quality.
- Steps still run sequentially. There's no parallel execution, branching or human approval yet.
- Static type checks are coarse (JSON shapes and model identity). Value constraints such as lengths are enforced by each activity at run time.

---

# Module 2.1: Failure Recovery and Fault Tolerance

Module 2.1 makes failure handling explicit and testable across dynamically configured workflows. Each failure is classified as retryable or not, and each step's retries and timeouts come from a named, versioned policy frozen into the execution snapshot. Long-running work heartbeats and resumes from persisted checkpoints. Side effects are deduplicated through a PostgreSQL ledger, and completed side effects are compensated in reverse order (Saga) when a later step fails or the execution is cancelled.

The API, the database schema of existing tables, and Module 1.2/1.3 definitions are unchanged. In-flight 1.2 and 1.3 executions replay against the new workflow code; this is tested against recorded histories.

## Architecture

```
 definition (+ optional per-step "compensation")
        │  POST /workflows ─► definitions.py: compensation must be registered
        ▼                     for the step's activity; compensations can't be steps
 build_snapshot  (snapshot_version 3, immutable, stored in PostgreSQL + history)
   per step:  activity type · retry policy id + values · timeout policy id + values
              (start_to_close, schedule_to_close, schedule_to_start, heartbeat)
              cancellation mode · no-effect error types · resolved compensation
        │
        ▼
 ┌──────────────────────── DynamicWorkflow (deterministic) ────────────────────────┐
 │ for step in steps:                                                              │
 │    execute_activity(step, **frozen options)  ── Temporal retries (only layer)   │
 │    ok           → if compensable: push (step, "completed")                      │
 │    failed       → if compensable and not provably effect-free:                  │
 │                   push (step, "ambiguous"); compensate; fail with details       │
 │    cancelled    → push (step, "ambiguous") if compensable; compensate; CANCELED │
 │ compensate: pop in reverse, each with its own bounded retry policy,             │
 │             continue past failures → COMPENSATED / PARTIALLY_ / COMPENSATION_FAILED│
 └─────────────────────────────────────────────────────────────────────────────────┘
        │ activities (worker)
        ▼
 heartbeat.py   periodic heartbeats that re-send the latest progress; cleanup on exit
 idempotency.py operation key = <workflow id>/<activity id>; ledger claim (row lock)
 PostgreSQL     operation_ledger · activity_checkpoints · saved_reports
 mock e-mail    idempotency keys · lookup · injected faults (lost acknowledgements)
```

| Concern | Files |
|---|---|
| Retry/timeout policies (named, versioned, validated) | [app/registry/policies.py](app/registry/policies.py) |
| Error catalog (classification) | [app/registry/errors.py](app/registry/errors.py), [app/integrations/errors.py](app/integrations/errors.py) |
| Registry (policies, compensation pairs, side-effect gate, self-validation) | [app/registry/activities.py](app/registry/activities.py) |
| Definition schema, compensation validation, snapshot v3 | [app/registry/definitions.py](app/registry/definitions.py), [app/workflows/dynamic_types.py](app/workflows/dynamic_types.py) |
| Workflow: frozen options, cancellation, Saga | [app/workflows/dynamic_workflow.py](app/workflows/dynamic_workflow.py) |
| Heartbeat utilities | [app/activities/heartbeat.py](app/activities/heartbeat.py) |
| Operation identity and ledger | [app/activities/idempotency.py](app/activities/idempotency.py), [app/activities/persistence.py](app/activities/persistence.py) |
| Checkpointed batch activity | [app/activities/batch.py](app/activities/batch.py) |
| DB side effect + compensation | [app/activities/records.py](app/activities/records.py) |
| External side effect (mock e-mail) + compensation | [app/activities/notify.py](app/activities/notify.py), [app/integrations/notify.py](app/integrations/notify.py) |
| Migration | [migrations/versions/20261211_7b1c2e9a4f05_failure_recovery_tables.py](migrations/versions/20261211_7b1c2e9a4f05_failure_recovery_tables.py) |
| Examples | [examples/saga_report_workflow.json](examples/saga_report_workflow.json), [examples/batch_summary_workflow.json](examples/batch_summary_workflow.json) |
| Manual crash experiment | [scripts/crash_recovery_demo.py](scripts/crash_recovery_demo.py) |

## Failure classification

Every error type an activity can raise is listed in the error catalog with a category and a retry decision. Registry entries build their frozen `non_retryable_error_types` from it, and the registry refuses to load if any entry freezes a retryable type. The frozen list is what Temporal enforces, so the classification holds even when an error is raised without `non_retryable=True`.

| Category | Retry | Examples |
|---|---|---|
| `transient` | yes, with backoff | `TransientServiceError` (connection reset, DB connection lost), `LLMUnavailable`, `RAGUnavailable`, HTTP 5xx |
| `timeout` | yes | `LLMTimeout`, `RAGTimeout`, `NotifyTimeout`, `AgentTimeout` |
| `rate_limited` | yes, honouring `Retry-After` (≤ 60s) as the next retry delay | `LLMRateLimited`, `RAGRateLimited`, `SearchRateLimited`, `NotifyRateLimited` (HTTP 429) |
| `quota_exhausted` | **no** | `LLMQuotaExceeded` (OpenAI 429 with code `insufficient_quota` / `billing_hard_limit_reached`), `RAGQuotaExceeded` (HTTP 402), `SearchQuotaExceeded` (Tavily 432/433) |
| `auth` | no | `LLMAuthError`, `RAGAuthError`, `NotifyAuthError` (401/403) |
| `invalid_input` | no | `InvalidStepInput`, `LLMRequestError` (400/404/422), `ToolInputInvalid` |
| `unsupported` | no | `UnsupportedOperation` (e.g. `NOTIFY_PROVIDER=disabled`), `ToolNotAllowed` |
| `config` | no | `IntegrationConfigError`, `InvalidConfigError` |
| `limit` | no | `PayloadTooLargeError`, `AgentLimitExceeded`, `ToolBudgetExceeded` |
| `ambiguous` | no: needs a human | `OperationOutcomeUnknown` |
| `conflict` | no | `IdempotencyConflict` (same operation identity, different request), `OperationCompensated` |

**Rate limit vs. exhausted quota.** Both usually arrive as HTTP 429 (or 402). A rate limit clears within seconds, so it is retried after the provider's `Retry-After`. An exhausted billing quota does not clear within a workflow's retry budget, so retrying only burns attempts and money; it fails at once.

**Unknown exceptions** (bugs) are not reclassified. Temporal retries them within the step's bounded policy. Network and database connectivity errors raised by Module 2.1 activities are converted to `TransientServiceError`.

**One retry layer.** Retries happen only in Temporal:
- The OpenAI SDK runs with `max_retries=0`.
- `httpx` clients never retry.
- LangGraph nodes have no `retry_policy` (a test asserts this).
- The agent's tool executor makes each tool call once.

Otherwise retries multiply across layers: 3 SDK retries × 3 Temporal attempts = 9 billed calls for one step.

## Retry and timeout policies

Policies are immutable values with an ID such as `provider@v1`. Changing one means publishing `@v2` and pointing activities at it. Running executions never change, because each snapshot freezes the concrete values, with the policy ID recorded for audit. On import the registry checks these invariants for every entry:
- 1–6 attempts, never unlimited
- `maximum_interval ≥ initial_interval` and ≤ 2 minutes
- `backoff ≥ 1`
- `heartbeat < start_to_close`
- `start_to_close ≤ schedule_to_close ≤ 30 minutes`, with room for at least one retry
- `schedule_to_start` positive

| Retry policy | Initial → max interval | Attempts | Used by |
|---|---|---|---|
| `standard@v1` | 1s → 10s | 3 | Module 1.2 steps, `tools.web_search` |
| `provider@v1` | 2s → 30s | 3 | `llm.summarize`, `llm.classify`, `llm.generate_report` |
| `rag@v1` | 2s → 20s | 3 | `rag.query` |
| `agent@v1` | 5s → 30s | 2 | `agent.research` (each attempt re-runs the graph) |
| `quick@v1` | 1s → 10s | 2 | `report.validate` |
| `resumable@v1` | 2s → 30s | 5 | `llm.summarize_batch` (retries resume from checkpoints) |
| `db-write@v1` | 1s → 15s | 5 | `records.save_report` |
| `side-effect@v1` | 2s → 30s | 4 | `notify.send_email` (each retry reconciles first) |
| `compensation@v1` | 1s → 30s | 6 | `records.delete_report`, `notify.send_correction` |

All backoff coefficients are 2.0. The v1 values of the first five policies are exactly the Module 1.2/1.3 values.

| Timeout policy | start-to-close | heartbeat | schedule-to-close | schedule-to-start |
|---|---|---|---|---|
| `simulated-research@v1` / `simulated-step@v1` | 30s / 15s | 5s | 120s / 60s | — |
| `llm@v1` / `llm-report@v1` | 60s / 90s | 10s | 240s / 330s | — |
| `agent@v1` | 180s | 15s | 420s | — |
| `rag@v1` / `search@v1` | 45s / 20s | 10s | 180s / 90s | — |
| `quick@v1` | 10s | — | 30s | — |
| `batch@v1` | 300s | 6s | 900s | — |
| `db-write@v1` | 15s | — | 90s | — |
| `notify@v1` | 30s | — | 150s | **120s** |
| `compensation@v1` | 30s | — | 300s | — |

`GET /activities` now also returns each activity's `timeouts` (with policy ID), `retry.policy`, `role`, `compensations`, `idempotency` and `mock_only`.

## Timeout semantics

- **start-to-close** bounds one attempt. When it expires the attempt fails with a timeout, and the attempt is retried.
- **schedule-to-close** bounds the step as a whole: every attempt and every backoff. When it expires the step fails, even with attempts left. It turns "N attempts" into a hard ceiling on how long one step can hold the workflow.
- **heartbeat** is the longest allowed gap between heartbeats. It detects a dead worker long before start-to-close (e.g. 6s instead of 300s for the batch).
- **schedule-to-start** bounds the time a task waits for a worker. It is **not retried**, so it is set only where a late start is useless. `notify.send_email` uses 120s, because a notification that sat in a queue for minutes is stale, and failing the step (then compensating) beats sending it late. A step that fails this way provably never ran, so it is not compensated.
- **Provider request timeouts sit below activity timeouts.** The worker refuses to start unless each provider timeout is at most the activity's start-to-close minus 5s: `LLM_TIMEOUT_SECONDS` (also plus `BATCH_ITEM_DELAY_SECONDS` for the batch), `RAG_TIMEOUT_SECONDS`, `SEARCH_TIMEOUT_SECONDS`, `NOTIFY_TIMEOUT_SECONDS` and `AGENT_TIMEOUT_SECONDS`. It also requires `LLM_TIMEOUT_SECONDS < AGENT_TIMEOUT_SECONDS`. The activity therefore always gets to classify and report a slow provider itself.
- **Agent bounds** are unchanged and still enforced in code: `AGENT_MAX_REFINEMENTS`, `AGENT_MAX_TOOL_CALLS`, the LangGraph `recursion_limit`, and a wall clock per attempt.

> **A timeout does not terminate anything.** When an attempt times out, Temporal stops *waiting* for it and may start the next attempt. The timed-out attempt keeps running in its worker until it notices on its own: it learns of cancellation only through a heartbeat, and a non-heartbeating activity never does. An HTTP request it already sent, an e-mail a provider already accepted, or a database transaction already committed are not undone. This is why every side-effecting activity is idempotent. `test_heartbeat_timeout_resumes_from_details_while_zombie_runs` demonstrates the "zombie": attempt 1 is still running when attempt 2 finishes.

## Cancellation

- Cancelling an execution (`temporal workflow cancel --workflow-id ...`, or from the UI) cancels the step that is running.
- For steps that heartbeat, and for **every step of a Saga** (a definition that declares any compensation), the snapshot freezes `WAIT_CANCELLATION_COMPLETED`. The workflow waits for the activity's final outcome, so compensation starts only after the step has really stopped. A Saga step that doesn't heartbeat can't be interrupted, so the workflow waits for it to finish (bounded by its timeouts). Without this, a correction e-mail could be sent before the e-mail it corrects.
- If a waited-on step *completes* after the cancel request (it never saw the request, or finished first), the step is recorded as completed, its compensation runs with outcome `completed`, and the execution still ends `CANCELED`. Before this fix the SDK returned the result and the workflow went on to the next step, silently dropping the cancellation. Histories recorded before the fix keep the old behaviour on replay (patch `cancel-after-step-completion`).
- Activities cancel cooperatively. The heartbeat loop delivers the request, a `CancelledError` surfaces at the next `await`, `finally` blocks run, and the background heartbeat task is cancelled and awaited (`heartbeating()` guarantees this).
- Outside a Saga, steps that don't heartbeat can't be interrupted. The workflow then stops waiting (`TRY_CANCEL`), and the activity finishes or times out on its own.
- Snapshots that declare compensations run them on cancellation, in reverse order, before the execution ends as `CANCELED`. The outcome is available from the `compensation` workflow query: `temporal workflow query --workflow-id <id> --type compensation`.
- Pre-2.1 snapshots keep their old cancellation behaviour unchanged.

## Heartbeats and crash recovery

`app/activities/heartbeat.py` provides:
- `heartbeating(interval, *details)`: an async context manager that heartbeats in the background, every third of the heartbeat timeout by default. Each beat re-sends the *latest* details, because a bare `activity.heartbeat()` replaces the recorded progress with nothing. The background task is cancelled and awaited on success, error or cancellation. The Module 1.3 `keep_alive` now uses it, which also fixed a bug: keep-alive beats were wiping the agent's node-name details.
- `Heartbeater.update(*details)` records new progress and sends it at once.
- `recorded_progress(Model)` reads `activity.info().heartbeat_details` on a retry and validates it. If nothing was recorded, or the details are malformed, it returns `None` and the caller starts from durable state.

**`llm.summarize_batch` (checkpointed resume):**
1. It writes each document's summary to `activity_checkpoints` (keyed by operation identity plus a hash of the input, and item index) **before** the heartbeat that reports the item done. Recorded progress therefore never runs ahead of stored results.
2. The input hash means a re-run of the same step with *different* documents (for example after a workflow reset, when an upstream LLM step produced other text) never reuses old summaries. Each resumed item's stored ID must also match the input. A retry reads the recorded `next_index`, loads the checkpoints below it, and continues. It trusts only a contiguous prefix that is actually stored. If the details point past a missing checkpoint, it restarts at the gap.
3. Recorded progress can **lag** the checkpoints: the SDK sends heartbeats at most every 0.8 × the heartbeat timeout, and a crash can land between a write and the next send. Items after the recorded index are then processed again (their LLM call is repeated: at-least-once), but the checkpoint insert is `ON CONFLICT DO NOTHING`, so the output keeps the first stored result.

**What heartbeat details do not do:**
- They do **not** restore LangGraph state. `agent.research` heartbeats name the current node for diagnosis only, and a retried agent still runs its graph from the start (see Module 1.3, "Activity-level recovery vs. node-level checkpointing").
- They are not a state store. Keep them small: the batch records `{"next_index", "total"}`, and the results live in PostgreSQL.

## Idempotency

**Operation identity.** `operation_key()` is `<workflow id>/<activity id>`:
- The workflow ID is `dynamic-execution-<execution id>`.
- DynamicWorkflow uses the step ID as the activity ID, and `compensate:<step id>` for a compensation. Step IDs can't contain `:`, so the two never collide. (The original `compensate-<step id>` collided with a step actually named `compensate-save`; executions that compensated before the fix keep the old ID on replay, patch `compensation-activity-id-colon`.)
- The key is identical on every retry of the same step and differs for every other step or execution.
- It ignores the attempt number and run ID. A reset run with a *changed* request hits `IdempotencyConflict` instead of silently doing something different.

**Ledger** (`operation_ledger`, primary key `operation_key`):
- `claim()` inserts the row if missing (`ON CONFLICT DO NOTHING`), then locks it (`SELECT … FOR UPDATE`).
- Concurrent attempts of one operation therefore serialise. That includes a timed-out zombie and its retry.
- Status is one of `pending`, `succeeded`, `failed`, `unknown` or `compensated`.

| Kind of side effect | Guarantee | How |
|---|---|---|
| Own database (`records.save_report`) | **Effectively once.** A retry, a concurrent attempt or a crash at any point never duplicates the row or leaves it without its ledger entry | The `saved_reports` row and the ledger row are written in **one transaction**. The row ID derives from the operation key, and `saved_reports.operation_key` is also `UNIQUE` |
| External (`notify.send_email`, mock provider) | **At-least-once attempts, deduplicated by the provider; never a silent duplicate.** Not exactly-once | 1. commit `pending` (intent) before calling<br>2. send with a provider **idempotency key** derived from the operation key<br>3. record `succeeded` or `failed` after<br>4. a retry that finds `pending` **reconciles**: it asks the provider (`lookup`) whether the message was accepted<br>5. if the provider supports neither lookups nor keys, the row becomes `unknown` and the step fails with non-retryable `OperationOutcomeUnknown` for an operator |
| Checkpoints (`llm.summarize_batch`) | Results stored once per item; work may repeat | `ON CONFLICT DO NOTHING` on `(operation_key, item_index)` |

**Acknowledgement loss** (the provider accepted the message but the worker saw a timeout or crashed) is the case where exactly-once delivery is impossible without provider support. The tests cover all three provider capability levels:
- lookup available: reconciled, nothing resent
- idempotency keys only: resent with the same key, deduplicated by the provider
- neither: escalated as `unknown`, never resent

**Real e-mail is never sent.** `NOTIFY_PROVIDER` accepts only `mock` or `disabled`, and there is no SMTP or HTTP implementation. The definition gate still refuses `write_external` activities unless they use a provider idempotency key **and** are mock-only. Every other external write stays disabled.

## Compensation (Saga)

A step may name a compensation, which must be registered for its activity:

```json
{"id": "save", "activity": "records.save_report",
 "input": {"title": "$input.title", "body": "$steps.summary.summary"},
 "compensation": {"activity": "records.delete_report"}}
```

Validation (`422 invalid_workflow_definition`) rejects these cases:
- `unknown_compensation`
- `compensation_not_registered`: a compensation not paired with this activity in the registry
- `compensation_only_activity`: a compensation used as a normal step

| Forward activity | Registered compensation | What it does |
|---|---|---|
| `records.save_report` | `records.delete_report` | Deletes the row (`undone`) or reports `nothing_to_undo` |
| `notify.send_email` | `notify.send_correction` | E-mail can't be unsent: it sends a correcting "please disregard" message (`corrected`) if the provider accepted the original, otherwise `nothing_to_undo` |

**How the workflow tracks compensation (deterministically, from history alone):**
- A step that **completed** is pushed as `completed`.
- A step that **failed** is pushed as `ambiguous`, because it may have taken effect before failing, unless its failure proves it had no effect. That proof is either a schedule-to-start timeout (it never ran) or one of the registry's no-effect errors (`InvalidStepInput`, config errors, `UnsupportedOperation`, `IdempotencyConflict`, `OperationCompensated`).
- A step that was **cancelled** is pushed as `ambiguous`.
- Each compensation receives `{forward_step_id, forward_activity, forward_activity_type, forward_outcome}` and finds what to undo through the forward operation's ledger key. The forward output isn't copied into history again.
- Compensations run **in reverse order**, each once, with its own bounded retry policy (`compensation@v1`: 6 attempts). A failed compensation does not stop the others.

**Ambiguous forward steps and zombies.** A compensation first marks the forward operation `compensated` in the ledger, creating a tombstone if the forward step never claimed its key. A late attempt of the forward step is then refused with `OperationCompensated`, so it can't re-create what was just undone.

**Outcome reporting.** The workflow still fails with `StepFailedError` (or `InputMappingError`), with the **original message unchanged**. `GET /executions/{id}/result` returns:

```json
"error": {"type": "StepFailedError",
  "message": "Step 'final' (llm.classify) failed: provider rejected the credentials",
  "details": {"failed_step": "final", "completed_steps": [...],
    "original_error": {"type": "LLMAuthError", "message": "..."},
    "compensation": {"status": "COMPENSATED",
      "steps": [{"step_id": "notify", "activity": "notify.send_correction",
                 "forward_outcome": "completed", "status": "COMPENSATED",
                 "result": {"action": "corrected", ...}},
                {"step_id": "save", ...}]}}}
```

The `compensation.status` field reports one of these outcomes:
- `COMPENSATED`: every compensation succeeded
- `PARTIALLY_COMPENSATED`: some succeeded and some failed; failed entries carry `error.type` and `error.message`
- `COMPENSATION_FAILED`: every compensation failed
- `NOTHING_TO_COMPENSATE`: no compensable step had taken effect

**Saga limitations:**
- Compensation is a semantic undo, not a rollback. Between the forward step and its compensation, other systems can observe the effect: the report row existed, and the recipient read the e-mail.
- A compensation that exhausts its retries is reported, not retried forever. The leftover effect (e.g. `PARTIALLY_COMPENSATED` with an e-mail that couldn't be corrected) needs an operator, guided by the ledger.
- Only activities with a registered compensation can be compensated. Read-only steps (LLM, RAG, search, agent) need none.
- A zombie forward attempt that passed its ledger check *before* the compensation ran can still complete an external call. The ledger stops new attempts, not one already in flight at the provider.
- Compensation of a cancelled execution runs only for snapshots with compensations. Steps run sequentially, so there is no parallel compensation.

## Dynamic workflow integration and compatibility

- `build_snapshot` writes **snapshot version 3**. Each step gains `schedule_to_close_seconds`, `schedule_to_start_seconds`, `cancellation`, `retry_policy_id`, `timeout_policy_id`, `side_effects`, `no_effect_error_types` and `compensation`. All of them have defaults that mean "Module 1.3 behaviour".
- The workflow passes the new `execute_activity` options **only when the snapshot carries them**, and enters the Saga path **only when a snapshot declares a compensation**. No 1.2 or 1.3 snapshot can do either, so their commands are identical and no `workflow.patched` marker is needed.
- `tests/test_replay_compat.py` replays a recorded 1.2 history plus two histories recorded from the **1.3 code before these changes**: a completed AI workflow and a retry-exhausted failure. All replay without non-determinism errors.
- Workflow code reads nothing but its input: no database, registry, settings or clock. Compensation bookkeeping is a pure function of history, and a compensated failure's history replays deterministically (tested).
- **Deploy order:** run the migration first; it is additive. Then replace **all** workers, then the API. Don't run 1.3 and 2.1 workers on the same task queue while version 3 executions exist:
  - The SDK **silently ignores unknown dataclass fields**. A 1.3 worker would run a version 3 snapshot *without* its compensations and new timeouts. If that history were later replayed on a 2.1 worker, the two could diverge (a non-determinism error).
  - A 1.3 worker that polls a task for a new activity type (`records.*`, `notify.*`, `llm.summarize_batch`) fails it as not registered, which uses up one of the task's attempts.
  - To run both versions side by side, give 2.1 its own task queue (`TEMPORAL_TASK_QUEUE`) or use Temporal worker versioning. Replaying old histories on new workers is safe and tested; the reverse direction is not.

## Running Module 2.1

```bash
alembic upgrade head          # adds operation_ledger, activity_checkpoints, saved_reports
python -m app.temporal.worker # logs "... notify=mock (mock only)"; needs DATABASE_URL for 2.1 activities
```

| Variable (worker) | Default | Notes |
|---|---|---|
| `NOTIFY_PROVIDER` | `mock` | `mock` or `disabled`. No real provider exists |
| `NOTIFY_TIMEOUT_SECONDS` | 10 | at most 25 |
| `BATCH_ITEM_DELAY_SECONDS` | 0 | 0–10; simulated per-document work for the crash experiment |

Try the Saga example through the API:

```bash
jq '{name, definition}' examples/saga_report_workflow.json \
  | curl -s -X POST localhost:8000/workflows -H 'content-type: application/json' -d @-
WID=<id>
# Success: summary stored, one (mock) e-mail
jq '{input: .example_input}' examples/saga_report_workflow.json \
  | curl -s -X POST localhost:8000/workflows/$WID/execute -H 'content-type: application/json' -d @-
# Failure: the bad address fails "notify" (no effect), so only "save" is compensated
jq '{input: .failing_input}' examples/saga_report_workflow.json \
  | curl -s -X POST localhost:8000/workflows/$WID/execute -H 'content-type: application/json' -d @-
curl -s localhost:8000/executions/$EID/result | jq '.error.details.compensation'
```

## Manual crash-recovery experiment

This experiment kills a worker for real, partway through a long activity, and watches the retry resume from the last recorded progress.

1. Start PostgreSQL (`docker compose up -d --wait`), run `alembic upgrade head`, and start the Temporal dev server.
2. Start a worker with slow simulated items:
   ```bash
   BATCH_ITEM_DELAY_SECONDS=1 python -m app.temporal.worker
   ```
3. In another terminal, start and watch the batch (12 documents):
   ```bash
   python -m scripts.crash_recovery_demo
   ```
   It prints the attempt the server is running and the progress the server has *recorded*:
   ```
   attempt 1 (PENDING_ACTIVITY_STATE_STARTED): recorded progress 0/12
   attempt 1 (PENDING_ACTIVITY_STATE_STARTED): recorded progress 4/12
   ```
4. Once the recorded progress is above 0, **kill the worker hard**: `kill -9 $(pgrep -f app.temporal.worker)`. Ctrl-C won't do, because it drains gracefully.
5. Within about 6s (the batch's heartbeat timeout), the server times out attempt 1 and schedules attempt 2: `attempt 2 (PENDING_ACTIVITY_STATE_SCHEDULED): recorded progress 4/12`.
6. Restart the worker (same command). It logs `llm.summarize_batch attempt 2: resuming at 4/12`, and the demo ends with:
   ```
   Completed: 12 summaries; the final attempt resumed at item 4 and processed 8.
   ```
7. Inspect it:
   - `temporal workflow show --workflow-id <id>`: the second `ActivityTaskStarted` has `attempt: 2` and a `lastFailure` with a heartbeat timeout.
   - `SELECT item_index FROM activity_checkpoints WHERE operation_key LIKE '<id>/%'` lists the stored items.

If you kill the worker before any progress is recorded, attempt 2 resumes at 0. Items that had been checkpointed are then recomputed, but their stored results are kept. That is the documented lag between checkpoints and throttled heartbeats. This experiment was run as written during development, with the output shown above. `tests/test_crash_recovery.py` automates it with a real SIGKILL of a worker subprocess.

## Tests (Module 2.1)

```bash
docker compose up -d --wait      # PostgreSQL (DB tests skip without it)
pytest -q                        # everything: 399 tests, ~60s
pytest -q tests/test_failure_policies.py tests/test_heartbeat.py        # unit, no services
pytest -q tests/test_idempotency.py                                     # PostgreSQL
pytest -q tests/test_failure_recovery_workflow.py tests/test_crash_recovery.py \
          tests/test_api_failure_recovery.py tests/test_replay_compat.py # Temporal (+ PostgreSQL)
```

Paid APIs and external side effects are mocked in every test: conftest forces mock providers and resets the mock e-mail provider for each test.

| File | Covers |
|---|---|
| `test_failure_policies.py` | Policy invariants and bounds, v1 values equal 1.3 values, the error catalog (every frozen error is non-retryable; transient, timeout and rate-limit types are never frozen; rate limit ≠ quota for every provider), RAG 402/429 mapping, DB/network errors → `TransientServiceError`, no LangGraph node retries, OpenAI `max_retries=0`, provider timeouts that must fit, compensation validation, snapshot v3 contents and JSONB round-trip, no-effect detection, 1.2/1.3 snapshots producing unchanged activity options, and a regression test for serialisable validation-error details |
| `test_heartbeat.py` | Periodic beats re-send the latest details; background task cleaned up on success, error and **cancellation**; default interval; `recorded_progress` parsing |
| `test_idempotency.py` | **Duplicate DB operations** (sequential and concurrent), atomic rollback of side effect + ledger, request conflict, compensation idempotency, zombie forward refused after compensation, DB outage → transient; **acknowledgement loss** with lookup, with keys only, and with neither (→ `unknown`); definite rejection, rate limit (`Retry-After`), disabled provider, header-injection address rejected before any effect; correction sent once; batch persists before reporting, resumes from heartbeat details, never trusts progress past missing checkpoints |
| `test_failure_recovery_workflow.py` | **Transient failures then success**, **permanent failure not retried**, **retry exhaustion** (then ambiguous compensation), **start-to-close timeout**, **heartbeat timeout** with resume from details while the zombie attempt still runs, schedule-to-close budget, schedule-to-start with no worker, **successful compensation** in reverse order (DB + mock e-mail + query), **partial** and **failed compensation** with the original failure preserved, unknowable external outcome escalated, no compensation for provably effect-free failures, lost acknowledgement sends once, **cancellation** with heartbeat cleanup and compensation, deterministic replay of a compensated history |
| `test_crash_recovery.py` | **Worker crash recovery**: SIGKILL a worker subprocess mid-batch; attempt 2 resumes from recorded progress, reprocesses only the rest, and history shows a heartbeat timeout |
| `test_api_failure_recovery.py` | `GET /activities` policy and compensation metadata, compensation stored as posted, 422 for unregistered compensations, the Saga example end to end (success and compensated failure) through the API |
| `test_replay_compat.py` | **Existing workflow compatibility**: 1.2 and two 1.3 recorded histories replay; 1.3 snapshots load without Saga settings. Since Module 2.2 also three 2.1 histories |

## Limitations (Module 2.1)

- **No exactly-once external execution.** External effects are at-least-once attempts, made safe by provider idempotency keys and reconciliation. Without provider support, an ambiguous outcome goes to an operator (`unknown`), and there is no tooling yet to resolve ledger rows besides SQL.
- The e-mail provider is an in-memory mock. Its "provider database" lives in the worker process, so e-mail crash experiments across processes aren't meaningful (the batch experiment is).
- Checkpoints and ledger rows are never cleaned up. A retention job is not implemented.
- Heartbeat-based resume exists only for `llm.summarize_batch`. The research agent still restarts its graph on retry (no LangGraph checkpointer).
- Definitions cannot override retry or timeout policies per step. They come from the registry version.
- Ledger keys ignore the run ID. A Temporal reset that re-runs a completed side-effect step returns the recorded result instead of performing it again.
- Parallel execution, conditional branching, human approval and a frontend are out of scope for this module.

---

# Module 2.2: Advanced Workflow Orchestration

Module 2.2 adds **graph workflows**. A definition can now be a DAG of `nodes` with explicit dependencies, declarative conditions, branch joins and versioned child workflows. A new `GraphWorkflow` schedules it inside Temporal, deterministically, running independent nodes concurrently and starting each node as soon as its own dependencies are done.

Sequential `steps` definitions are unchanged. They are stored, validated and executed exactly as before (on `DynamicWorkflow`), and the API accepts either kind.

## Architecture

```
                 POST /workflows (X-Owner)            POST /workflows/{id}/execute
                 POST /workflows/validate                       │
                          │                                     ▼
 ┌────────────────────────▼─────────────────────────────────────────────────────────┐
 │ API (FastAPI)                                                                    │
 │  parse_definition ── "steps" ──▶ resolve_definition / build_snapshot   (1.2–2.1) │
 │        └──────────── "nodes" ──▶ compile_graph  (app/registry/graph.py)          │
 │             • structure: ids, depends_on, Kahn topological sort, cycles          │
 │             • registry: activities, versions, side effects, compensations        │
 │             • capabilities: server policy ∩ declared; children may not escalate  │
 │             • mappings + conditions: types, upstream-only, may-be-skipped        │
 │             • children: load_children (DB, one query per level) → owner/shared,  │
 │               recursion, depth ≤ 3, child compiled and EMBEDDED in the snapshot  │
 │             • routing: activity pool → task queue, frozen per node               │
 │  ExecutionRecord.definition_snapshot = GraphSnapshot (kind "graph", v4)          │
 └────────────────────────┬─────────────────────────────────────────────────────────┘
                          │ start_workflow(GraphWorkflow, snapshot, input)
                          ▼
 ┌──────────────────────────────── Temporal ────────────────────────────────────────┐
 │ orchestration queue (TEMPORAL_TASK_QUEUE)                                        │
 │   GraphWorkflow ── scheduler loop ──┬─ activity tasks ──▶ llm queue  ──▶ LLM pool  │
 │   (no I/O, no clock, no DB)         ├─ activity tasks ──▶ data queue ──▶ data pool │
 │                                     └─ child workflows (GraphWorkflow /          │
 │                                        DynamicWorkflow), id = <parent>/<node>    │
 │   queries: graph (node states), compensation                                     │
 └──────────────────────────────────────────────────────────────────────────────────┘
                          │
 GET /executions/{id}/nodes ── running: `graph` query ── closed: result / failure details
```

| File | Role |
|---|---|
| `app/registry/graph.py` | Graph schema (`GraphDefinition`, `GraphNode`, `ChildWorkflowRef`), `AnyDefinition` (steps or graph), validation and compilation to a `GraphSnapshot`, `describe_plan` |
| `app/workflows/graph_types.py` | The snapshot contract (`GraphSnapshot`, `NodeSnapshot`, `ChildSnapshot`, `NodeState`, `GraphWorkflowResult`), states and limits |
| `app/workflows/graph_workflow.py` | `GraphWorkflow`: the scheduler |
| `app/workflows/conditions.py` | Declarative condition grammar, structural checks and evaluation (pure) |
| `app/workflows/graph_mapping.py` | Graph input mapping: the step mapping syntax plus `$coalesce` (pure) |
| `app/registry/routing.py` | Worker pools, `CATEGORY_POOL`, queue configuration and validation |
| `app/services/workflow_service.py` | `load_children`, `compile_graph_definition`, `validate_any`, ownership on create |
| `app/services/execution_service.py` | Starts `GraphWorkflow` for graph snapshots; `get_nodes` |
| `app/temporal/worker.py` | `--pools` (orchestration, llm, data) |
| `migrations/versions/20261214_c4e8a1d2b6f3_workflow_ownership.py` | `workflows.owner`, `workflows.shared` |

## Graph definitions

```json
{
  "inputs": {"company": {"type": "string"}, "question": {"type": "string"}},
  "max_concurrency": 3,
  "failure_policy": "fail_fast",
  "capabilities": ["llm:invoke", "network:rag_service", "network:web_search"],
  "nodes": [
    {"id": "web", "activity": "tools.web_search", "input": {"query": "$input.company"}},
    {"id": "kb",  "activity": "rag.query",        "input": {"question": "$input.question"}},
    {"id": "summary", "activity": "llm.summarize", "depends_on": ["web"],
     "input": {"text": "$steps.web.results.0.snippet"}},
    {"id": "report", "activity": "llm.generate_report", "depends_on": ["kb", "summary"],
     "input": {"topic": "$input.company", "analysis": "$steps.summary.summary",
               "rag_answer": "$steps.kb.answer"}}
  ],
  "output": "report"
}
```

| Field | Meaning |
|---|---|
| `nodes[].id` | Unique, `^[a-z][a-z0-9_-]{0,62}$` |
| `nodes[].activity` / `version` | A registered activity (optionally pinned), **or** |
| `nodes[].workflow` | `{"name", "version", "parent_close_policy": "terminate"\|"request_cancel", "execution_timeout_seconds"}`: an existing workflow version run as a child |
| `nodes[].depends_on` | Explicit edges (≤ 20). No dependencies = a root |
| `nodes[].join` | `all` (default) or `any` (≥ 2 dependencies). See [joins](#branches-skipping-and-joins) |
| `nodes[].when` | A [declarative condition](#conditions); false → the node is skipped |
| `nodes[].input` | Mapping: `$input.x`, `$steps.<node>.path`, JSON literals, or `{"$coalesce": [refs]}` |
| `nodes[].compensation` | A registered compensation (Module 2.1); activity nodes only |
| `max_concurrency` | 1–10 (default 4): nodes (activities or children) running at once |
| `failure_policy` | `fail_fast` (default) or `finish_independent` |
| `output` | The node whose output is the workflow output. Default: an object of every completed sink node's output, by node ID |
| `capabilities` | Optional allowlist of permissions this workflow may use |

Limits: 50 nodes per graph, 200 including every nested child, nesting depth 3, condition depth 5 with at most 20 comparisons.

## Validation before submission

`POST /workflows` and `POST /workflows/validate` compile the graph completely; nothing invalid reaches Temporal. When an execution starts, the API compiles it **again** (children are re-read), so a child that has since become invalid, or a capability policy that changed, stops the start with a 422 instead of failing at run time. Error codes:

| Check | Codes |
|---|---|
| Structure | `duplicate_node_id`, `missing_dependency`, `self_dependency`, `duplicate_dependency`, `circular_dependency` (the cycle is named: `a -> c -> b -> a`), `invalid_join`, `unknown_output_node` |
| Activities | `unknown_activity`, `unknown_activity_version`, `side_effects_disabled`, `compensation_only_activity`, `unknown_compensation`, `compensation_not_registered` |
| Capabilities | `unknown_capability`, `capability_not_allowed` (server policy, `WORKFLOW_ALLOWED_CAPABILITIES`), `capability_not_declared`, `child_capability_escalation` |
| Mappings | `invalid_reference`, `unknown_step`, `reference_not_upstream`, `reference_may_be_skipped`, `invalid_coalesce`, `invalid_path`, `incompatible_type`, `missing_input_field`, `unknown_input_field`, `invalid_literal`, `undeclared_inputs` |
| Conditions | `invalid_condition`, `invalid_condition_reference`, `condition_type_mismatch` |
| Children | `unknown_child_workflow`, `child_not_accessible`, `recursive_child_workflow`, `nesting_too_deep`, `invalid_child_workflow` |
| Limits | Pydantic limits (422 `request_validation_failed`), `too_many_nodes_total` |

**Reachability.** A plain reference must name a node that has *always* completed when the referencing node runs: an ancestor that cannot have been skipped, or one whose skip would skip this node too (a dependency under `join: all`). Anything else is `reference_may_be_skipped`. After a branch join, use `$coalesce`, which takes the first reference that has a value.

## Scheduling algorithm

```
 PENDING ──deps terminal──▶ settle ──skip──▶ SKIPPED (condition_false | upstream_skipped | upstream_failed | aborted)
                              │
                              └──▶ READY ──slot free──▶ RUNNING ──▶ COMPLETED | FAILED | CANCELLED
```

`GraphWorkflow.run` loops:

1. **Settle.** In topological order, every `PENDING` node whose dependencies are all terminal is either skipped or made `READY`. Its condition, if any, is evaluated here against the recorded outputs. Skips cascade in the same pass, because dependents come later in the order.
2. **Launch.** `READY` nodes start in topological order while fewer than `max_concurrency` are `RUNNING`. Each runs as its own asyncio task: an activity with the options frozen in its snapshot (timeouts, retry policy, cancellation mode, task queue), or a child workflow.
3. **Wait** (`workflow.wait_condition`) until at least one node finishes, record its outcome in completion order, and repeat.

This is **completion-driven**: a node starts the moment its own dependencies finish, not when a whole "level" finishes. In `test_scheduling_is_completion_driven`, a node depending on a fast node starts while a slow, unrelated node is still running.

**Determinism.** The loop reads only the snapshot, the execution input and recorded results. Completions are processed in the order Temporal delivers them (the same on replay), ties are broken by topological order, conditions and mappings are pure functions, and `started_seq` / `finished_seq` counters replace clock reads. The topological order itself is computed once, at compile time, with Kahn's algorithm (ties broken by definition order), and frozen in the snapshot.

## Conditions

A condition is JSON data, never code. There's no `eval`, no templates and no user-supplied code.

```json
{"any": [
  {"ref": "$steps.kb.abstained", "op": "eq", "value": true},
  {"ref": "$steps.kb.citations", "op": "empty"}
]}
```

- **Combinators:** `all`, `any`, `not`.
- **Comparisons:** `eq`, `ne`, `gt`, `gte`, `lt`, `lte` (numbers with numbers, strings with strings), `in` and `not_in` (a literal list), `contains` (substring or list element), `exists`, `empty`, `not_empty`.
- **Missing values:** a reference with no value (a skipped node, a missing field, an index out of range) makes every comparison false, `exists` false and `empty` false. Type mismatches are false, and booleans never equal numbers.
- **AI routing:** decisions that need a model, such as "is this complaint negative?", run in a registered activity (`llm.classify`). The condition reads its recorded output, so a replay always picks the same branch.

## Branches, skipping and joins

- `join: all` (default): run when every dependency completed. If any dependency was skipped, skip too (`upstream_skipped`). This is how a branch's whole subtree is skipped.
- `join: any`: wait until every dependency has settled, then run if at least one completed; skip only if all were skipped. Use it to merge the branches of a condition, together with `$coalesce`:

```json
{"id": "answer", "activity": "llm.summarize", "depends_on": ["from_kb", "from_web"], "join": "any",
 "input": {"text": {"$coalesce": ["$steps.from_kb.summary", "$steps.from_web.summary"]}}}
```

- A failed or cancelled dependency always skips its dependents (`upstream_failed`), whatever the join.

## Failures, cancellation, retries and compensation

- **Retries and timeouts** are Temporal's, per activity, from the registry policies frozen in the snapshot (Module 2.1). The scheduler never retries a node itself, and nothing retries on top of Temporal.
- **`fail_fast`** (default): the first failure stops the graph. Running nodes are cancelled. Heartbeating nodes, and every node of a Saga graph, are awaited until they have really stopped; `test_fail_fast_cancels_running_and_skips_pending` checks the activity saw the cancellation. Pending nodes are skipped (`aborted`).
- **`finish_independent`**: the failed node's dependents are skipped (`upstream_failed`), and branches that don't depend on it run to completion. The execution still fails at the end.
- **Either policy:** the workflow fails with `NodeFailedError`, with the message of the first failed node. `details` holds `failed_nodes`, every node's state, `completed_outputs`, `original_error` (type and message) and, for Saga graphs, `compensation`.
- **Compensation:** completed nodes with a compensation are undone in **reverse completion order**. A node that failed or was cancelled while it may have had an effect is compensated as `ambiguous`, as in Module 2.1. Compensations run one at a time, each with its own bounded retry policy.
- **Workflow cancellation:** running nodes are cancelled and awaited, pending nodes skipped, compensations run, and the execution ends `CANCELED`.
- **Input mapping failure:** if a node's mapping can't be resolved (for example an index past the end of a list), the node fails with `InputMappingError`. No activity is started, so there is nothing to compensate.
- **Child failure:** a failed child fails its node with the child's own error type (for example `StepFailedError`). The child compensates its own steps.

## Child workflows

- A node may run any stored workflow version (steps or graph) as a Temporal-native child workflow. `workflow.version` is required: versions are immutable, so the child cannot change under the parent.
- The child's **resolved snapshot is embedded** in the parent's snapshot when the execution starts. The child never reads the database, and a later version of the child changes nothing for running parents.
- **Stable identity:** the child's workflow ID is `<parent workflow id>/<node id>`. Its activities' idempotency keys are therefore stable too (`<child id>/<activity id>`).
- **Ownership:** a parent may reference only workflows with the same `owner`, or ones created with `"shared": true`. `owner` comes from the `X-Owner` header on `POST /workflows` (default `local`). This is an ownership check, **not authentication**: the API has none yet and accepts loopback clients only.
- **Recursion:** a workflow name may appear only once in a chain (`parent -> child -> parent` is rejected at any version).
- **Limits:** nesting depth 3, and 200 nodes including all children.
- **Capabilities:** a child may not need a permission its parent may not use.
- **Parent-close policy:** `terminate` (default) or `request_cancel`. `abandon` isn't offered, because an orphaned child would outlive its parent's compensation. The child also has an execution timeout (default 1800s, at most 7200s).
- **Cancellation** of the parent is propagated with `WAIT_CANCELLATION_COMPLETED`: the parent waits for the child to finish cancelling (and compensating) before it compensates itself.

## Worker pools and task routing

| Pool | Task queue | Runs |
|---|---|---|
| `orchestration` | `TEMPORAL_TASK_QUEUE` | `ResearchWorkflow`, `DynamicWorkflow`, `GraphWorkflow`, the Module 1.1 activities |
| `llm` | `TEMPORAL_LLM_TASK_QUEUE` | LLM and agent activities (`llm.*`, `agent.research`) |
| `data` | `TEMPORAL_DATA_TASK_QUEUE` | `rag.query`, `tools.web_search`, `records.*`, `notify.*`, `report.validate`, simulated steps |

- **Queues, not a broker:** routing uses only Temporal task queues.
- **Pool assignment:** an activity's pool comes from its registry category (`CATEGORY_POOL`). A definition cannot choose a queue.
- **Frozen at start:** the API resolves each activity's queue when it builds the snapshot and freezes it per node and step (compensations included). A running workflow never reads routing configuration, and changing it affects only executions started later.
- **Default:** unset pool queues fall back to the main queue. Then nothing is frozen (`task_queue: null`), and sequential snapshots are byte-for-byte what Module 2.1 produced.

```bash
# One process, every pool (the default, unchanged from Module 2.1)
python -m app.temporal.worker
# Separate pools, as separate processes
export TEMPORAL_LLM_TASK_QUEUE=llm-task-queue TEMPORAL_DATA_TASK_QUEUE=data-task-queue
python -m app.temporal.worker --pools orchestration
python -m app.temporal.worker --pools llm
python -m app.temporal.worker --pools data
# Or all three at once
scripts/run_worker_pools.sh
# Docker: PostgreSQL plus the three pools (Temporal stays on the host)
docker compose --profile workers up -d --build
```

Start the API with the **same** queue variables: the API freezes them into snapshots, and the workers poll them. Pools that share a queue in one process share one Temporal `Worker`.

> **Switching an existing deployment to separate pools:** executions started earlier froze no queue, so their activities still run on the main queue. Keep an `all` worker (or `--pools orchestration,llm,data`) on the main queue until they finish.

## API

| Method and path | Purpose |
|---|---|
| `POST /workflows` | Create a version (steps or graph). Header `X-Owner`; body `shared` |
| `POST /workflows/validate` | Validate without storing: 200 `{valid, kind, plan}` or 422 with issues. `plan` has the topological `order`, `levels` (nodes that may run together), `max_concurrency`, `capabilities`, `total_nodes` |
| `GET /workflows/{id}` | Now includes `owner` and `shared` |
| `POST /workflows/{id}/execute` | Unchanged; graph executions start `GraphWorkflow` |
| `GET /executions/{id}` | Adds `kind` (`steps` or `graph`) |
| `GET /executions/{id}/result` | For graphs, `result.nodes` holds every node's state, `result.steps` lists completed nodes in completion order, and `result.output` is the output node's output (or the sinks') |
| `GET /executions/{id}/nodes` | Node states: `status`, `depends_on`, `condition_result`, `skip_reason`, `child_workflow_id`, `task_queue`, `error`, `started_seq`, `finished_seq`; plus `dependencies` and `compensation`. `source` says where they came from: `query` (running, live `graph` query), `result`, `failure`, or `unavailable` (no worker to answer). 409 for steps executions |
| `GET /activities` | Adds `pool` |

Temporal stays authoritative: no status is stored in PostgreSQL. `GraphWorkflow` does no database writes or network calls; every side effect is an activity.

```bash
jq '{name, definition}' examples/parallel_company_research.json \
  | curl -s -X POST localhost:8000/workflows -H 'content-type: application/json' -d @-
jq '{definition}' examples/parallel_company_research.json \
  | curl -s -X POST localhost:8000/workflows/validate -H 'content-type: application/json' -d @- | jq .plan
jq '{input: .example_input}' examples/parallel_company_research.json \
  | curl -s -X POST localhost:8000/workflows/$WID/execute -H 'content-type: application/json' -d @-
curl -s localhost:8000/executions/$EID/nodes | jq '.nodes[] | {node_id, status, skip_reason}'
```

## Examples

| File | Shows |
|---|---|
| `examples/parallel_company_research.json` | Fan-out of web search, knowledge base and research agent (concurrency 3), completion-driven `web_summary`, fan-in to `llm.generate_report`, then `report.validate` |
| `examples/conditional_rag_fallback.json` | The knowledge base answers first; if it abstains or cites nothing, the web branch runs instead. A `join: any` node merges the branches with `$coalesce` |
| `examples/nested_financial_research.json` | A sequential workflow (`company-financials`) reused twice, in parallel, as pinned child workflows; a comparison node fans in on both. Create the child first and use the version it returns |

Each example compiles in the test suite and runs end to end through the API (`tests/test_api_graph.py`). For the RAG fallback test, a stub knowledge base abstains so that the fallback branch is taken.

## Compatibility with in-flight executions

- **New workflow type:** graph definitions run on a **new** workflow type, so no existing history is affected by the scheduler.
- **Step snapshots unchanged:** sequential definitions build the same snapshots as before (`task_queue` is `null` unless pools are configured).
- **DynamicWorkflow changes,** each guarded so that recorded histories replay unchanged:
  - `task_queue` is passed only when a snapshot has one. Older snapshots don't.
  - The compensation activity ID changed from `compensate-<id>` to `compensate:<id>` (Module 2.1 audit fix), behind `workflow.patched("compensation-activity-id-colon")`.
  - A waited-on step that completes after a cancel request now cancels the execution, behind `workflow.patched("cancel-after-step-completion")`.
- **Proof:** `tests/test_replay_compat.py` replays histories recorded with the **Module 2.1 code**: a completed Saga, a compensated failure (old `compensate-` IDs) and a cancelled Saga. It also still replays the 1.2 and 1.3 histories. Removing the compensation-ID guard makes the compensated and cancelled 2.1 replays fail, which was checked during development. None of the recorded histories contains the rarer "completed after cancel" race, so that guard is covered by reasoning (the old branch is kept verbatim) rather than by a recorded fixture.
- **Deploy order:** migrate (`alembic upgrade head`), deploy **workers** first (they must know `GraphWorkflow`), then the API. An older worker polling the same queue cannot run graph executions: their workflow tasks would fail with an unknown workflow type until a new worker picks them up. Don't mix worker versions on one queue.

## Running Module 2.2

```bash
docker compose up -d --wait            # PostgreSQL
alembic upgrade head                   # adds workflows.owner and workflows.shared
temporal server start-dev --db-filename temporal-dev.db
python -m app.temporal.worker          # or scripts/run_worker_pools.sh
uvicorn app.api.main:app --host 127.0.0.1 --port 8000
```

| Variable | Read by | Default | Notes |
|---|---|---|---|
| `TEMPORAL_LLM_TASK_QUEUE` | API and worker | main queue | `[A-Za-z0-9._-]`, max 100 |
| `TEMPORAL_DATA_TASK_QUEUE` | API and worker | main queue | same |
| `WORKFLOW_ALLOWED_CAPABILITIES` | API | all | Comma list, e.g. `llm:invoke,network:web_search` |

## Tests (Module 2.2)

```bash
pytest -q                                              # everything: 494 tests, ~95s
pytest -q tests/test_graph_validation.py               # unit, no services
pytest -q tests/test_graph_workflow.py tests/test_graph_crash_recovery.py   # Temporal (+ PostgreSQL)
pytest -q tests/test_api_graph.py tests/test_replay_compat.py
```

| File | Covers |
|---|---|
| `test_graph_validation.py` | Steps vs graph parsing, schema limits (nodes, dependencies, concurrency), duplicate IDs, missing/self dependencies, **cycle detection** with the cycle named, deterministic topological order, join rules, unknown/compensation-only activities, **capabilities** (declared, server policy, unknown, escalation), mapping types, **upstream-only and may-be-skipped references**, `$coalesce`, conditions (grammar, operators, types, references, bounds, **evaluation semantics** incl. missing values and bool ≠ int), **child workflows** (embedding, unknown, ownership, sharing, **recursion**, **nesting depth**, invalid child), **routing** (frozen only when split, compensations, bad queue names), plan levels, snapshot round trip |
| `test_graph_workflow.py` | **Parallel execution within the concurrency limit**, **fan-out/fan-in**, **completion-driven scheduling**, **conditional branches** both ways with **skip propagation** and a **branch join** via `$coalesce`, join `any` with every branch skipped, **fail-fast** (running node really cancelled, pending skipped), **finish-independent**, **Temporal retries**, mapping failure, **parallel compensation** in reverse completion order, **cancellation** with compensation, **child workflows** (parallel, stable IDs, result propagation, failure propagation), **task-queue routing** across three separate pool workers, **history replay** of a parallel branching run |
| `test_graph_crash_recovery.py` | **Worker crash during parallel execution**: SIGKILL a worker subprocess while two batch nodes run in parallel; a new worker resumes each from its own recorded progress, the fan-in runs once, and the full history replays |
| `test_api_graph.py` | The three examples through the API, the RAG fallback branch with a stub, **live node states** via the query, `/workflows/validate`, rejection before submission, **ownership and sharing**, invalid `X-Owner`, **sequential backward compatibility** (`/nodes` → 409), `pool` in `/activities` |
| `test_replay_compat.py` | 1.2, 1.3 **and 2.1** recorded histories replay with the current `DynamicWorkflow` |

Every test uses mock providers. Database tests use `workflow_engine_test`, and Temporal tests use an ephemeral dev server on a random port.

## Limitations (Module 2.2)

- **Ownership is not authentication.** `X-Owner` is trusted as sent, and workflow listing and reading are not filtered by owner. It only governs which workflows a graph may embed.
- **No dynamic fan-out:** the number of nodes is fixed by the definition (no "map over a list" node). Node outputs are held in workflow memory and returned in the result, so they must stay small (Module 1.3's payload rules); large artifacts belong in storage, passed by reference.
- **Concurrency limits are per execution:** There's no global rate limit per provider across executions; Temporal task-queue rate limits or worker `max_concurrent_activities` would be the place for that.
- **Joins:** `finish_independent` skips any node with a failed dependency, even under `join: any` (a partially failed merge doesn't run).
- **Parent-close policy** `abandon` isn't supported, by design.
- **Docker:** the worker image and `docker compose --profile workers` configuration were validated with `docker compose config` but not built during development. Temporal itself is not containerised; it runs via the CLI on the host.
- Human approval steps, a visual workflow builder and production deployment are out of scope for this module.

---

# Module 2.3: Human approvals and execution control

A graph can pause one branch for human review while its other branches continue. The worker uses a Temporal condition and timer for each pending approval. Pending decisions survive a worker restart.

```mermaid
flowchart LR
    Caller -->|"Start / inspect / cancel"| API["FastAPI"]
    Reviewer -->|"List / inspect / decide"| API
    API -->|"Queries, Updates, cancellation"| Temporal
    Temporal -->|"Graph tasks and durable timers"| Worker
    Worker -->|"Approval projection activities"| Audit[("PostgreSQL approval records and events")]
    Worker -->|"Reserve before provider and tool calls"| Budget[("PostgreSQL budget ledger")]
    Worker -->|"Approved content"| Send["Mock email activity"]
```

## Run the approval example

Start the existing PostgreSQL and Temporal development services, apply migrations with `alembic upgrade head`, and start `python -m app.temporal.worker`. Set these environment variables before starting the API with `uvicorn app.api.main:app --host 127.0.0.1`.

```bash
export EXECUTION_CONTROL_DEVELOPMENT=true
export ALLOW_NON_LOCAL_CLIENTS=false
export LLM_PROVIDER=mock
export NOTIFY_PROVIDER=mock
control_owner_token="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
control_reviewer_token="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
export EXECUTION_CONTROL_TOKENS="{\"owner\":\"$control_owner_token\",\"reviewer\":\"$control_reviewer_token\"}"
```

Use the same shell for these requests. The example drafts an email body from notes, exposes the content to the owner and named reviewer, and sends the approved version through the mock provider. The reviewer can edit the subject and body. The recipient is immutable. The example skips the send on rejection and fails the workflow on expiration. See [the complete workflow JSON](examples/approval_email_workflow.json).

```bash
control_url=http://127.0.0.1:8000
control_workflow_id=$(curl -fsS "$control_url/workflows" \
  -H "Authorization: Bearer $control_owner_token" \
  -H "Content-Type: application/json" \
  --data-binary @examples/approval_email_workflow.json | jq -r .id)

control_execution_id=$(curl -fsS "$control_url/workflows/$control_workflow_id/execute" \
  -H "Authorization: Bearer $control_owner_token" \
  -H "Content-Type: application/json" -H "Idempotency-Key: shipment-notice-001" \
  -d '{"input":{"notes":"The shipment arrives Tuesday.","subject":"Shipment notice","recipient":"ops@example.com"},"budget":{"llm_tokens":10000,"estimated_cost_micros":250000,"active_seconds":60,"lifetime_seconds":7200}}' \
  | jq -r .execution_id)

curl -fsS "$control_url/approvals" -H "Authorization: Bearer $control_reviewer_token"
```

Once the approval appears, retrieve the bound version and submit a decision.

```bash
control_approval="$control_url/executions/$control_execution_id/approvals/review"
control_version=$(curl -fsS "$control_approval" \
  -H "Authorization: Bearer $control_reviewer_token" | jq -r .content_version)

jq -n --arg version "$control_version" \
  '{request_id:"shipment-decision-001",content_version:$version,decision:"approved"}' \
  | curl -fsS "$control_approval/decision" -H "Authorization: Bearer $control_reviewer_token" \
    -H "Content-Type: application/json" --data-binary @-

curl -fsS "$control_url/executions/$control_execution_id/result" \
  -H "Authorization: Bearer $control_owner_token"
```

- Send `decision: "rejected"` to reject. For an editable approval, send a complete replacement object as `edited_output`. The workflow validates its declared fields, size, and immutable fields before exposing the accepted output to downstream nodes. Both the original and accepted content hashes are retained.
- Reuse the same `request_id` and body after a timeout. An exact retry returns the recorded decision. Changed content, conflicting decisions, and expired approvals return `409`. For a child workflow, use the `branch` returned by `GET /approvals` as a query parameter on detail and decision routes.
- Use `GET /executions/{id}` for Temporal execution status and `GET /executions/{id}/nodes` for graph state. Pending nodes show `WAITING_APPROVAL`. Reviewers can see and decide approvals assigned to them. The execution state, result, and cancellation endpoints are scoped to the initiator.
- Development identities require loopback access, explicit development mode, and a matching bearer token of at least 32 characters. `X-Owner` remains legacy workflow metadata. Existing anonymous runs retain their legacy local read paths and cannot be claimed for cancellation through the control API. Keep Temporal and its credentials restricted to trusted operators and workers.

## Cancellation, audit, and reconciliation

`POST /executions/{id}/cancel` issues Temporal's cooperative cancellation request and returns `202`. The `request_execution_cancel` Signal is an asynchronous option for trusted Temporal clients on control-enabled graph runs. The `graph` and `approvals` Queries are read-only. Approval decisions use the `decide_approval` Update.

A cancelling graph stops scheduling forward work and requests cancellation of active activities and children. Heartbeating activities can acknowledge cancellation during execution. Work that cannot acknowledge immediately may finish before cleanup runs. Saga compensations run for local side effects with registered compensators. An in-flight child runs its own Saga. A child that completed before its parent was cancelled has already closed and cannot be rolled back by the parent. Forced termination is available only through operator access to Temporal and can interrupt cleanup.

Temporal is authoritative. PostgreSQL stores the latest searchable approval projection and immutable opening and resolution events. Projection writes are idempotent and revisions prevent stale writes from reverting a decision. The approval detail and decision paths repair known projections from Temporal. If the initial projection was lost, run `python -m scripts.reconcile_approvals EXECUTION_ID` while the run history is retained and a worker can serve its Queries. This command also traverses child graphs. Pending lists show only discoverable approvals and verify their status with Temporal.

## Execution budgets

Send a `budget` object on execution startup. Omitted limits are unlimited. Children share their root execution's PostgreSQL ledger.

| Limit | Accounting |
| --- | --- |
| `llm_tokens` | Reserve a request estimate plus the provider's configured output cap. Reconcile when the provider reports usage. |
| `estimated_cost_micros` | Estimated millionths of a US dollar. Set input and output rates via `BUDGET_INPUT_MICROS_PER_1K_TOKENS` and `BUDGET_OUTPUT_MICROS_PER_1K_TOKENS`, and a per-external-tool estimate via `BUDGET_EXTERNAL_TOOL_MICROS`. Rates are frozen at execution start. |
| `tool_calls` | Count each LangGraph tool dispatch and standalone RAG or web search call. |
| `agent_iterations` | Count the initial LangGraph planning round and every refinement round. |
| `active_seconds` | Count elapsed worker activity time across the root and children, once during overlapping attempts. Human-only waiting, task-queue time, and retry backoff do not consume active time. Lost attempts can retain a lease until its deadline. |
| `lifetime_seconds` | Count Temporal elapsed time from start, including approval waiting and retry delays. Expiration stops forward work before cooperative cleanup. |

Reservations lock the root budget row and commit before dispatch. Failed, cancelled, or unknown provider attempts conservatively retain their reservation. Temporal retries reserve again. An unexpectedly larger provider usage report is recorded and can exhaust the budget. Pricing and input-token admission are estimates, so the cost budget is not an exact provider billing cap. Saga compensation and approval audit writes continue independently of the forward-work budget.

## Verification

```bash
alembic heads
pytest -q tests/test_execution_control.py tests/test_replay_compat.py
pytest -q
```

Run the tests against the disposable PostgreSQL test database. Paid integrations and outbound email are mocked in the test suite.

---

# Module 3.1: Visual workflow console

The Next.js console adds Overview, Workflows, Executions, Approvals, Templates, and Settings. The graph builder uses React Flow and keeps its draft and undo history in Zustand. TanStack Query loads server state, and Recharts shows counts from actual execution results.

```mermaid
flowchart LR
    Browser["Next.js console"] -->|"Same-origin API and SSE"| Proxy["Next.js server routes"]
    Proxy -->|"Development bearer identity"| API["FastAPI"]
    API -->|"Immutable definitions, canvas layout, usage ledger"| DB[("PostgreSQL")]
    API -->|"Validate, start, query, update, cancel"| Temporal["Temporal"]
    Temporal --> Workers["Workflow and activity workers"]
```

## Start locally

Start PostgreSQL and Temporal using the existing setup. Run `alembic upgrade head` and start the worker with `python -m app.temporal.worker`. Follow the development token setup in Module 2.3. Start FastAPI bound to loopback with `uvicorn app.api.main:app --host 127.0.0.1 --port 8000`. Keep the worker on mock providers when exploring the templates.

In another terminal:

```bash
cd frontend
npm ci
ENGINE_API_URL=http://127.0.0.1:8000 \
FRONTEND_ORIGIN=http://127.0.0.1:3000 \
npm run dev -- --hostname 127.0.0.1
```

Open `http://127.0.0.1:3000` and sign in with your configured development bearer token. The Next.js server keeps the bearer token in process memory and issues an opaque, HTTP-only session cookie. Use the same origin as the browser URL for `FRONTEND_ORIGIN`. `ENGINE_API_URL` is server-side. Provider credentials stay with the worker. Sign in again after restarting the console server.

## Workflows and templates

Drag or click activities in the library and connect their handles. The inspector generates activity fields from the authorized registry schemas. Enter literal values or references such as `$input.topic` and `$steps.research.summary`. The mapping editor also accepts objects and coalescing expressions supported by the backend. Configure guarded edges or a condition node to generate downstream predicates. The builder rejects condition layouts that cannot be expressed faithfully as backend dependencies and `when` predicates.

Validate before publishing. FastAPI remains responsible for executable schema, reference, capability, and child version validation. Publishing creates a new immutable version and stores canvas metadata separately. Editing a sequential definition uses its original step contract. Duplicating starts a new workflow name. The nested template can create its example child workflow and pin the returned version in the parent draft.

## Monitoring and review

Execution pages load an initial execution snapshot with HTTP, then switch to an authenticated SSE connection for active runs. A FastAPI process shares one Temporal snapshot poller per execution and owner. Reconnection receives a fresh full snapshot. The console discards duplicate or out-of-order events within a stream generation and falls back to polling while disconnected. Temporal remains authoritative.

Use **Load activity history** to inspect available attempts, recorded inputs and outputs, latency, and errors. History reads are capped at 1,500 events with an 8 KiB ceiling per decoded activity payload. Running retries can appear when Temporal lists a pending attempt with a prior failure. Resource totals come from the execution budget ledger and cover executions started with budgets. Estimated provider cost reflects the configured rates and retained reservations.

The approval inbox uses the existing version-bound decision API. A response from FastAPI confirms the decision. The reviewer can submit permitted edits or reject the request. Owner-only cancellation uses Temporal cooperative cancellation, and registered compensation still runs where applicable.

## Verification

```bash
# Frontend
cd frontend
npm ci
npm run check
npm test
npx playwright install chromium
npm run e2e
npm run build

# Backend, from the repository root with disposable PostgreSQL running
pytest -q tests/test_frontend_contracts.py tests/test_execution_control.py
pytest -q
```

Set `CHROME_PATH` to an installed Chrome executable to run Playwright with that browser. Browser tests use a local stub API and exercise the actual Next.js session and proxy routes. Backend integration tests run against disposable PostgreSQL and local Temporal. SSE sharing and console sessions are per process. The console uses loopback development identities and mocked outbound email.

---

# Module 3.2: Evaluation and observability

The golden dataset runs synthetic definitions through Temporal and checks workflow history, outputs, and safety invariants. Test-only fault scenarios reuse the same worker, approval, and budget paths as ordinary executions. The telemetry profile provides operational traces and metrics independently of the evaluation runner.

```mermaid
flowchart LR
    Golden["Versioned golden dataset"] --> Eval["Evaluation runner and release gates"]
    Eval --> Workers["Temporal workers and test-only fault harness"]
    Eval --> Report["Per-case and slice reports"]
    API["FastAPI"] --> Temporal
    Temporal --> Workers
    API -->|"OTLP traces and metrics"| Collector["OpenTelemetry Collector"]
    Workers -->|"OTLP traces and metrics"| Collector
    Temporal -->|"Closed execution history"| Observer["Closed-run observer"]
    DB[("PostgreSQL approval and budget records")] --> Observer
    Observer --> Collector
    Collector --> Jaeger
    Collector --> Prometheus
    Prometheus --> Grafana
```

## Golden evaluations and release gates

Use a disposable PostgreSQL database as described in the testing setup. The evaluation CLI launches the same local Temporal integration fixtures used by the backend suite. Store the approved baseline report as a reviewed CI artifact.

```bash
python -m evaluation.runner --version local-reference --output /tmp/workflow-baseline.json
python -m evaluation.runner --version candidate --output /tmp/workflow-candidate.json \
  --baseline /tmp/workflow-baseline.json --max-quality-drop 0.05 --min-quality-pairs 12
python -m evaluation.runner --version candidate --slice cancellation --slice budget_enforcement \
  --output /tmp/workflow-safety.json
```

The dataset in `evaluation/golden_v1.json` includes definitions, synthetic inputs, output expectations, and dependency invariants. Some safety cases reference existing integration fixtures for complex sequences such as a child fan-out, an acknowledged approval after restart, an ambiguous send acknowledgement, and recovery after a process kill. Each report includes the dataset version and digest, candidate identifier, per-case checks, infrastructure completion, task success, and slice aggregates. A completed run can fail its output or safety criteria. Skipped or missing required tests fail the gate.

The agent rubric checks required and forbidden concepts, supporting evidence, and citation references. It is a reproducible quality probe for this corpus. It does not estimate general agent quality. Paired comparisons use a seeded percentile bootstrap over the same case IDs and require the configured minimum pair count. A confidence interval crossing the permitted regression threshold is inconclusive and fails the gate. Repeated mock tasks share patterns, so the interval describes this evaluation set.

To opt into evaluating a live provider, start a separate engine configured for the provider you intend to evaluate. Keep any other providers mocked unless you intend to call them. Supply a development token through `EVAL_ENGINE_TOKEN`, then use `--live --slice agent_quality --max-tokens N --max-cost-micros N` with the evaluation command. The runner accepts loopback URLs and splits the total configured limits across synthetic cases. Time, tool, and iteration limits also apply. Estimated cost follows the configured ledger rates and can differ from provider billing.

## Controlled failure testing and replay

```bash
pytest -q tests/test_evaluation_faults.py tests/test_graph_crash_recovery.py
pytest -q tests/test_replay_compat.py tests/test_observability.py
```

The fault tests replace providers only inside their test processes. Rate limits, provider timeouts, invalid credentials, and malformed agent output are simulated provider outcomes. The PostgreSQL scenario attempts a real connection to a dedicated non-listening port. It leaves the running database available to other users. The graph crash test starts a separate worker process, waits for persisted heartbeats, kills the process, and verifies checkpoint recovery with a replacement worker. Approval expiration, duplicate starts, lost acknowledgements, cancellation during parallel work, and ledger exhaustion use the ordinary Temporal integration paths. The product has no fault-injection configuration or endpoint. The replay suite checks historical workflow recordings and verifies tracing produces no new spans during replay.

## Start the local observability profile

```bash
pip install -r requirements-observability.txt
docker compose --profile observability up -d
export WORKFLOW_TELEMETRY=true
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317
export OTEL_EXPORTER_OTLP_INSECURE=true
```

Set a distinct `OTEL_SERVICE_NAME` when starting the API, worker, and closed-run observer. For Compose worker pools, set `WORKFLOW_TELEMETRY=true` before rebuilding with `docker compose --profile workers --profile observability up -d --build`.

```bash
OTEL_SERVICE_NAME=workflow-observer python -m scripts.observe_closed_workflows \
  --state /tmp/workflow-observer.sqlite --interval 15 --lookback 3600
```

Run one observer per Temporal namespace and keep its cursor file on persistent local storage. It deduplicates terminal run IDs while rescanning a rolling visibility window. Runs outside the window and histories past Temporal retention are unavailable. The observer emits metrics after reading terminal state. Delivery to the collector and saving the cursor are separate operations, so a crash between them can affect counts.

| Local address | Purpose |
| --- | --- |
| `http://127.0.0.1:3001` | Grafana, provisioned Workflow Engine dashboard |
| `http://127.0.0.1:9090` | Prometheus queries and scrape status |
| `http://127.0.0.1:16686` | Jaeger trace search |

Metrics use bounded route templates, registered activity and workflow types, and outcome categories. Execution, run, and activity IDs appear in trace or log metadata. OTLP export discards free-form exception events, descriptions, and attributes outside a predefined list. Database spans omit SQL, arguments, and DSNs. JSON logging emits event and correlation metadata. Provider request bodies and responses are excluded.

| Metric family | Interpretation |
| --- | --- |
| `engine_http_*` | FastAPI request outcomes and time to response start by route template |
| `engine_activity_attempts`, `engine_activity_retries`, `engine_activity_recovered` | Observed worker attempts, started retries, and successful retried attempts |
| `engine_logical_activity_outcomes`, `engine_workflow_outcomes` | Terminal outcomes read from Temporal histories |
| `engine_workflow_duration`, `engine_workflow_history_processing`, `engine_approval_wait` | Total lifetime, union of history-visible activity spans, and observed waits per approval |
| `engine_budget_active_elapsed` | Ledger-recorded elapsed active time for budgeted root runs |
| `engine_activity_queue_latency`, `engine_worker_active_activities` | Schedule-to-start estimate and observed concurrent activity attempts |
| `engine_operation_*`, `engine_db_duration` | Agent, provider, and database timing |
| `engine_llm_tokens`, `engine_llm_estimated_cost_*`, `engine_budget_violations` | Reported provider tokens, reserved and reported estimated cost, and observed budget breaches |
| `engine_evaluation_cases` | Task success for evaluated cases, tagged by slice and provider mode |

Temporal history usually retains only the final activity attempt's start and terminal event. History-derived processing time can undercount earlier attempts and excludes approval time. It is reported separately from the budget ledger's active-time measurement. A worker killed mid-attempt can disappear before emitting an attempt-end metric. Prometheus counters represent observed events and reset with the producing process. Empty dashboard panels indicate absent observations.

## Benchmarks

Use a disposable local environment and mock providers. Record the stack versions, machine, user and worker concurrency, configured delays, and whether telemetry was enabled with every run.

```bash
python -m benchmarks.temporal_throughput --runs 60 --concurrency 12 --slots 6 --delay-ms 15 \
  --output /tmp/workflow-temporal-benchmark.json
locust -f benchmarks/locustfile.py --headless --host http://127.0.0.1:8000 \
  -u 3 -r 3 -t 15s --csv /tmp/workflow-locust
```

The Temporal benchmark uses its own in-memory dev server and a fixed-delay synthetic activity. It records acceptance, activity queue, workflow, and end-to-end P50/P95/P99, throughput, errors, peak activity-slot use, and client/worker process peak RSS. The Locust workload provisions only the built-in synthetic pipeline and measures HTTP startup acceptance and history reads. It uses `EVAL_ENGINE_TOKEN` for loopback authentication. Its HTTP percentile files measure request latency, while Temporal run completion is measured separately. Short local runs establish that the measurement paths work and are sensitive to local scheduling and warm-up.

### Local smoke measurements

On macOS arm64 with Python 3.12.14 and Temporal Server 1.32.2, the synthetic Temporal run completed 60 of 60 workflows with 12 concurrent submissions, six activity slots, and a 15 ms synthetic delay. It observed 59.58 completed workflows per second and reached six active slots. The Locust run used three users against local FastAPI, Temporal, and disposable PostgreSQL. It observed 40 accepted starts and zero HTTP failures across 56 measured requests.

| Measurement | P50 (ms) | P95 (ms) | P99 (ms) |
| --- | ---: | ---: | ---: |
| Locust execution acceptance | 17 | 42 | 59 |
| Temporal start acceptance | 4.22 | 8.48 | 9.10 |
| Temporal activity queue wait | 44.82 | 51.64 | 62.60 |
| Temporal end-to-end execution | 148.37 | 299.82 | 350.13 |

These were short, local smoke runs with synthetic activities. Use them to verify measurement plumbing. Establish deployment-specific baselines before setting SLOs or release thresholds.

## Dependency-aware state integrity and recovery previews

A workflow row's UUID identifies an immutable configuration version. Posting the same workflow name creates another version. Execution startup freezes the resolved graph, its configuration bindings, and the selected activity versions. Database uniqueness arbitrates concurrent version creation. Migration `a69c05bd32ef` preserves existing UUIDs and installs database guards on historical rows. Apply it before upgrading the API and workers with `alembic upgrade head`.

```mermaid
flowchart LR
  Author -->|Save version| API[FastAPI]
  API -->|Validate graph and bindings| V[(PostgreSQL workflow versions)]
  API -->|Start with frozen snapshot| T[Temporal]
  T -->|Activity arguments and version header| W[Activity worker]
  W -->|Commit artifact, lineage and selection| DB[(PostgreSQL)]
  W -->|Acknowledge accepted output| T
  API -->|Compare source and target| P[Recovery planner]
  DB -->|Scoped lineage| P
  T -->|Acknowledged output hashes| P
  P -->|Ordered preview and reasons| Author
```

### Defining dependencies

The [branched example](examples/recovery-branches.json) uses only mocked search. A node's `depends_on` lists execution prerequisites. Each `integrity.bindings` entry maps an activity argument to a JSON Pointer in `definition.configuration`. The compiler resolves those values before submission and validates the resulting input mapping. An activity receives only its mapped arguments. Declare implementation, prompt, model, inference-settings, schema, tool and external-data versions using non-secret identifiers. Keep credentials in provider configuration. Save full workflow edits through the existing workflow creation API.

The worker fingerprints the node contract, bound configuration values, resolved activity arguments, allowlisted runtime settings and upstream content hashes using SHA-256 over sorted JSON. Output hashes cover the actual returned value. The lineage UUID identifies the accepted logical result, and its Temporal run, activity ID and attempt identify the producer. Retries after a committed result can return the stored artifact. The existing idempotency requirements for external actions still apply if a worker dies **before** it commits the result. Artifacts are deduplicated within each execution. PostgreSQL stores lineage separately from the current selection.

### API and verification

Enable the existing loopback bearer identity mechanism described under execution control. The configuration and recovery endpoints require the owner identity.

| Operation | Endpoint |
| --- | --- |
| Create a workflow version with a complete definition | `POST /workflows` |
| Save a configuration edit based on a specific graph version | `POST /workflows/{version_id}/versions` |
| List the owner's versions of that workflow | `GET /workflows/{version_id}/versions` |
| Read a historical version | `GET /workflows/{version_id}` |
| Compare full definitions by JSON Pointer | `GET /workflows/{source_id}/compare/{target_id}` |
| Inspect output lineage and upstream references | `GET /executions/{id}/lineage/{node_id}` |
| Find downstream dependency records | `GET /executions/{id}/outputs/{lineage_id}/consumers` |
| Preview a recovery plan, including reasons per node | `GET /executions/{id}/recovery-preview/{target_id}` |

For the example, save and execute version 1. To create version 2, post `{"configuration":{"search":{"year":"2026"}}}` to the configuration edit endpoint. Request a preview for the original execution and version 2.

| Node | Decision | Reason |
| --- | --- | --- |
| retrieval | RECOMPUTE | Bound field `/search/year` changed |
| compliance | REUSE | Its inputs, runtime profile and upstream hashes still match |
| report | WAIT_FOR_UPSTREAM | Its input depends on retrieval |

The preview is read-only. It returns a content-derived plan ID, version IDs, changed paths, topological groups, upstream references and decisions. Module 2 can pass trusted refreshed records to `app.services.recovery.plan` in dependency order. If retrieval returns the same output hash, report can reuse its previous output. Module 2 must revalidate the plan against its actual worker environment before scheduling.

Run the reproducible demonstration and regression checks from the repository root:

```sh
python -m pytest -q tests/test_configuration_retry.py tests/test_state_integrity.py tests/test_recovery_api.py
python -m pytest -q tests/test_replay_compat.py
python -m pytest -q
```

New API-started graph and step executions carry lineage through the production worker interceptors. Previously started executions retain their recorded contracts and do not acquire retrospective lineage. Graph recovery previews cover one owner, one execution and one workflow family. Approval and child-workflow boundary nodes require a separate execution-control decision. Live mutable search and RAG sources lack immutable revisions. Preview verification reads the pinned run's Temporal history and therefore depends on its retention and availability. Outputs already expired from history need fresh evidence before reuse.

### Implementation log — state integrity module 1

Extended the existing graph compiler, version store and worker registration. Added execution-scoped artifacts, append-only output lineage, selected-output pointers, owner-scoped recovery routes and a pure DAG planner. The pre-change Temporal reproduction saved a second PostgreSQL definition while a mock activity was running. The first attempt failed and the retry still saw the original value. Configuration drift did not reproduce for that execution path. The post-change retry test additionally checks the version header and simulates loss of a completion acknowledgment.

Lineage distinguishes upstream prerequisites from activity arguments actually sourced from upstream outputs. The consumers endpoint uses the latter, including the selected coalesce alternative. For approval or child outputs without an activity lineage row, a consumer can record the content hash without a producer lineage UUID. Explicit configuration edits record the selected base version as their parent. Older versions may have no recorded parent. Preview requires ownership of both workflow versions, including when the execution used a shared definition.

Verification recorded for this module: 547 backend tests passed against local Temporal and PostgreSQL, including historical replay. Frontend TypeScript checking passed, along with 8 Vitest and 3 Playwright tests. Ruff passed on the changed Python files.

### Module 2 implementation log

Migration `b63f1d97ac25` adds the selected output generation to the execution row. The recovery publication transaction locks that row, checks the expected generation, verifies output ownership and node scope, and replaces the root output selection atomically. Identical publication retries return the recorded generation. Generation-zero activity completions can retain historical lineage after publication, while the execution-row lock prevents them from changing the selected output set.

#### Configuration transitions of running executions (stages 2–7)

A running graph execution can now be moved to another configuration version of the same workflow, through Temporal. Saving a version never changes an execution. Only an explicit, owner-scoped confirmation does:

```mermaid
sequenceDiagram
  participant U as Owner
  participant A as FastAPI
  participant DB as PostgreSQL
  participant G as GraphWorkflow (execution)
  participant R as RecoveryGenerationWorkflow (child)
  U->>A: GET /executions/{id}/recovery-preview/{v2}
  U->>A: POST /executions/{id}/recovery {plan_id, expected_generation, idempotency_key}
  A->>DB: re-plan, reject stale plan, insert REQUESTED (one live op per generation)
  A->>G: Update apply_configuration (Update ID = operation ID), wait for ACCEPTED
  G->>G: validator: generation, no other transition, same node IDs, open approvals
  G->>G: pause launches, let running activities finish under generation 0
  G->>R: child <root>/recovery-<operation>, scope = completed nodes
  R->>DB: VALIDATING, PLANNING, INVALIDATING, RECOMPUTING (events per level)
  R->>R: REUSE / RECOMPUTE in dependency order, early termination on equal hashes
  R->>DB: VERIFYING, then publish selection + COMPLETED in one transaction
  G->>DB: load recomputed payloads (activity)
  G->>G: adopt target snapshot, generation 1, resume pending nodes on v2
```

| Operation | Endpoint |
| --- | --- |
| Apply a previewed transition (202, or 200 for an idempotent replay) | `POST /executions/{id}/recovery` |
| Recovery history of an execution | `GET /executions/{id}/recovery` |
| Operation status, decisions and backend timeline | `GET /recovery/{operation_id}` |
| One node's planned and applied decision with its events | `GET /recovery/{operation_id}/decisions/{node_id}` |

Safeguards:

- **Stale plans** are rejected (409) when the re-derived `plan_id` differs, or when the execution's selected generation moved on.
- **Concurrent transitions** are serialized by a partial unique index: one live operation per execution and target generation. The workflow validator also rejects a second transition while one is in flight.
- **Duplicate requests** with the same idempotency key replay the same operation. The same key with a different request returns 409.
- **Fencing.** Activities launched after a transition carry the target version and generation in headers. The lineage interceptor pins them to the completed operation's frozen target snapshot, and selects a result only if its generation equals the execution's selected generation. A late result from an older generation keeps its lineage row for audit, but never becomes selected.
- **Consistent output sets.** Selected outputs change only in the publication transaction, which also completes the operation. A failed or cancelled recovery leaves the execution on its current generation, and it resumes there.
- **Open approvals** stay open across a transition only if none of their ancestors can change. Otherwise the transition is rejected.

The recompute adapter now supports **conditional nodes**. The condition is re-evaluated on the selected upstream outputs. If it would now be false, the target version would skip the node; recovery fails with `RecoveryBranchChanged` instead of silently rerouting.

Fixed Module 1 defect: the lineage interceptor took the execution row lock *after* inserting rows that reference it. Parallel nodes of one execution could then deadlock in PostgreSQL. It was found as an intermittent failure while repeating the new tests, and the lock is now taken first.

Verified with `python -m pytest -q tests/test_configuration_transition.py tests/test_recovery_executor.py tests/test_recovery_selection.py tests/test_recovery_api.py` (local Temporal and PostgreSQL, mock search) and the full suite.

Not implemented yet (spec stages 8–16):
- derived executions for completed runs (rejected with 409 today)
- chained transitions from generation 1 onwards
- budgeted executions, write side effects and real AI providers in the recompute adapter
- the recovery and lineage frontend
- the investigation tools and debugging swarm
- controlled failure injection, recovery and swarm benchmarks
- the observability additions
