# AI-Workflow-Automation-Engine

An AI automation engine powered by [Temporal](https://temporal.io). It gives AI workflows durable, persistent execution.

- **Module 1.1: Temporal Fundamentals.** A small Temporal application that shows durable workflow execution, activities, workers, task queues, persistent event history, and recovery after a worker crash.
- **Module 1.2: Workflow Execution Engine.** A FastAPI and PostgreSQL service for creating workflow definitions from allowlisted activities. A generic `DynamicWorkflow` runs them asynchronously on Temporal, and the API reports their status and results. [Jump to Module 1.2](#module-12-workflow-execution-engine).
- **Module 1.3: AI Agent Integration.** LLM activities (OpenAI async SDK), a bounded LangGraph research agent, an HTTP client for the Agentic RAG service, an approved web-search tool, a versioned activity registry, and `$input` / `$steps` input mapping between steps. [Jump to Module 1.3](#module-13-ai-agent-integration).

Modules 1.1 and 1.2 use simulated activities only. Module 1.3's AI activities default to deterministic **mock** providers, so nothing paid or external runs until you switch a provider on in `.env`.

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
