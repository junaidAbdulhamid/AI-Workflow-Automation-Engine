# AI-Workflow-Automation-Engine

An AI automation engine powered by [Temporal](https://temporal.io). It gives AI workflows durable, persistent execution.

**Module 1.1: Temporal Fundamentals.** A small Temporal application that shows durable workflow execution, activities, workers, task queues, persistent event history, and recovery after a worker crash. The activities are simulated: they use fixture data and sleeps, so there are no external APIs and no cost.

---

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

Requires Python 3.11+ (developed on 3.12) and the [Temporal CLI](https://docs.temporal.io/cli) (`brew install temporal`).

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

## Tests

```bash
pytest -v
```

- `tests/test_activities.py` uses the SDK's `ActivityEnvironment`, with no server. It covers fixture output, case-insensitive lookup, deterministic synthetic profiles, non-retryable validation and heartbeating.
- `tests/test_research_workflow.py` uses `WorkflowEnvironment.start_time_skipping()`, a real Temporal test server in which retry backoff timers are skipped. It covers:
  - a successful run and correct report fields
  - a non-retryable failure, which makes exactly 1 attempt
  - bounded retries, where an always-failing mock makes exactly 3 attempts and then the workflow fails
  - transient failures that recover on attempt 3

The first run downloads the Temporal test-server binary, so it needs network access once.

## Limitations (by design for this module)

- Activities are simulated. There are no real research sources or LLM calls.
- There is a single workflow type and task queue, with no signals, queries, child workflows or versioning yet.
- `generate_report` doesn't heartbeat, so recovering from a crash during it takes up to its 15s timeout.
- The crash-recovery experiment is manual and isn't automated in CI.
- It runs only against a local dev server, with no TLS or auth configuration.
