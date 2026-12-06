# CLAUDE.md

## Project Overview
A modular automation workflow engine powered by **Temporal** that maintains **persistent memory** across long-running agentic workflows.

## Commands (Run After Every Change)
- **Format:** `[e.g., ruff format . / npm run format]` *(Run first to prevent lint noise)*
- **Lint & Typecheck:** `[e.g., ruff check . && mypy . / npm run check]`
- **Single Test:** `[e.g., pytest path/to/test_file.py / npx vitest run path/to/file.test.ts]`

## Module Architecture & Boundaries
Work is strictly split into isolated modules. Respect boundaries and avoid cross-module imports outside defined interfaces:
- `workflows/` — Temporal workflow definitions (orchestration, signals, queries, timers).
- `activities/` — Temporal activities (LLM calls, tool execution, external APIs, DB I/O).
- `memory/` — Persistent memory layer (short-term state, vector/episodic retrieval, context compaction).
- `agents/` — Prompt templates, tool schemas, and reasoning loops (pure logic, decoupled from Temporal).
- `workers/` — Worker registration, task queues, and client entrypoints.

## Critical Temporal & Agent Guardrails
- **Strict Workflow Determinism:** Never perform I/O, network/LLM calls, random number generation, or system clock reads (`datetime.now()` / `Date.now()`) inside `workflows/`. Always delegate side effects to `activities/` and use Temporal's deterministic clock/sleep APIs.
- **Prevent History Bloat:** Never store full LLM chat histories, large tool payloads, or raw embeddings inside workflow state. Persist heavy payloads in `memory/` via an activity and pass lightweight references/IDs in workflow variables.
- **Idempotent Activities:** Design all activities (especially memory writes and external tool actions) to be safe on automatic Temporal retries.
- **Replay Safety:** Before modifying existing workflow logic or adding steps, account for in-flight executions (use Temporal patching/versioning if changing execution paths).

## Coding & Workflow Discipline
- **Think Before Coding:** State assumptions clearly. If a change spans multiple modules or alters workflow contracts (signals/queries/payloads), pause and confirm the interface before writing code.
- **Surgical Edits:** Only modify files inside the target module for the current task. Do not refactor unrelated modules.
- **Module-Scoped Rules:** Read module-specific `README.md` or `CLAUDE.md` files (e.g., `memory/CLAUDE.md`) before modifying that directory.

## Output
 - **After completing module succesfully, run tge /code-analyzer command to make sure that everything is working properly and there i sno breaks in the code