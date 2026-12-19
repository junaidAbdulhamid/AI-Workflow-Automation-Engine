#!/usr/bin/env bash
# Start the three Module 2.2 worker pools locally, each in its own process,
# polling its own Temporal task queue. Ctrl-C stops all of them.
#
#   scripts/run_worker_pools.sh            # orchestration + llm + data
#
# The API must be started with the same queue names, so that the snapshots
# it builds route activities to these pools:
#
#   TEMPORAL_LLM_TASK_QUEUE=llm-task-queue TEMPORAL_DATA_TASK_QUEUE=data-task-queue \
#     uvicorn app.api.main:app --host 127.0.0.1 --port 8000
set -euo pipefail
cd "$(dirname "$0")/.."

export TEMPORAL_TASK_QUEUE="${TEMPORAL_TASK_QUEUE:-research-task-queue}"
export TEMPORAL_LLM_TASK_QUEUE="${TEMPORAL_LLM_TASK_QUEUE:-llm-task-queue}"
export TEMPORAL_DATA_TASK_QUEUE="${TEMPORAL_DATA_TASK_QUEUE:-data-task-queue}"
PY="${PYTHON:-.venv/bin/python}"

pids=()
for pool in orchestration llm data; do
  "$PY" -m app.temporal.worker --pools "$pool" &
  pids+=("$!")
done
trap 'kill "${pids[@]}" 2>/dev/null; wait' INT TERM
wait
