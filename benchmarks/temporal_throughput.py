"""Benchmark Temporal task queues with a fixed synthetic activity."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import platform
import resource
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from temporalio import activity, workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

_active = 0
_peak = 0


@activity.defn
async def synthetic_wait(delay_ms: int) -> float:
    global _active, _peak
    arrival = activity.info().current_attempt_scheduled_time
    seconds_in_queue = (datetime.now(UTC) - arrival).total_seconds()
    _active += 1
    _peak = max(_peak, _active)
    try:
        await asyncio.sleep(delay_ms / 1000)
        return max(0.0, seconds_in_queue * 1000)
    finally:
        _active -= 1


@workflow.defn
class ThroughputWorkflow:
    @workflow.run
    async def run(self, delay_ms: int) -> list[float]:
        started = workflow.time()
        queue_ms = await workflow.execute_activity(
            synthetic_wait, delay_ms, start_to_close_timeout=timedelta(seconds=15)
        )
        return [queue_ms, (workflow.time() - started) * 1000]


def percentiles(samples: list[float]) -> dict[str, float | None]:
    ordered = sorted(samples)
    return {
        f"p{p}": round(ordered[max(0, math.ceil(len(ordered) * p / 100) - 1)], 3)
        if ordered
        else None
        for p in (50, 95, 99)
    }


async def benchmark(
    client, *, runs: int, concurrency: int, slots: int, delay_ms: int
) -> dict:
    global _peak
    _peak = 0
    queue = f"throughput-{uuid4()}"
    accepted = []
    queued = []
    workflow_latency = []
    wall = []
    errors: dict[str, int] = {}
    limiter = asyncio.Semaphore(concurrency)

    async def job(i: int) -> None:
        async with limiter:
            t0 = perf_counter()
            try:
                handle = await client.start_workflow(
                    ThroughputWorkflow.run,
                    delay_ms,
                    id=f"{queue}-{i}",
                    task_queue=queue,
                    execution_timeout=timedelta(seconds=60),
                )
                accepted.append((perf_counter() - t0) * 1000)
                queue_ms, temporal_ms = await handle.result()
                queued.append(queue_ms)
                workflow_latency.append(temporal_ms)
                wall.append((perf_counter() - t0) * 1000)
            except Exception as exc:  # noqa: BLE001 - count independent benchmark failures
                kind = type(exc).__name__
                errors[kind] = errors.get(kind, 0) + 1

    async with Worker(
        client,
        task_queue=queue,
        workflows=[ThroughputWorkflow],
        activities=[synthetic_wait],
        max_concurrent_activities=slots,
    ):
        started = perf_counter()
        await asyncio.gather(*(job(i) for i in range(runs)))
        elapsed = perf_counter() - started
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return {
        "environment": {
            "python": platform.python_version(),
            "system": platform.system(),
            "machine": platform.machine(),
        },
        "workload": {
            "runs": runs,
            "concurrency": concurrency,
            "activity_slots": slots,
            "synthetic_delay_ms": delay_ms,
        },
        "completed": len(wall),
        "error_types": errors,
        "error_rate": (runs - len(wall)) / runs,
        "elapsed_seconds": round(elapsed, 4),
        "throughput_per_second": round(len(wall) / elapsed, 4),
        "latency_ms": {
            "acceptance": percentiles(accepted),
            "activity_queue": percentiles(queued),
            "workflow": percentiles(workflow_latency),
            "end_to_end": percentiles(wall),
        },
        "peak_active_activities": _peak,
        "peak_activity_slot_utilization": _peak / slots,
        "process_peak_rss_bytes": usage.ru_maxrss
        if sys.platform == "darwin"
        else usage.ru_maxrss * 1024,
        "provider_calls": 0,
    }


async def main(args):
    import shutil

    env = await WorkflowEnvironment.start_local(
        dev_server_existing_path=shutil.which("temporal"), dev_server_log_level="error"
    )
    try:
        result = await benchmark(
            env.client,
            runs=args.runs,
            concurrency=args.concurrency,
            slots=args.slots,
            delay_ms=args.delay_ms,
        )
    finally:
        await env.shutdown()
    serialized = json.dumps(result, indent=2)
    if args.output:
        args.output.write_text(serialized + "\n")
    print(serialized)
    return 1 if result["error_rate"] else 0


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--runs", type=int, default=100)
    cli.add_argument("--concurrency", type=int, default=10)
    cli.add_argument("--slots", type=int, default=8)
    cli.add_argument("--delay-ms", type=int, default=10)
    cli.add_argument("--output", type=Path)
    args = cli.parse_args()
    if (
        not 1 <= args.runs <= 10000
        or not 1 <= args.concurrency <= 1000
        or not 1 <= args.slots <= 1000
        or not 0 <= args.delay_ms <= 1000
    ):
        cli.error("Specify workload parameters within supported local bounds")
    raise SystemExit(asyncio.run(main(args)))
