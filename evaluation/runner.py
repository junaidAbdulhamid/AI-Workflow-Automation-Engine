"""Run and compare golden evaluations. Exit nonzero on failed release gates."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit
from uuid import uuid4

from evaluation.scoring import compare, load_dataset, semantic_score, summary


def run_pytest(cases: list[dict]) -> list[dict]:
    import pytest

    paths = {
        case.get(
            "test", f"tests/test_golden_evaluation.py::test_golden_case[{case['id']}]"
        ): case
        for case in cases
    }
    observations: dict[str, dict] = {}

    class Capture:
        @pytest.hookimpl(hookwrapper=True)
        def pytest_runtest_makereport(self, item, call):
            result = yield
            if call.when == "call":
                completed = call.excinfo is None or call.excinfo.errisinstance(
                    AssertionError
                )
                result.get_result().user_properties.append(("check_ran", completed))

        def pytest_runtest_logreport(self, report):
            if report.nodeid not in paths:
                return
            state = observations.setdefault(report.nodeid, {})
            if report.when == "call":
                evidence = dict(report.user_properties)
                completed = (
                    evidence.pop("check_ran", False) or "workflow_status" in evidence
                )
                state.update(
                    evidence,
                    task_success=report.passed,
                    infrastructure_completed=completed,
                    duration_seconds=report.duration,
                )
            if report.failed or report.skipped:
                state.update(task_success=False, pytest_outcome=report.outcome)

    code = pytest.main(["-q", *paths], plugins=[Capture()])
    results = []
    for path, case in paths.items():
        observation = observations.get(path, {})
        results.append(
            {
                "id": case["id"],
                "slice": case["slice"],
                "invariants": case.get("invariants", []),
                "infrastructure_completed": False,
                "task_success": False,
                **observation,
                "test": path,
            }
        )
    if code and all(case["task_success"] for case in results):
        raise RuntimeError(f"Evaluation pytest invocation exited with {code}")
    return results


async def run_live(
    dataset: dict, cases: list[dict], api_url: str, tokens: int, cost: int
) -> list[dict]:
    """Explicit opt-in, synthetic data only, via the engine's budgeted API."""
    import httpx

    parsed = urlsplit(api_url)
    if parsed.scheme != "http" or parsed.hostname not in (
        "127.0.0.1",
        "::1",
        "localhost",
    ):
        raise ValueError("Live evaluation requires a loopback engine API")
    token = os.environ.get("EVAL_ENGINE_TOKEN")
    if not token:
        raise ValueError("Set EVAL_ENGINE_TOKEN for the local API identity")
    if not cases or any(case["slice"] != "agent_quality" for case in cases):
        raise ValueError(
            "Live evaluation accepts only the synthetic agent_quality slice"
        )
    if min(tokens, cost) < len(cases):
        raise ValueError(
            "Token and estimated-cost budgets must cover all selected cases"
        )
    results = []
    async with httpx.AsyncClient(
        base_url=api_url,
        headers={"Authorization": f"Bearer {token}"},
        timeout=8,
        trust_env=False,
    ) as client:
        create = await client.post(
            "/workflows",
            json={
                "name": f"golden-live-{uuid4().hex[:12]}",
                "definition": dataset["workflows"]["research"],
            },
        )
        create.raise_for_status()
        workflow_id = create.json()["id"]
        for case in cases:
            start = perf_counter()
            row = {
                "id": case["id"],
                "slice": case["slice"],
                "task_success": False,
                "infrastructure_completed": False,
            }
            execution_id = None
            try:
                response = await client.post(
                    f"/workflows/{workflow_id}/execute",
                    headers={"Idempotency-Key": str(uuid4())},
                    json={
                        "input": case["input"],
                        "budget": {
                            "llm_tokens": tokens // len(cases),
                            "estimated_cost_micros": cost // len(cases),
                            "tool_calls": 3,
                            "agent_iterations": 2,
                            "active_seconds": 60,
                            "lifetime_seconds": 120,
                        },
                    },
                )
                response.raise_for_status()
                execution_id = response.json()["execution_id"]
                async with asyncio.timeout(135):
                    while True:
                        status = await client.get(f"/executions/{execution_id}/result")
                        status.raise_for_status()
                        data = status.json()
                        if data["finished"]:
                            break
                        await asyncio.sleep(2)
                row.update(
                    workflow_status=data["status"], infrastructure_completed=True
                )
                if data.get("result"):
                    output = data["result"]["output"]
                    score = semantic_score(output, case["semantic"])
                    row.update(
                        semantic_score=score,
                        task_success=score >= 2 / 3
                        and all(
                            output.get(k) == v for k, v in case["expected"].items()
                        ),
                    )
            except (TimeoutError, httpx.HTTPError) as err:
                row["infrastructure_error"] = type(err).__name__
                if execution_id is not None:
                    try:
                        await client.post(f"/executions/{execution_id}/cancel")
                    except httpx.HTTPError:
                        row["cancellation_unconfirmed"] = True
            row["duration_seconds"] = perf_counter() - start
            results.append(row)
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--version", required=True, help="Candidate or baseline build identifier"
    )
    parser.add_argument("--slice", action="append", dest="slices")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--max-quality-drop", type=float, default=0.05)
    parser.add_argument("--min-quality-pairs", type=int, default=12)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--api-url", default="http://127.0.0.1:8000")
    parser.add_argument("--max-tokens", type=int)
    parser.add_argument("--max-cost-micros", type=int)
    args = parser.parse_args()
    if not 0 <= args.max_quality_drop <= 1 or args.min_quality_pairs < 2:
        parser.error("Quality threshold must be 0–1 and minimum pair count at least 2")
    dataset, digest = load_dataset()
    available = {case["slice"] for case in dataset["cases"]}
    if args.slices and not set(args.slices) <= available:
        parser.error(f"Unknown slice. Available: {', '.join(sorted(available))}")
    selected = [
        case
        for case in dataset["cases"]
        if not args.slices or case["slice"] in args.slices
    ]
    if args.live:
        if (
            args.max_tokens is None
            or args.max_cost_micros is None
            or args.max_tokens <= 0
            or args.max_cost_micros <= 0
        ):
            parser.error(
                "Live runs require positive --max-tokens and --max-cost-micros"
            )
        observations = asyncio.run(
            run_live(
                dataset, selected, args.api_url, args.max_tokens, args.max_cost_micros
            )
        )
    else:
        observations = run_pytest(selected)
    report = {
        "version": args.version,
        "dataset_version": dataset["version"],
        "dataset_sha256": digest,
        "mode": "live" if args.live else "mock",
        "cases": observations,
        **summary(observations),
    }
    passed = all(case["task_success"] for case in observations)
    if args.baseline:
        baseline = json.loads(args.baseline.read_text())
        if report["mode"] != baseline["mode"]:
            parser.error("Baseline and candidate must use the same provider mode")
        report["comparison"] = compare(
            report,
            baseline,
            max_drop=args.max_quality_drop,
            min_pairs=args.min_quality_pairs,
        )
        passed = passed and report["comparison"]["passed"]
    from app.observability.runtime import configure, count, enabled

    if enabled():
        configure()
        for case in observations:
            count(
                "engine_evaluation_cases",
                {
                    "slice": case["slice"],
                    "mode": report["mode"],
                    "task_success": "yes" if case["task_success"] else "no",
                },
            )
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps(report["aggregate"]))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
