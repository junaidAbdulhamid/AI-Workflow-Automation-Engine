"""Deterministic assertions and CI-friendly paired semantic comparisons."""

from __future__ import annotations

import json
import math
import random
import re
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
from statistics import fmean

DATASET = Path(__file__).with_name("golden_v1.json")


def load_dataset() -> tuple[dict, str]:
    raw = DATASET.read_bytes()
    data = json.loads(raw)
    ids = [case["id"] for case in data["cases"]]
    if len(set(ids)) != len(ids):
        raise ValueError("Golden dataset contains duplicate case IDs")
    return data, sha256(raw).hexdigest()


def semantic_score(output: dict, rubric: dict) -> float:
    """Reference-free hygiene plus content and grounding checks for synthetic cases."""
    findings = output.get("findings", [])
    if not output.get("summary") or not findings:
        return 0.0
    text = " ".join(
        [output.get("summary", ""), output.get("analysis", ""), *findings]
    ).casefold()
    checks = [term.casefold() in text for term in rubric.get("required_terms", [])]
    checks += [
        term.casefold() not in text for term in rubric.get("forbidden_terms", [])
    ]
    if rubric.get("check_citations"):
        known = {entry["id"] for entry in output.get("sources", [])}
        citations = set(re.findall(r"\[([\w.-]+)\]", " ".join(findings)))
        checks.append(bool(citations) and citations <= known)
    return float(fmean(checks)) if checks else 0.0


def summary(cases: list[dict]) -> dict:
    rows = defaultdict(list)
    for case in cases:
        rows[case["slice"]].append(case)

    def metrics(items: list[dict]) -> dict:
        scores = [
            item["semantic_score"]
            for item in items
            if item.get("semantic_score") is not None
        ]
        return {
            "cases": len(items),
            "infrastructure_completed": sum(
                item["infrastructure_completed"] for item in items
            ),
            "task_successes": sum(item["task_success"] for item in items),
            "semantic_n": len(scores),
            "semantic_mean": fmean(scores) if scores else None,
        }

    return {
        "aggregate": metrics(cases),
        "slices": {name: metrics(items) for name, items in sorted(rows.items())},
    }


def compare(
    candidate: dict, baseline: dict, *, max_drop: float, min_pairs: int
) -> dict:
    if candidate["dataset_sha256"] != baseline["dataset_sha256"]:
        raise ValueError("Baseline and candidate must use the same golden dataset")
    current = {entry["id"]: entry for entry in candidate["cases"]}
    prior = {entry["id"]: entry for entry in baseline["cases"]}
    if current.keys() != prior.keys():
        raise ValueError("Baseline and candidate must cover the same cases")
    if not all(item["task_success"] for item in prior.values()):
        raise ValueError("Approved baseline must pass all task and safety invariants")
    differences = [
        current[case]["semantic_score"] - old["semantic_score"]
        for case, old in sorted(prior.items())
        if old.get("semantic_score") is not None
        and current[case].get("semantic_score") is not None
    ]
    failures = [case for case, result in current.items() if not result["task_success"]]
    has_semantic = any(
        item.get("semantic_score") is not None for item in prior.values()
    )
    verdict = "pass"
    interval = None
    if has_semantic and len(differences) < min_pairs:
        verdict = "insufficient_pairs"
    elif differences:
        rng = random.Random(31415)
        means = sorted(
            fmean(rng.choices(differences, k=len(differences))) for _ in range(4000)
        )
        interval = [
            means[math.floor(0.025 * len(means))],
            means[math.ceil(0.975 * len(means)) - 1],
        ]
        if interval[1] < -max_drop:
            verdict = "regression"
        elif interval[0] < -max_drop:
            verdict = "inconclusive"
    return {
        "baseline": baseline["version"],
        "candidate": candidate["version"],
        "paired_n": len(differences),
        "paired_mean_delta": fmean(differences) if differences else None,
        "bootstrap_ci_95": interval,
        "semantic_verdict": verdict,
        "failed_cases": failures,
        "passed": not failures and verdict == "pass",
    }
