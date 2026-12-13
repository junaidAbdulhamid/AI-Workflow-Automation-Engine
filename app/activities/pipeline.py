"""Simulated activities for DynamicWorkflow pipelines.

These are reached only through the allowlisted registry (app/registry). At the
Temporal boundary they take and return plain JSON objects (dicts), so the
generic workflow can chain them without knowing their types; inside, every
payload is validated against its Pydantic schema.

Temporal activity type names are namespaced ("dynamic.*") so they never clash
with Module 1.1's ResearchWorkflow activities on the same worker.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import timedelta
from typing import TypeVar

from pydantic import BaseModel, ValidationError
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.activities.research import (
    INVALID_CONFIG_ERROR,
    lookup_company,
    read_delay,
    simulate_work,
)
from app.activities.schemas import (
    CompanyProfile,
    CompanyReport,
    ResearchAnalysis,
    ResearchCompanyInput,
)

INVALID_STEP_INPUT_ERROR = "InvalidStepInput"
SIMULATED_UPSTREAM_ERROR = "SimulatedUpstreamError"

# Company name that makes research_company fail on every attempt (retryable),
# for exercising failure handling and bounded retries without mocks.
SIMULATE_FAILURE_COMPANY = "simulate-failure"

STEP_DELAY_ENV = "DYNAMIC_STEP_DELAY_SECONDS"
DEFAULT_STEP_DELAY = 2.0
# Every registered step timeout is at least 15s, so any delay below this fits.
MAX_STEP_DELAY = timedelta(seconds=10)

M = TypeVar("M", bound=BaseModel)


def validate_step_delay_setting() -> None:
    """Fail fast at worker startup on a bad DYNAMIC_STEP_DELAY_SECONDS."""
    read_delay(STEP_DELAY_ENV, DEFAULT_STEP_DELAY, MAX_STEP_DELAY)


def _parse(model: type[M], payload: object) -> M:
    try:
        return model.model_validate(payload)
    except ValidationError as err:
        raise ApplicationError(
            f"Invalid input for {activity.info().activity_type}: "
            f"{err.error_count()} validation error(s)",
            err.errors(include_url=False, include_input=False, include_context=False),
            type=INVALID_STEP_INPUT_ERROR,
            non_retryable=True,
        ) from None


async def _simulate_step(label: str) -> None:
    try:
        delay = read_delay(STEP_DELAY_ENV, DEFAULT_STEP_DELAY, MAX_STEP_DELAY)
    except ValueError as err:
        raise ApplicationError(
            str(err), type=INVALID_CONFIG_ERROR, non_retryable=True
        ) from None
    await simulate_work(delay, label)


@activity.defn(name="dynamic.research_company")
async def research_company_step(payload: dict) -> dict:
    data = _parse(ResearchCompanyInput, payload)
    activity.logger.info("dynamic.research_company attempt %d", activity.info().attempt)
    await _simulate_step("researching")
    if data.company_name.lower() == SIMULATE_FAILURE_COMPANY:
        raise ApplicationError(
            "Simulated upstream research outage", type=SIMULATED_UPSTREAM_ERROR
        )
    profile = CompanyProfile(**asdict(lookup_company(data.company_name)))
    return profile.model_dump(mode="json")


@activity.defn(name="dynamic.analyze_research")
async def analyze_research_step(payload: dict) -> dict:
    profile = _parse(CompanyProfile, payload)
    await _simulate_step("analyzing")

    if profile.employees < 1_000:
        size = "small"
    elif profile.employees < 10_000:
        size = "mid-market"
    else:
        size = "enterprise"

    risk_flags = []
    if profile.source == "synthetic":
        risk_flags.append("Profile is synthetic; verify with primary sources.")
    if size == "small":
        risk_flags.append("Limited scale may constrain delivery capacity.")

    # Deterministic score: scale, track record and data quality.
    score = {"small": 20, "mid-market": 35, "enterprise": 50}[size]
    score += 30 if profile.founded < 1980 else 15
    score += 20 if profile.source == "fixture" else 0
    analysis = ResearchAnalysis(
        profile=profile,
        size_category=size,
        score=min(score, 100),
        highlights=profile.key_facts[:2],
        risk_flags=risk_flags,
    )
    return analysis.model_dump(mode="json")


@activity.defn(name="dynamic.generate_report")
async def generate_report_step(payload: dict) -> dict:
    analysis = _parse(ResearchAnalysis, payload)
    await _simulate_step("writing report")

    p = analysis.profile
    industry = p.industry.lower()
    article = "an" if industry[:1] in "aeiou" else "a"
    summary = (
        f"{p.company_name} is {article} {industry} company headquartered in "
        f"{p.headquarters} with roughly {p.employees:,} employees "
        f"({analysis.size_category}). Score: {analysis.score}/100."
    )
    highlights = "\n".join(f"- {h}" for h in analysis.highlights) or "- None"
    risks = "\n".join(f"- {r}" for r in analysis.risk_flags) or "- None identified"
    body = f"{summary}\n\nHighlights:\n{highlights}\n\nRisks:\n{risks}"
    report = CompanyReport(
        company_name=p.company_name,
        title=f"Company Analysis Report: {p.company_name}",
        summary=summary,
        body=body,
        score=analysis.score,
    )
    return report.model_dump(mode="json")
