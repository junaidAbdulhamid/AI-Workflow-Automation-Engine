"""Simulated activities for the research workflow.

Activities are where side effects belong (network calls, LLMs, databases). Here
they are simulated with sleeps and deterministic fixture data so the module can
run offline and without paid APIs.

Activities may be executed more than once (retries after failure, timeout or a
worker crash), so they must be safe to repeat. These are pure functions of their
input, which makes them trivially idempotent.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import os
from datetime import timedelta

from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.models import CompanyResearch, ResearchInput, ResearchReport

# Non-retryable error types: retrying cannot fix bad input or bad configuration.
INVALID_COMPANY_ERROR = "InvalidCompanyError"
INVALID_CONFIG_ERROR = "InvalidConfigError"

MAX_COMPANY_NAME_LENGTH = 200

# start_to_close timeouts, used by the workflow and to bound the simulated delays.
RESEARCH_TIMEOUT = timedelta(seconds=30)
REPORT_TIMEOUT = timedelta(seconds=15)
DEFAULT_RESEARCH_DELAY = 10.0
DEFAULT_REPORT_DELAY = 3.0

_FIXTURES: dict[str, dict] = {
    "acme corp": {
        "company_name": "Acme Corp",
        "industry": "Industrial Manufacturing",
        "headquarters": "Phoenix, AZ",
        "employees": 12_500,
        "founded": 1949,
        "key_facts": [
            "Leading supplier of general-purpose industrial equipment.",
            "Operates 14 manufacturing plants across North America.",
            "Recently launched a predictive-maintenance product line.",
        ],
    },
    "globex": {
        "company_name": "Globex",
        "industry": "Energy",
        "headquarters": "Cypress Creek, OR",
        "employees": 48_000,
        "founded": 1972,
        "key_facts": [
            "Diversified energy conglomerate with global operations.",
            "Investing heavily in grid-scale storage.",
            "Publicly traded since 1988.",
        ],
    },
    "initech": {
        "company_name": "Initech",
        "industry": "Software",
        "headquarters": "Austin, TX",
        "employees": 850,
        "founded": 1994,
        "key_facts": [
            "Provides banking software and Y2K remediation services.",
            "Known for its rigorous TPS reporting process.",
            "Mid-market customer base in financial services.",
        ],
    },
}

_INDUSTRIES = ["Software", "Healthcare", "Retail", "Logistics", "Fintech", "Media"]
_CITIES = ["New York, NY", "Chicago, IL", "Seattle, WA", "Boston, MA", "Denver, CO"]


def validate_company_name(raw: object) -> str:
    """Return the cleaned company name or raise ValueError.

    Shared by the CLI (reject before starting a workflow) and the activity
    (defence for clients that bypass the CLI). The length cap keeps payloads,
    which are copied into each activity result and the event history, small.
    """
    if not isinstance(raw, str):
        raise ValueError(f"Company name must be a string, got {type(raw).__name__}")
    name = raw.strip()
    if not name:
        raise ValueError("Company name must not be empty")
    if len(name) > MAX_COMPANY_NAME_LENGTH:
        raise ValueError(
            f"Company name is {len(name)} characters; "
            f"the maximum is {MAX_COMPANY_NAME_LENGTH}"
        )
    return name


def read_delay(env_var: str, default: float, timeout: timedelta) -> float:
    """Read a simulated delay from the environment, or raise ValueError.

    The delay must be a finite number from 0 up to (but not including) the
    activity's start_to_close timeout; otherwise every attempt would time out.
    """
    raw = os.getenv(env_var, str(default))
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{env_var}={raw!r} is not a number") from None
    limit = timeout.total_seconds()
    if not (math.isfinite(value) and 0 <= value < limit):
        raise ValueError(
            f"{env_var}={raw!r} must be >= 0 and < {limit:g} "
            f"(the activity's start_to_close timeout)"
        )
    return value


def validate_delay_settings() -> None:
    """Fail fast at worker startup on bad delay configuration."""
    read_delay("RESEARCH_DELAY_SECONDS", DEFAULT_RESEARCH_DELAY, RESEARCH_TIMEOUT)
    read_delay("REPORT_DELAY_SECONDS", DEFAULT_REPORT_DELAY, REPORT_TIMEOUT)


def _activity_delay(env_var: str, default: float, timeout: timedelta) -> float:
    """read_delay, reported as a non-retryable activity failure.

    Read at call time so tests can override it. A retry cannot fix bad config.
    """
    try:
        return read_delay(env_var, default, timeout)
    except ValueError as err:
        raise ApplicationError(
            str(err), type=INVALID_CONFIG_ERROR, non_retryable=True
        ) from None


def _synthetic_profile(name: str) -> CompanyResearch:
    """Deterministic pseudo-profile derived from the company name (no randomness)."""
    digest = int(hashlib.sha256(name.lower().encode()).hexdigest(), 16)
    industry = _INDUSTRIES[digest % len(_INDUSTRIES)]
    return CompanyResearch(
        company_name=name,
        industry=industry,
        headquarters=_CITIES[(digest >> 8) % len(_CITIES)],
        employees=50 + (digest >> 16) % 20_000,
        founded=1950 + (digest >> 32) % 70,
        key_facts=[
            f"{name} operates in the {industry.lower()} sector.",
            "No curated fixture exists; this profile is synthetic.",
        ],
        source="synthetic",
    )


def lookup_company(name: str) -> CompanyResearch:
    """Fixture profile for known companies, deterministic synthetic otherwise."""
    fixture = _FIXTURES.get(name.lower())
    return CompanyResearch(**fixture) if fixture else _synthetic_profile(name)


async def simulate_work(total_seconds: float, label: str) -> None:
    """Sleep in 1s steps, heartbeating after each one (must run in an activity).

    If the worker dies, missed heartbeats let the server detect it after
    heartbeat_timeout instead of waiting for the full start_to_close_timeout.
    """
    elapsed = 0.0
    while elapsed < total_seconds:
        step = min(1.0, total_seconds - elapsed)
        await asyncio.sleep(step)
        elapsed += step
        activity.heartbeat(f"{label} {elapsed:.0f}/{total_seconds:.0f}s")


@activity.defn
async def research_company(input: ResearchInput) -> CompanyResearch:
    activity.logger.info(
        "research_company started (attempt %d)", activity.info().attempt
    )
    try:
        name = validate_company_name(input.company_name)
    except ValueError as err:
        # Retrying cannot fix bad input, so tell Temporal not to retry.
        raise ApplicationError(
            str(err), type=INVALID_COMPANY_ERROR, non_retryable=True
        ) from None

    # Simulate slow external research, heartbeating each second.
    total = _activity_delay(
        "RESEARCH_DELAY_SECONDS", DEFAULT_RESEARCH_DELAY, RESEARCH_TIMEOUT
    )
    await simulate_work(total, "researched")

    result = lookup_company(name)
    activity.logger.info("research_company finished for %r", name)
    return result


@activity.defn
async def generate_report(research: CompanyResearch) -> ResearchReport:
    activity.logger.info(
        "generate_report started for %r (attempt %d)",
        research.company_name,
        activity.info().attempt,
    )
    await asyncio.sleep(
        _activity_delay("REPORT_DELAY_SECONDS", DEFAULT_REPORT_DELAY, REPORT_TIMEOUT)
    )

    industry = research.industry.lower()
    article = "an" if industry[:1] in "aeiou" else "a"
    summary = (
        f"{research.company_name} is {article} {industry} company "
        f"headquartered in {research.headquarters}, founded in {research.founded}, "
        f"with roughly {research.employees:,} employees."
    )
    facts = "\n".join(f"- {fact}" for fact in research.key_facts)
    body = f"{summary}\n\nKey facts:\n{facts}\n\nData source: {research.source}"
    return ResearchReport(
        company_name=research.company_name,
        title=f"Company Research Report: {research.company_name}",
        summary=summary,
        body=body,
    )
