"""Unit tests for the registry-backed activities (ActivityEnvironment, no server)."""

from __future__ import annotations

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from app.activities.pipeline import (
    INVALID_STEP_INPUT_ERROR,
    SIMULATED_UPSTREAM_ERROR,
    analyze_research_step,
    generate_report_step,
    research_company_step,
)
from app.activities.research import INVALID_CONFIG_ERROR
from app.activities.schemas import CompanyProfile, CompanyReport, ResearchAnalysis


async def test_steps_chain_with_compatible_outputs():
    env = ActivityEnvironment()
    profile = await env.run(research_company_step, {"company_name": "Globex"})
    analysis = await env.run(analyze_research_step, profile)
    report = await env.run(generate_report_step, analysis)

    CompanyProfile.model_validate(profile)
    assert ResearchAnalysis.model_validate(analysis).profile.company_name == "Globex"
    parsed = CompanyReport.model_validate(report)
    assert parsed.title == "Company Analysis Report: Globex"
    assert "an energy company" in parsed.summary
    assert analysis["size_category"] == "enterprise"
    assert report["score"] == analysis["score"] == 100


async def test_synthetic_profiles_get_risk_flags():
    env = ActivityEnvironment()
    profile = await env.run(
        research_company_step, {"company_name": "Wayne Enterprises"}
    )
    analysis = await env.run(analyze_research_step, profile)
    assert profile["source"] == "synthetic"
    assert any("synthetic" in flag for flag in analysis["risk_flags"])


@pytest.mark.parametrize(
    ("activity_fn", "payload"),
    [
        (research_company_step, {"name": "Acme"}),
        (analyze_research_step, {"company_name": "Acme"}),
        (generate_report_step, {"profile": {}}),
    ],
)
async def test_invalid_payloads_fail_without_retry(activity_fn, payload):
    with pytest.raises(ApplicationError) as exc_info:
        await ActivityEnvironment().run(activity_fn, payload)
    assert exc_info.value.type == INVALID_STEP_INPUT_ERROR
    assert exc_info.value.non_retryable


async def test_simulated_failure_is_retryable():
    with pytest.raises(ApplicationError) as exc_info:
        await ActivityEnvironment().run(
            research_company_step, {"company_name": "simulate-failure"}
        )
    assert exc_info.value.type == SIMULATED_UPSTREAM_ERROR
    assert not exc_info.value.non_retryable


async def test_bad_step_delay_is_non_retryable(monkeypatch):
    monkeypatch.setenv("DYNAMIC_STEP_DELAY_SECONDS", "60")
    with pytest.raises(ApplicationError) as exc_info:
        await ActivityEnvironment().run(
            research_company_step, {"company_name": "Acme Corp"}
        )
    assert exc_info.value.type == INVALID_CONFIG_ERROR
    assert exc_info.value.non_retryable
