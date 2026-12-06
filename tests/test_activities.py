from __future__ import annotations

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from app.activities.research import (
    INVALID_COMPANY_ERROR,
    INVALID_CONFIG_ERROR,
    MAX_COMPANY_NAME_LENGTH,
    generate_report,
    research_company,
    validate_delay_settings,
)
from app.models import ResearchInput


@pytest.mark.parametrize(
    "bad_name",
    [None, 42, "x" * (MAX_COMPANY_NAME_LENGTH + 1)],
    ids=["none", "not-a-string", "too-long"],
)
async def test_research_company_rejects_invalid_names_as_non_retryable(bad_name):
    with pytest.raises(ApplicationError) as exc_info:
        await ActivityEnvironment().run(research_company, ResearchInput(bad_name))
    assert exc_info.value.type == INVALID_COMPANY_ERROR
    assert exc_info.value.non_retryable


async def test_research_company_accepts_name_at_length_limit():
    name = "x" * MAX_COMPANY_NAME_LENGTH
    result = await ActivityEnvironment().run(research_company, ResearchInput(name))
    assert result.company_name == name


@pytest.mark.parametrize("bad_delay", ["abc", "-1", "nan", "inf", "30", "31"])
async def test_invalid_research_delay_is_non_retryable(monkeypatch, bad_delay):
    monkeypatch.setenv("RESEARCH_DELAY_SECONDS", bad_delay)
    with pytest.raises(ApplicationError) as exc_info:
        await ActivityEnvironment().run(research_company, ResearchInput("Acme Corp"))
    assert exc_info.value.type == INVALID_CONFIG_ERROR
    assert exc_info.value.non_retryable


@pytest.mark.parametrize(
    ("env_var", "value"),
    [("RESEARCH_DELAY_SECONDS", "30"), ("REPORT_DELAY_SECONDS", "abc")],
)
def test_validate_delay_settings_rejects_bad_config(monkeypatch, env_var, value):
    monkeypatch.setenv(env_var, value)
    with pytest.raises(ValueError, match=env_var):
        validate_delay_settings()


def test_validate_delay_settings_accepts_defaults(monkeypatch):
    monkeypatch.delenv("RESEARCH_DELAY_SECONDS")
    monkeypatch.delenv("REPORT_DELAY_SECONDS")
    validate_delay_settings()


async def test_research_company_returns_fixture():
    result = await ActivityEnvironment().run(
        research_company, ResearchInput("Acme Corp")
    )
    assert result.company_name == "Acme Corp"
    assert result.industry == "Industrial Manufacturing"
    assert result.source == "fixture"


async def test_research_company_fixture_lookup_is_case_insensitive():
    result = await ActivityEnvironment().run(
        research_company, ResearchInput("  initech ")
    )
    assert result.company_name == "Initech"


async def test_research_company_unknown_company_is_deterministic():
    env = ActivityEnvironment()
    first = await env.run(research_company, ResearchInput("Wayne Enterprises"))
    second = await env.run(research_company, ResearchInput("Wayne Enterprises"))
    assert first == second
    assert first.source == "synthetic"
    assert first.company_name == "Wayne Enterprises"


async def test_research_company_rejects_blank_name_as_non_retryable():
    with pytest.raises(ApplicationError) as exc_info:
        await ActivityEnvironment().run(research_company, ResearchInput("   "))
    assert exc_info.value.type == INVALID_COMPANY_ERROR
    assert exc_info.value.non_retryable


async def test_research_company_heartbeats(monkeypatch):
    monkeypatch.setenv("RESEARCH_DELAY_SECONDS", "0.3")
    env = ActivityEnvironment()
    heartbeats: list = []
    env.on_heartbeat = lambda *details: heartbeats.append(details)
    await env.run(research_company, ResearchInput("Globex"))
    assert len(heartbeats) >= 1


async def test_generate_report_formats_research():
    env = ActivityEnvironment()
    research = await env.run(research_company, ResearchInput("Globex"))
    report = await env.run(generate_report, research)
    assert report.company_name == "Globex"
    assert report.title == "Company Research Report: Globex"
    assert "48,000 employees" in report.summary
    assert "Key facts:" in report.body
    assert "grid-scale storage" in report.body
