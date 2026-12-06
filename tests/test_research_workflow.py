"""Workflow integration tests against Temporal's time-skipping test server."""

from __future__ import annotations

import uuid

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from app.activities.research import (
    INVALID_COMPANY_ERROR,
    generate_report,
    research_company,
)
from app.models import CompanyResearch, ResearchInput, ResearchReport
from app.workflows.research_workflow import ResearchWorkflow


async def _run(
    env: WorkflowEnvironment, activities: list, company: str
) -> ResearchReport:
    task_queue = f"test-{uuid.uuid4()}"
    async with Worker(
        env.client,
        task_queue=task_queue,
        workflows=[ResearchWorkflow],
        activities=activities,
    ):
        return await env.client.execute_workflow(
            ResearchWorkflow.run,
            ResearchInput(company),
            id=f"wf-{uuid.uuid4()}",
            task_queue=task_queue,
        )


async def test_workflow_success_returns_correct_report(workflow_env):
    report = await _run(workflow_env, [research_company, generate_report], "Acme Corp")
    assert report.company_name == "Acme Corp"
    assert report.title == "Company Research Report: Acme Corp"
    assert "is an industrial manufacturing company" in report.summary
    assert "Phoenix, AZ" in report.summary
    assert "12,500 employees" in report.summary


async def test_workflow_fails_fast_on_non_retryable_error(workflow_env):
    attempts: list[int] = []

    @activity.defn(name="research_company")
    async def tracked_research(input: ResearchInput) -> CompanyResearch:
        attempts.append(activity.info().attempt)
        return await research_company(input)

    with pytest.raises(WorkflowFailureError) as exc_info:
        await _run(workflow_env, [tracked_research, generate_report], "   ")

    activity_err = exc_info.value.cause
    assert isinstance(activity_err, ActivityError)
    assert isinstance(activity_err.cause, ApplicationError)
    assert activity_err.cause.type == INVALID_COMPANY_ERROR
    assert attempts == [1]  # non-retryable: never retried


async def test_workflow_retries_are_bounded(workflow_env):
    attempts: list[int] = []

    @activity.defn(name="research_company")
    async def always_failing(input: ResearchInput) -> CompanyResearch:
        attempts.append(activity.info().attempt)
        raise RuntimeError("simulated upstream outage")

    with pytest.raises(WorkflowFailureError) as exc_info:
        await _run(workflow_env, [always_failing, generate_report], "Acme Corp")

    assert isinstance(exc_info.value.cause, ActivityError)
    assert "simulated upstream outage" in str(exc_info.value.cause.cause)
    assert attempts == [1, 2, 3]  # maximum_attempts=3


async def test_workflow_recovers_from_transient_failures(workflow_env):
    attempts: list[int] = []

    @activity.defn(name="research_company")
    async def flaky_research(input: ResearchInput) -> CompanyResearch:
        attempt = activity.info().attempt
        attempts.append(attempt)
        if attempt < 3:
            raise RuntimeError(f"transient failure on attempt {attempt}")
        return await research_company(input)

    report = await _run(workflow_env, [flaky_research, generate_report], "Globex")
    assert attempts == [1, 2, 3]
    assert report.company_name == "Globex"
    assert "48,000 employees" in report.summary
