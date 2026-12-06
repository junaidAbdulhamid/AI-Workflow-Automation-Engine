from __future__ import annotations

from temporalio.exceptions import ActivityError, ApplicationError, RetryState

from app.config import TemporalSettings
from scripts.start_workflow import describe_failure, make_workflow_id, workflow_url


def test_workflow_id_is_unique_and_slugged():
    first = make_workflow_id("Acme Corp")
    second = make_workflow_id("Acme Corp")
    assert first.startswith("research-acme-corp-")
    assert first != second


def test_workflow_id_is_bounded_for_long_names():
    assert len(make_workflow_id("x" * 2000)) <= len("research--") + 50 + 8


def test_workflow_id_falls_back_for_non_ascii_names():
    assert make_workflow_id("日本電信電話").startswith("research-company-")


def test_describe_failure_includes_root_cause():
    root = ApplicationError(
        "Company name must not be empty", type="InvalidCompanyError"
    )
    err = ActivityError(
        "Activity task failed",
        scheduled_event_id=5,
        started_event_id=6,
        identity="test",
        activity_type="research_company",
        activity_id="1",
        retry_state=RetryState.NON_RETRYABLE_FAILURE,
    )
    err.__cause__ = root
    assert describe_failure(err) == (
        "Activity task failed: Company name must not be empty"
    )


def test_workflow_url_escapes_custom_ids():
    url = workflow_url(TemporalSettings(), "my id/with slash")
    assert url.endswith("/workflows/my%20id%2Fwith%20slash")
