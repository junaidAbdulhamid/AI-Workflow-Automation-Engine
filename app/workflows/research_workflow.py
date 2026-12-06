"""ResearchWorkflow: orchestrates research_company -> generate_report.

Workflow code must be deterministic because Temporal rebuilds workflow state by
replaying the event history. No I/O, randomness, wall-clock time or threads here;
every side effect goes through an activity, whose result is recorded in history.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

# Activity and model modules are not workflow code; pass them through the
# workflow sandbox instead of re-importing them for every workflow run.
with workflow.unsafe.imports_passed_through():
    from app.activities.research import (
        INVALID_COMPANY_ERROR,
        INVALID_CONFIG_ERROR,
        REPORT_TIMEOUT,
        RESEARCH_TIMEOUT,
        generate_report,
        research_company,
    )
    from app.models import ResearchInput, ResearchReport

# Bounded retries: at most 3 attempts with exponential backoff (1s, 2s, ...).
ACTIVITY_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=10),
    maximum_attempts=3,
    non_retryable_error_types=[INVALID_COMPANY_ERROR, INVALID_CONFIG_ERROR],
)


@workflow.defn
class ResearchWorkflow:
    @workflow.run
    async def run(self, input: ResearchInput) -> ResearchReport:
        workflow.logger.info("ResearchWorkflow started for %r", input.company_name)

        research = await workflow.execute_activity(
            research_company,
            input,
            start_to_close_timeout=RESEARCH_TIMEOUT,
            heartbeat_timeout=timedelta(seconds=5),
            retry_policy=ACTIVITY_RETRY_POLICY,
        )

        report = await workflow.execute_activity(
            generate_report,
            research,
            start_to_close_timeout=REPORT_TIMEOUT,
            retry_policy=ACTIVITY_RETRY_POLICY,
        )

        workflow.logger.info("ResearchWorkflow completed for %r", input.company_name)
        return report
