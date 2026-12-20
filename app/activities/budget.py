"""Budget scope and admission control for worker activity attempts."""

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID, uuid4

from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.worker import (
    ActivityInboundInterceptor,
    ExecuteActivityInput,
    Interceptor,
)

from app.activities.persistence import session_factory
from app.db import budgets
from app.integrations.errors import IntegrationError
from app.workflows.control_types import (
    BUDGET_EXHAUSTED,
    BUDGET_PAYLOAD_KEY,
    EXECUTION_WORKFLOW_PREFIX,
)


@dataclass(frozen=True)
class ActivityBudget:
    execution_id: UUID
    limits: dict

    async def reserve(self, **amounts: int) -> str:
        reservation_id = str(uuid4())
        try:
            async with session_factory().begin() as session:
                await budgets.reserve(
                    session, self.execution_id, reservation_id, amounts
                )
        except budgets.BudgetExceeded as err:
            raise IntegrationError(
                BUDGET_EXHAUSTED, str(err), retryable=False
            ) from None
        return reservation_id

    async def reconcile(self, reservation_id: str, **amounts: int) -> None:
        async with session_factory().begin() as session:
            exceeded = await budgets.reconcile(
                session,
                self.execution_id,
                reservation_id,
                amounts,
            )
        if exceeded:
            raise IntegrationError(
                BUDGET_EXHAUSTED,
                "Reported usage exceeded the execution budget",
                retryable=False,
            )


current_budget: ContextVar[ActivityBudget | None] = ContextVar(
    "execution_budget", default=None
)


async def charge_tool(external: bool) -> None:
    budget = current_budget.get()
    if budget is not None:
        await budget.reserve(
            tool_calls=1,
            estimated_cost_micros=budget.limits["external_tool_micros"]
            if external
            else 0,
        )


def activity_budget_error(message: str) -> ApplicationError:
    return ApplicationError(message, type=BUDGET_EXHAUSTED, non_retryable=True)


class BudgetActivityInterceptor(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput):
        if (
            not input.args
            or not isinstance(input.args[0], dict)
            or BUDGET_PAYLOAD_KEY not in input.args[0]
        ):
            return await super().execute_activity(input)
        payload = dict(input.args[0])
        budget_id = payload.pop(BUDGET_PAYLOAD_KEY)
        info = activity.info()
        try:
            execution_id = UUID(budget_id)
            if (
                info.workflow_id is None
                or info.workflow_id.split("/")[0]
                != f"{EXECUTION_WORKFLOW_PREFIX}{execution_id}"
            ):
                raise ValueError("Invalid budget scope")
        except (ValueError, AttributeError, TypeError):
            raise activity_budget_error("Invalid execution budget scope") from None
        input.args = [payload, *input.args[1:]]
        lease = str(uuid4())
        assert info.start_to_close_timeout is not None
        try:
            async with session_factory().begin() as session:
                limits, remaining, reason = await budgets.open_lease(
                    session,
                    execution_id,
                    lease,
                    info.start_to_close_timeout.total_seconds(),
                )
        except budgets.BudgetExceeded as err:
            raise activity_budget_error(str(err)) from None
        token = current_budget.set(ActivityBudget(execution_id, limits))
        try:
            async with asyncio.timeout(
                remaining if reason != "activity time" else None
            ) as timeout:
                try:
                    return await super().execute_activity(input)
                except IntegrationError as err:
                    if err.error_type == BUDGET_EXHAUSTED:
                        raise activity_budget_error(str(err)) from None
                    raise
        except TimeoutError:
            if timeout.expired():
                raise activity_budget_error(
                    f"Execution {reason} budget exhausted"
                ) from None
            raise
        finally:
            current_budget.reset(token)
            async with session_factory().begin() as session:
                await budgets.close_lease(session, execution_id, lease)


class BudgetInterceptor(Interceptor):
    def intercept_activity(
        self, next: ActivityInboundInterceptor
    ) -> ActivityInboundInterceptor:
        return BudgetActivityInterceptor(next)
