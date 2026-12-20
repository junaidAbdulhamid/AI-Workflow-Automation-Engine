"""Atomic execution-wide resource reservations and active-time leases."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import BudgetReservation, ExecutionBudget


class BudgetExceeded(Exception):
    pass


async def locked_budget(session: AsyncSession, execution_id: UUID) -> ExecutionBudget:
    budget = await session.get(ExecutionBudget, execution_id, with_for_update=True)
    if budget is None:
        raise BudgetExceeded("Execution budget is unavailable")
    return budget


async def reserve(
    session: AsyncSession,
    execution_id: UUID,
    reservation_id: str,
    amounts: dict[str, int],
) -> dict:
    budget = await locked_budget(session, execution_id)
    existing = await session.get(BudgetReservation, (execution_id, reservation_id))
    if existing is not None:
        if existing.reserved != amounts:
            raise ValueError("Reservation identity was reused with different amounts")
        return budget.limits
    charged = dict(budget.charged)
    for resource, amount in amounts.items():
        if amount < 0:
            raise ValueError("Negative resource reservation")
        total = charged.get(resource, 0) + amount
        limit = budget.limits.get(resource)
        if limit is not None and total > limit:
            raise BudgetExceeded(f"Execution {resource} budget exhausted")
        charged[resource] = total
    budget.charged = charged
    session.add(
        BudgetReservation(
            execution_id=execution_id, reservation_id=reservation_id, reserved=amounts
        )
    )
    return budget.limits


async def reconcile(
    session: AsyncSession,
    execution_id: UUID,
    reservation_id: str,
    actual: dict[str, int],
) -> bool:
    budget = await locked_budget(session, execution_id)
    item = await session.get(BudgetReservation, (execution_id, reservation_id))
    if item is None:
        raise ValueError("Unknown budget reservation")
    if item.actual is not None:
        if item.actual != actual:
            raise ValueError("Conflicting reservation reconciliation")
        return False
    if item.reserved.keys() != actual.keys() or any(n < 0 for n in actual.values()):
        raise ValueError("Invalid actual resource usage")
    charged = dict(budget.charged)
    for resource, amount in actual.items():
        charged[resource] += amount - item.reserved[resource]
    item.actual = actual
    budget.charged = charged
    return any(
        budget.limits.get(resource) is not None and total > budget.limits[resource]
        for resource, total in charged.items()
    )


def _account(budget: ExecutionBudget, now: datetime) -> dict:
    leases = dict(budget.leases)
    if leases and budget.active_since is not None:
        end = min(now.timestamp(), max(leases.values()))
        budget.active_ms += max(
            0, round((end - budget.active_since.timestamp()) * 1000)
        )
    leases = {key: expiry for key, expiry in leases.items() if expiry > now.timestamp()}
    budget.active_since = now if leases else None
    budget.leases = leases
    return leases


async def open_lease(
    session: AsyncSession, execution_id: UUID, key: str, activity_seconds: float
) -> tuple[dict, float, str]:
    budget = await locked_budget(session, execution_id)
    now = await session.scalar(select(func.clock_timestamp()))
    assert now is not None
    leases = _account(budget, now)
    budget.started_at = budget.started_at or now
    limits = budget.limits
    available = [
        (activity_seconds, "activity time"),
        ((limits["active_seconds"] * 1000 - budget.active_ms) / 1000, "active time")
        if limits.get("active_seconds") is not None
        else (float("inf"), "active time"),
        (
            limits["lifetime_seconds"] - (now - budget.started_at).total_seconds(),
            "lifetime",
        )
        if limits.get("lifetime_seconds") is not None
        else (float("inf"), "lifetime"),
    ]
    remaining, reason = min(available)
    if remaining <= 0:
        raise BudgetExceeded(f"Execution {reason} budget exhausted")
    budget.leases = {**leases, key: now.timestamp() + remaining}
    budget.active_since = now
    return limits, remaining, reason


async def close_lease(session: AsyncSession, execution_id: UUID, key: str) -> None:
    budget = await locked_budget(session, execution_id)
    now = await session.scalar(select(func.clock_timestamp()))
    assert now is not None
    leases = _account(budget, now)
    leases.pop(key, None)
    budget.leases = leases
    budget.active_since = now if leases else None
