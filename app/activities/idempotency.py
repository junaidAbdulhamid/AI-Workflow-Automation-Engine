"""Stable operation identities and the deduplication ledger.

Operation identity
------------------
``operation_key()`` is ``<workflow id>/<activity id>``. Both are identical on
every retry of the same activity. DynamicWorkflow uses the step ID as the
activity ID (``compensate:<step id>`` for compensations; executions that
started compensating before this change keep ``compensate-<step id>``), and its workflow ID
is ``dynamic-execution-<execution id>``, so the key names exactly one logical
operation of one execution. It deliberately ignores the attempt number and
the run ID.

Ledger
------
``claim`` inserts the ledger row for a key if it is missing and then locks it
(``SELECT ... FOR UPDATE``) for the rest of the caller's transaction. Two
attempts of the same operation, such as a timed-out "zombie" attempt still
running beside its retry, are therefore serialised on that row. The caller
performs its database side effect and updates the ledger row in the **same
transaction**, so the side effect and its deduplication record commit (or
roll back) together.

External operations cannot share our transaction. For those the ledger
records intent (``pending``) before the call and the outcome after it. A
``pending`` row found by a later attempt means the outcome is ambiguous, and
it is reconciled with the provider (see ``app/activities/notify.py``).
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.db.models import OP_COMPENSATED, OP_PENDING, OperationRecord
from app.integrations.errors import IDEMPOTENCY_CONFLICT, OPERATION_COMPENSATED

# Placeholder request hash for a ledger row created by a compensation before
# its forward operation ever ran (a tombstone).
TOMBSTONE_HASH = "0" * 64


def operation_key(activity_id: str | None = None) -> str:
    """The operation identity of the running activity (or a sibling one).

    ``activity_id`` names another activity of the same workflow execution,
    which is how a compensation finds the forward operation it undoes.
    """
    info = activity.info()
    return f"{info.workflow_id}/{activity_id or info.activity_id}"


def provider_idempotency_key(key: str) -> str:
    """A compact key for external providers (which limit key length)."""
    return "wfe-" + hashlib.sha256(key.encode()).hexdigest()[:40]


def request_hash(payload: Any) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


async def claim(
    session: AsyncSession,
    *,
    key: str,
    operation_type: str,
    req_hash: str,
    attempt: int,
) -> tuple[OperationRecord, bool]:
    """Get the ledger row for ``key``, creating it as ``pending`` if missing.

    Returns ``(row, created)``. The row is locked until the transaction ends.
    Raises a non-retryable ``OperationCompensated`` if a compensation already
    claimed this operation, and ``IdempotencyConflict`` if the key was used
    for a different request (e.g. a workflow reset with changed input).
    """
    inserted = await session.execute(
        insert(OperationRecord)
        .values(
            operation_key=key,
            operation_type=operation_type,
            request_hash=req_hash,
            status=OP_PENDING,
            last_attempt=attempt,
        )
        .on_conflict_do_nothing(index_elements=[OperationRecord.operation_key])
        .returning(OperationRecord.operation_key)
    )
    created = inserted.scalar_one_or_none() is not None
    row = (
        await session.execute(
            select(OperationRecord)
            .where(OperationRecord.operation_key == key)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one()
    if row.status == OP_COMPENSATED:
        raise ApplicationError(
            f"Operation {key} was already compensated; it will not be performed",
            type=OPERATION_COMPENSATED,
            non_retryable=True,
        )
    if row.request_hash != req_hash:
        raise ApplicationError(
            f"Operation {key} was already recorded with a different request",
            type=IDEMPOTENCY_CONFLICT,
            non_retryable=True,
        )
    if not created:
        row.last_attempt = max(row.last_attempt, attempt)
    return row, created


async def mark_compensated(
    session: AsyncSession, *, key: str, operation_type: str
) -> str | None:
    """Mark a forward operation compensated; return its previous status.

    Creates a tombstone row if the forward operation never claimed its key,
    so a late (zombie) attempt of it is refused by ``claim``.

    Order matters. The INSERT comes first: if a forward transaction has
    inserted the row but not committed, the INSERT waits for it, so the
    SELECT that follows sees the committed outcome and locks it.
    """
    inserted = await session.execute(
        insert(OperationRecord)
        .values(
            operation_key=key,
            operation_type=operation_type,
            request_hash=TOMBSTONE_HASH,
            status=OP_COMPENSATED,
            last_attempt=1,
        )
        .on_conflict_do_nothing(index_elements=[OperationRecord.operation_key])
        .returning(OperationRecord.operation_key)
    )
    if inserted.scalar_one_or_none() is not None:
        return None  # the forward operation never claimed its key
    row = (
        await session.execute(
            select(OperationRecord)
            .where(OperationRecord.operation_key == key)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one()
    previous = row.status
    row.status = OP_COMPENSATED
    return previous
