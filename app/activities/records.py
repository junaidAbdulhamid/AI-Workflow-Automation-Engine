"""Database side effects with atomic deduplication (Saga example).

``records.save_report`` writes a ``saved_reports`` row. ``records.delete_report``
is its registered compensation. Both run their side effect and their ledger
update in one PostgreSQL transaction, so a retry can never duplicate the row,
and a crash can never leave a row without its ledger entry (or the reverse).

The compensation also handles an *ambiguous* forward step, one that failed or
was cancelled after it may have committed. It tombstones the forward
operation's ledger row before deleting, so a late (zombie) attempt of the
forward step that runs after the compensation is refused instead of
re-creating the row.
"""

from __future__ import annotations

import uuid
from typing import cast

from sqlalchemy import CursorResult, delete
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.activities.common import (
    dump_step_output,
    parse_step_input,
    raise_for_unexpected,
)
from app.activities.idempotency import (
    claim,
    mark_compensated,
    operation_key,
    request_hash,
)
from app.activities.persistence import session_factory
from app.activities.saga_schemas import (
    CompensationRequest,
    CompensationResult,
    SaveReportInput,
    SaveReportOutput,
)
from app.db.models import OP_SUCCEEDED, SavedReport

SAVE_REPORT_TYPE = "records.save_report.v1"
DELETE_REPORT_TYPE = "records.delete_report.v1"

# Record IDs derive from the operation key: a retry computes the same ID.
_RECORD_NAMESPACE = uuid.UUID("3f8a1c7e-2b4d-4e6f-9a1b-5c7d9e0f1a2b")


@activity.defn(name=SAVE_REPORT_TYPE)
async def save_report_activity(payload: dict) -> dict:
    data = parse_step_input(SaveReportInput, payload)
    info = activity.info()
    key = operation_key()
    try:
        async with session_factory()() as session, session.begin():
            row, created = await claim(
                session,
                key=key,
                operation_type=SAVE_REPORT_TYPE,
                req_hash=request_hash(data.model_dump()),
                attempt=info.attempt,
            )
            if row.status == OP_SUCCEEDED and row.result is not None:
                activity.logger.info("records.save_report: duplicate of %s", key)
                return row.result
            record_id = uuid.uuid5(_RECORD_NAMESPACE, key)
            session.add(
                SavedReport(
                    id=record_id,
                    operation_key=key,
                    workflow_ref=info.workflow_id,
                    title=data.title,
                    body=data.body,
                )
            )
            result = dump_step_output(
                SaveReportOutput(record_id=str(record_id), operation_key=key)
            )
            row.status = OP_SUCCEEDED
            row.result = result
            row.external_ref = str(record_id)
            # Leaving the block commits the report and its ledger row together.
    except ApplicationError:
        raise
    except Exception as err:  # noqa: BLE001 - classified below
        raise_for_unexpected(err, "records.save_report")
    activity.logger.info("records.save_report: saved %s (new=%s)", key, created)
    return result


@activity.defn(name=DELETE_REPORT_TYPE)
async def delete_report_activity(payload: dict) -> dict:
    """Compensation for records.save_report: delete the row it created."""
    request = parse_step_input(CompensationRequest, payload)
    info = activity.info()
    forward_key = operation_key(request.forward_step_id)
    try:
        async with session_factory()() as session, session.begin():
            row, _ = await claim(
                session,
                key=operation_key(),
                operation_type=DELETE_REPORT_TYPE,
                req_hash=request_hash(request.model_dump()),
                attempt=info.attempt,
            )
            if row.status == OP_SUCCEEDED and row.result is not None:
                return row.result
            await mark_compensated(
                session, key=forward_key, operation_type=SAVE_REPORT_TYPE
            )
            deletion = await session.execute(
                delete(SavedReport).where(SavedReport.operation_key == forward_key)
            )
            deleted = cast(CursorResult, deletion).rowcount
            result = dump_step_output(
                CompensationResult(
                    action="undone" if deleted else "nothing_to_undo",
                    forward_operation_key=forward_key,
                    detail=f"deleted {deleted} saved report row(s)",
                )
            )
            row.status = OP_SUCCEEDED
            row.result = result
    except ApplicationError:
        raise
    except Exception as err:  # noqa: BLE001
        raise_for_unexpected(err, "records.delete_report")
    activity.logger.info(
        "records.delete_report: %s for %s", result["action"], forward_key
    )
    return result
