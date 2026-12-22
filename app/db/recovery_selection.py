"""Atomic publication of a verified set of recovery outputs."""

from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import ExecutionRecord, OutputLineage, SelectedOutput


class RecoverySelectionConflict(ValueError):
    """The publication no longer matches the selected execution generation."""


async def publish_generation(
    session: AsyncSession,
    *,
    execution_id: UUID,
    expected_generation: int,
    outputs: dict[str, UUID],
) -> int:
    """Replace the root selection in the caller's transaction.

    Temporal verifies the target DAG before invoking publication. The database
    fences concurrent publications and validates that each reference belongs
    to the execution and node it is about to represent.
    """
    execution = await session.get(ExecutionRecord, execution_id, with_for_update=True)
    if execution is None:
        raise RecoverySelectionConflict("Unknown execution")

    if execution.selected_generation == expected_generation + 1:
        existing = await session.execute(
            select(SelectedOutput.node_id, SelectedOutput.lineage_id).where(
                SelectedOutput.execution_id == execution_id,
                SelectedOutput.workflow_path == "",
            )
        )
        if dict(existing.all()) == outputs:
            return execution.selected_generation

    if execution.selected_generation != expected_generation:
        raise RecoverySelectionConflict("Selected generation changed")

    target_generation = expected_generation + 1
    records = await session.scalars(
        select(OutputLineage).where(
            OutputLineage.execution_id == execution_id,
            OutputLineage.workflow_path == "",
            OutputLineage.id.in_(outputs.values()),
            OutputLineage.generation <= target_generation,
        )
    )
    matched = {record.node_id: record.id for record in records}
    if not outputs or matched != outputs:
        raise RecoverySelectionConflict("Invalid output references")

    await session.execute(
        delete(SelectedOutput).where(
            SelectedOutput.execution_id == execution_id,
            SelectedOutput.workflow_path == "",
        )
    )
    session.add_all(
        SelectedOutput(
            execution_id=execution_id, workflow_path="", node_id=node, lineage_id=ref
        )
        for node, ref in sorted(outputs.items())
    )
    execution.selected_generation = target_generation
    await session.flush()
    return target_generation
