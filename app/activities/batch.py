"""Long-running, resumable activity: summarise a batch of documents.

Crash recovery, step by step:

1. Each document's summary is written to ``activity_checkpoints`` (keyed by
   the operation identity plus a hash of the input, and the item index)
   **before** the heartbeat that reports it as done. The input hash means a
   re-run of the same step with different documents (for example after a
   workflow reset, when an upstream LLM step produced other text) never
   reuses the old summaries. The recorded progress therefore never runs ahead of
   durable state.
2. A retry, whether after a worker crash, a heartbeat timeout or a
   retryable error, reads ``activity.info().heartbeat_details``, which hold
   the last progress the server received. It loads the checkpoints below that
   index and continues from there.
3. Heartbeat details can lag behind the checkpoints (sends are throttled, and
   a crash can land between a write and the next heartbeat). Items after the
   recorded index are then processed again. Their checkpoint insert is
   ``ON CONFLICT DO NOTHING`` and the stored row is used, so the output is
   the same as if they had been processed once. The LLM call for such an item
   is repeated, though (at-least-once).
4. If the details are missing, malformed, or point past a missing checkpoint,
   the activity starts again from the first unpersisted item. It never
   trusts progress it cannot back with stored results.

Cancellation: the heartbeat loop delivers cancellation; the CancelledError
raised at the next await unwinds through ``heartbeating``, which stops the
background task. Already persisted items remain for the next attempt.
"""

from __future__ import annotations

import asyncio

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.activities.common import (
    dump_step_output,
    parse_step_input,
    raise_application_error,
    raise_for_unexpected,
)
from app.activities.heartbeat import heartbeating, recorded_progress
from app.activities.idempotency import operation_key, request_hash
from app.activities.llm import SummaryDraft
from app.activities.persistence import session_factory
from app.activities.saga_schemas import (
    BatchItemSummary,
    BatchProgress,
    SummarizeBatchInput,
    SummarizeBatchOutput,
)
from app.agents import prompts
from app.db.models import ActivityCheckpoint
from app.integrations import factory
from app.integrations.errors import IntegrationError
from app.integrations.settings import get_ai_settings
from app.integrations.types import clip

SUMMARIZE_BATCH_TYPE = "llm.summarize_batch.v1"


def checkpoint_key(data: SummarizeBatchInput) -> str:
    """The operation identity, qualified by what is being processed."""
    return f"{operation_key()}#{request_hash(data.model_dump(mode='json'))[:16]}"


async def _load_checkpoints(key: str, below: int) -> dict[int, dict]:
    async with session_factory()() as session:
        rows = await session.execute(
            select(ActivityCheckpoint.item_index, ActivityCheckpoint.result).where(
                ActivityCheckpoint.operation_key == key,
                ActivityCheckpoint.item_index < below,
            )
        )
        return {index: result for index, result in rows}


async def _save_checkpoint(key: str, index: int, result: dict) -> dict:
    """Persist one item's result; return the stored (first-written) value."""
    async with session_factory()() as session, session.begin():
        await session.execute(
            insert(ActivityCheckpoint)
            .values(operation_key=key, item_index=index, result=result)
            .on_conflict_do_nothing(
                index_elements=[
                    ActivityCheckpoint.operation_key,
                    ActivityCheckpoint.item_index,
                ]
            )
        )
        stored = await session.get(ActivityCheckpoint, (key, index))
        assert stored is not None
        return stored.result


def _resume_point(total: int) -> int:
    progress = recorded_progress(BatchProgress)
    if progress is None or progress.total != total:
        return 0
    return min(progress.next_index, total)


@activity.defn(name=SUMMARIZE_BATCH_TYPE)
async def summarize_batch_activity(payload: dict) -> dict:
    data = parse_step_input(SummarizeBatchInput, payload)
    settings = get_ai_settings()
    key = checkpoint_key(data)
    total = len(data.documents)
    try:
        llm = factory.build_llm_provider()
        resume = _resume_point(total)
        async with heartbeating(
            None, BatchProgress(next_index=resume, total=total).model_dump()
        ) as heartbeater:
            stored = await _load_checkpoints(key, resume)
            # Trust only a contiguous prefix that is actually persisted.
            start = 0
            while (
                start < resume
                and start in stored
                and stored[start].get("id") == data.documents[start].id
            ):
                start += 1
            results = [stored[i] for i in range(start)]
            if start != resume:
                heartbeater.update(
                    BatchProgress(next_index=start, total=total).model_dump()
                )
            activity.logger.info(
                "llm.summarize_batch attempt %d: resuming at %d/%d",
                activity.info().attempt,
                start,
                total,
            )
            for index in range(start, total):
                document = data.documents[index]
                if settings.batch_item_delay_seconds:
                    await asyncio.sleep(settings.batch_item_delay_seconds)
                draft = (
                    await llm.generate(
                        task="summarize",
                        instructions=prompts.SUMMARIZE,
                        payload={
                            "text": document.text,
                            "max_words": data.max_words,
                            "focus": None,
                        },
                        schema=SummaryDraft,
                        model=settings.llm_model,
                    )
                ).output
                item = BatchItemSummary(
                    id=document.id,
                    summary=clip(draft.summary, 600),
                    key_points=[clip(p, 150) for p in draft.key_points if p.strip()][
                        :3
                    ],
                ).model_dump(mode="json")
                # Persist first, then report: progress never outruns storage.
                results.append(await _save_checkpoint(key, index, item))
                heartbeater.update(
                    BatchProgress(next_index=index + 1, total=total).model_dump()
                )
    except IntegrationError as err:
        raise_application_error(err)
    except ApplicationError:
        raise
    except Exception as err:  # noqa: BLE001
        raise_for_unexpected(err, "llm.summarize_batch")

    return dump_step_output(
        SummarizeBatchOutput(
            summaries=[BatchItemSummary.model_validate(r) for r in results],
            total=total,
            resumed_from=start,
            processed_this_attempt=total - start,
        )
    )
