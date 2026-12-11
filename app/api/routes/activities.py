"""Read-only view of the activity registry (what definitions may reference)."""

from __future__ import annotations

from fastapi import APIRouter

from app.api.schemas import ActivityList, ActivityOut
from app.registry.activities import ACTIVITY_REGISTRY, ACTIVITY_VERSIONS

router = APIRouter(prefix="/activities", tags=["activities"])


@router.get("", response_model=ActivityList)
async def list_activities() -> ActivityList:
    """Every registered activity version with its schemas and policies."""
    items = []
    for (name, version), act in sorted(ACTIVITY_VERSIONS.items()):
        items.append(
            ActivityOut(
                name=name,
                version=version,
                latest=ACTIVITY_REGISTRY[name].version == version,
                activity_type=act.activity_type,
                category=act.category,
                description=act.description,
                permissions=sorted(act.permissions),
                side_effects=act.side_effects,
                start_to_close_seconds=act.start_to_close.total_seconds(),
                heartbeat_seconds=(
                    act.heartbeat.total_seconds() if act.heartbeat else None
                ),
                retry={
                    "initial_interval_seconds": act.retry_initial_interval.total_seconds(),
                    "maximum_interval_seconds": act.retry_maximum_interval.total_seconds(),
                    "backoff_coefficient": act.retry_backoff_coefficient,
                    "max_attempts": act.retry_max_attempts,
                    "non_retryable_error_types": list(act.non_retryable_errors or []),
                },
                input_schema=act.input_model.model_json_schema(),
                output_schema=act.output_model.model_json_schema(),
            )
        )
    return ActivityList(items=items)
