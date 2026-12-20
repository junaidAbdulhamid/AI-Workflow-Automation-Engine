"""Read-only view of the activity registry (what definitions may reference)."""

from __future__ import annotations

from datetime import timedelta

from fastapi import APIRouter

from app.api.deps import SettingsDep
from app.api.identity import IdentityDep
from app.api.schemas import ActivityList, ActivityOut
from app.registry.activities import (
    ACTIVITY_REGISTRY,
    ACTIVITY_VERSIONS,
    side_effects_allowed,
)

router = APIRouter(prefix="/activities", tags=["activities"])


def _seconds(value: timedelta | None) -> float | None:
    return value.total_seconds() if value is not None else None


@router.get("", response_model=ActivityList)
async def list_activities(settings: SettingsDep, identity: IdentityDep) -> ActivityList:
    """Every registered activity version with its schemas and policies."""
    items = []
    for (name, version), act in sorted(ACTIVITY_VERSIONS.items()):
        if identity is not None and (
            not side_effects_allowed(act)
            or (
                settings.allowed_capabilities is not None
                and not act.permissions <= settings.allowed_capabilities
            )
        ):
            continue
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
                    "policy": act.retry.policy_id,
                },
                input_schema=act.input_model.model_json_schema(),
                output_schema=act.output_model.model_json_schema(),
                timeouts={
                    "policy": act.timeouts.policy_id,
                    "start_to_close_seconds": act.start_to_close.total_seconds(),
                    "schedule_to_close_seconds": _seconds(act.schedule_to_close),
                    "schedule_to_start_seconds": _seconds(act.schedule_to_start),
                    "heartbeat_seconds": _seconds(act.heartbeat),
                },
                role=act.role,
                compensations=[{"name": n, "version": v} for n, v in act.compensations],
                idempotency=act.idempotency,
                mock_only=act.mock_only,
                pool=act.pool,
            )
        )
    return ActivityList(items=items)
