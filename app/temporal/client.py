"""Reusable Temporal client factory."""

from __future__ import annotations

from temporalio.client import Client

from app.config import TemporalSettings
from app.observability.temporal import temporal_options


async def get_client(
    settings: TemporalSettings | None = None, *, lazy: bool = False
) -> Client:
    """Connect to the Temporal server described by ``settings`` (env by default).

    ``lazy=True`` defers the connection to the first call, so a long-lived
    process (the API) can start while Temporal is down and report 503s.
    """
    settings = settings or TemporalSettings.from_env()
    return await Client.connect(
        settings.address, namespace=settings.namespace, lazy=lazy, **temporal_options()
    )
