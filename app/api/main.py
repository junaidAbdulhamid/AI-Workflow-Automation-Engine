"""FastAPI application factory.

Run locally:  uvicorn app.api.main:app --host 127.0.0.1 --port 8000
"""

from __future__ import annotations

import ipaddress
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from starlette.responses import Response

from app.api.errors import error_response, install_error_handlers
from app.api.routes import activities, control, executions, recovery, workflows
from app.db.session import create_engine, create_session_factory
from app.observability.http import observe_request
from app.observability.runtime import enabled
from app.services.execution_stream import SnapshotStreams
from app.settings import AppSettings, get_settings
from app.temporal.client import get_client

logger = logging.getLogger(__name__)

MAX_REQUEST_BYTES = 64 * 1024


def _is_loopback(host: str | None) -> bool:
    if host is None:
        return False
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return host == "localhost"


def create_app(settings: AppSettings | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = create_engine(settings.database_url, echo=settings.database_echo)
        app.state.settings = settings
        app.state.execution_streams = SnapshotStreams()
        app.state.session_factory = create_session_factory(engine)
        # Lazy: the API starts even if Temporal is down and answers 503s.
        app.state.temporal_client = await get_client(settings.temporal, lazy=True)
        try:
            yield
        finally:
            await engine.dispose()

    app = FastAPI(
        title="Workflow Execution Engine",
        version="0.2.0",
        description="Create workflow definitions and run them on Temporal. "
        "Local development only: no authentication.",
        lifespan=lifespan,
    )
    install_error_handlers(app)
    if enabled():
        app.middleware("http")(observe_request)

    @app.middleware("http")
    async def local_only_and_size_limit(request: Request, call_next) -> Response:
        if not settings.allow_non_local_clients and not _is_loopback(
            request.client.host if request.client else None
        ):
            return error_response(
                403,
                "forbidden",
                "This API is restricted to local clients until authentication "
                "is implemented",
            )
        length = request.headers.get("content-length")
        if length is not None and (
            not length.isdigit() or int(length) > MAX_REQUEST_BYTES
        ):
            return error_response(
                413,
                "payload_too_large",
                f"Request body exceeds {MAX_REQUEST_BYTES} bytes",
            )
        return await call_next(request)

    @app.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        """Liveness only; it does not check PostgreSQL or Temporal."""
        return {"status": "ok"}

    app.include_router(workflows.router)
    app.include_router(executions.router)
    app.include_router(control.router)
    app.include_router(recovery.router)
    app.include_router(activities.router)
    return app


app = create_app()
