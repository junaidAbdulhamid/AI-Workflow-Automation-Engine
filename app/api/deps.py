"""FastAPI dependencies: settings, DB session, Temporal client, services."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio.client import Client

from app.services.execution_service import ExecutionService
from app.settings import AppSettings


def get_app_settings(request: Request) -> AppSettings:
    return request.app.state.settings


async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    async with request.app.state.session_factory() as session:
        yield session


def get_temporal_client(request: Request) -> Client:
    """The single client created in the app lifespan (reused per request)."""
    return request.app.state.temporal_client


SettingsDep = Annotated[AppSettings, Depends(get_app_settings)]
SessionDep = Annotated[AsyncSession, Depends(get_session)]
TemporalClientDep = Annotated[Client, Depends(get_temporal_client)]


def get_execution_service(
    session: SessionDep, client: TemporalClientDep, settings: SettingsDep
) -> ExecutionService:
    return ExecutionService(
        session,
        client,
        task_queue=settings.temporal_task_queue,
        rpc_timeout_seconds=settings.temporal_rpc_timeout_seconds,
        routes=settings.task_routes,
        allowed_capabilities=settings.allowed_capabilities,
    )


ExecutionServiceDep = Annotated[ExecutionService, Depends(get_execution_service)]
