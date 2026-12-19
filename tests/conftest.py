from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from app.api.deps import get_temporal_client
from app.api.main import create_app
from app.registry.activities import worker_activities
from app.settings import AppSettings
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_workflow import GraphWorkflow

REPO_ROOT = Path(__file__).resolve().parent.parent
TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://workflow:workflow@localhost:5433/workflow_engine_test",
)
API_TASK_QUEUE = "api-test-queue"


@pytest.fixture(autouse=True)
def no_simulated_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make simulated activity delays instant in tests."""
    monkeypatch.setenv("RESEARCH_DELAY_SECONDS", "0")
    monkeypatch.setenv("REPORT_DELAY_SECONDS", "0")
    monkeypatch.setenv("DYNAMIC_STEP_DELAY_SECONDS", "0")


_AI_TEST_ENV = {
    # Paid / external providers are mocked by default, whatever a developer's
    # .env says (environment variables take precedence over .env).
    "LLM_PROVIDER": "mock",
    "RAG_PROVIDER": "mock",
    "SEARCH_PROVIDER": "mock",
    "OPENAI_API_KEY": "",
    "TAVILY_API_KEY": "",
    "RAG_SERVICE_TOKEN": "",
    "RAG_SERVICE_URL": "http://localhost:8000",
    "LLM_MODEL": "test-model",
    "LLM_REPORT_MODEL": "",
    "LLM_TIMEOUT_SECONDS": "45",
    "RAG_TIMEOUT_SECONDS": "30",
    "SEARCH_TIMEOUT_SECONDS": "10",
    "SEARCH_MAX_RESULTS": "5",
    "AGENT_MAX_REFINEMENTS": "2",
    "AGENT_MAX_TOOL_CALLS": "8",
    "AGENT_RECURSION_LIMIT": "25",
    "AGENT_TIMEOUT_SECONDS": "150",
    # Module 2.1: notifications are mock-only anyway; no simulated delays.
    "NOTIFY_PROVIDER": "mock",
    "NOTIFY_TIMEOUT_SECONDS": "10",
    "BATCH_ITEM_DELAY_SECONDS": "0",
}


@pytest.fixture(autouse=True)
def mocked_ai_providers(monkeypatch: pytest.MonkeyPatch):
    """Force mock AI providers and fresh settings for every test."""
    from app.integrations.settings import get_ai_settings

    for key, value in _AI_TEST_ENV.items():
        monkeypatch.setenv(key, value)
    get_ai_settings.cache_clear()
    yield
    get_ai_settings.cache_clear()


@pytest.fixture(autouse=True)
def reset_mock_email():
    """The mock e-mail provider is process-wide: start every test empty."""
    from app.integrations.notify import MOCK_EMAIL

    MOCK_EMAIL.reset()
    yield
    MOCK_EMAIL.reset()


# --------------------------------------------------------------------- Temporal


@pytest_asyncio.fixture(scope="session")
async def workflow_env():
    """Time-skipping test server: retry backoff timers complete instantly."""
    env = await WorkflowEnvironment.start_time_skipping()
    try:
        yield env
    finally:
        await env.shutdown()


@pytest_asyncio.fixture(scope="session")
async def local_env():
    """A real Temporal dev server (same server as local development).

    Uses the installed `temporal` CLI when available instead of downloading it.
    Runs on a random port, so it never touches a dev server you have running.
    """
    env = await WorkflowEnvironment.start_local(
        dev_server_existing_path=shutil.which("temporal"),
        dev_server_log_level="error",
    )
    try:
        yield env
    finally:
        await env.shutdown()


@pytest_asyncio.fixture(scope="session")
async def dynamic_worker(local_env: WorkflowEnvironment) -> AsyncIterator[Worker]:
    """Worker serving DynamicWorkflow and GraphWorkflow with real activities."""
    async with Worker(
        local_env.client,
        task_queue=API_TASK_QUEUE,
        workflows=[DynamicWorkflow, GraphWorkflow],
        activities=worker_activities(),
    ) as worker:
        yield worker


# -------------------------------------------------------------------- Database


def _alembic(connection, *commands: tuple[str, str]) -> None:
    cfg = Config(str(REPO_ROOT / "alembic.ini"))
    cfg.attributes["connection"] = connection
    for name, revision in commands:
        getattr(command, name)(cfg, revision)


@pytest_asyncio.fixture(scope="session")
async def db_engine() -> AsyncIterator[AsyncEngine]:
    """Test database, migrated down and up again through Alembic."""
    engine = create_async_engine(TEST_DATABASE_URL)
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception as err:  # noqa: BLE001
        await engine.dispose()
        pytest.skip(
            f"PostgreSQL test database unavailable ({type(err).__name__}); "
            "start it with `docker compose up -d`"
        )
    async with engine.begin() as conn:
        await conn.run_sync(_alembic, ("downgrade", "base"), ("upgrade", "head"))
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def db(db_engine: AsyncEngine) -> AsyncEngine:
    async with db_engine.begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE executions, workflows, operation_ledger, "
                "activity_checkpoints, saved_reports CASCADE"
            )
        )
    return db_engine


@pytest_asyncio.fixture
async def activity_db(db: AsyncEngine) -> AsyncIterator[AsyncEngine]:
    """Point activities' persistence at the (truncated) test database."""
    from app.activities import persistence

    persistence.configure(db)
    try:
        yield db
    finally:
        persistence.configure(None)


# ------------------------------------------------------------------------- API

ApiFactory = Callable[..., AbstractAsyncContextManager[httpx.AsyncClient]]


@pytest.fixture
def api(db: AsyncEngine) -> ApiFactory:
    """Build an API client against the test DB with an injected Temporal client.

    Usage: ``async with api(client=..., task_queue=...) as http: ...``
    """

    @asynccontextmanager
    async def factory(
        *,
        client: Client | object | None = None,
        task_queue: str = API_TASK_QUEUE,
        client_host: str = "127.0.0.1",
    ) -> AsyncIterator[httpx.AsyncClient]:
        app = create_app(
            AppSettings(
                database_url=TEST_DATABASE_URL,
                temporal_task_queue=task_queue,
                temporal_rpc_timeout_seconds=3,
                _env_file=None,
            )
        )
        if client is not None:
            app.dependency_overrides[get_temporal_client] = lambda: client
        transport = httpx.ASGITransport(app=app, client=(client_host, 50000))
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=transport, base_url="http://testserver"
            ) as http:
                yield http

    return factory


RESEARCH_PIPELINE = {
    "steps": [
        {"id": "research", "activity": "research_company"},
        {"id": "analyze", "activity": "analyze_research"},
        {"id": "report", "activity": "generate_report"},
    ]
}


async def create_pipeline(http: httpx.AsyncClient, name: str | None = None) -> dict:
    response = await http.post(
        "/workflows",
        json={
            "name": name or f"pipeline-{uuid.uuid4().hex[:8]}",
            "definition": RESEARCH_PIPELINE,
        },
    )
    assert response.status_code == 201, response.text
    return response.json()
