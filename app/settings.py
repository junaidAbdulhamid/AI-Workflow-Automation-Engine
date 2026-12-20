"""Environment-based configuration for the API, database and migrations.

Values come from environment variables or a local ``.env`` file (see
``.env.example``). Module 1.1's CLI and worker keep using ``app.config``.
"""

from __future__ import annotations

from datetime import timedelta
from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.config import TemporalSettings
from app.registry.routing import TaskRoutes, make_routes


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = (
        "postgresql+asyncpg://workflow:workflow@localhost:5433/workflow_engine"
    )
    database_echo: bool = False

    temporal_address: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "research-task-queue"
    temporal_ui_url: str = "http://localhost:8233"
    # Upper bound for each Temporal RPC made while serving a request, so an
    # unreachable server turns into a prompt 503 instead of a hung request.
    temporal_rpc_timeout_seconds: float = Field(default=5.0, gt=0, le=60)

    # Module 2.2 worker pools. Unset: that pool shares the main task queue,
    # and snapshots freeze no queue (exactly the Module 2.1 behaviour).
    temporal_llm_task_queue: str | None = None
    temporal_data_task_queue: str | None = None
    # Server capability policy: comma-separated permissions workflows may
    # use (e.g. "llm:invoke,network:web_search"). Unset: all registered.
    workflow_allowed_capabilities: str | None = None

    # The API has no authentication yet: only loopback clients are accepted.
    allow_non_local_clients: bool = False
    execution_control_development: bool = False
    budget_input_micros_per_1k_tokens: int = Field(default=10_000, ge=0)
    budget_output_micros_per_1k_tokens: int = Field(default=40_000, ge=0)
    budget_external_tool_micros: int = Field(default=10_000, ge=0)
    execution_control_tokens: dict[str, str] = Field(default_factory=dict, repr=False)

    @property
    def temporal(self) -> TemporalSettings:
        return TemporalSettings(
            address=self.temporal_address,
            namespace=self.temporal_namespace,
            task_queue=self.temporal_task_queue,
            ui_url=self.temporal_ui_url,
        )

    @property
    def task_routes(self) -> TaskRoutes:
        return make_routes(
            self.temporal_task_queue,
            self.temporal_llm_task_queue,
            self.temporal_data_task_queue,
        )

    @property
    def allowed_capabilities(self) -> frozenset[str] | None:
        if self.workflow_allowed_capabilities is None:
            return None
        return frozenset(
            c.strip()
            for c in self.workflow_allowed_capabilities.split(",")
            if c.strip()
        )

    @property
    def temporal_rpc_timeout(self) -> timedelta:
        return timedelta(seconds=self.temporal_rpc_timeout_seconds)


@lru_cache
def get_settings() -> AppSettings:
    return AppSettings()
