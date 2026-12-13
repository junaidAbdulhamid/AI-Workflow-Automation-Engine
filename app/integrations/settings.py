"""Worker-side configuration for LLM, RAG and web-search integrations.

Read from the environment (or ``.env``) by the worker process only. Secrets
are ``SecretStr`` so they never appear in reprs or logs, and they are read
inside activities: no credential is ever part of a workflow payload, so none
can reach Temporal event history.

Every provider defaults to ``mock``: nothing paid or external runs unless it
is explicitly switched on.
"""

from __future__ import annotations

import ipaddress
from functools import lru_cache
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AISettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # ----------------------------------------------------------------- LLM
    llm_provider: Literal["mock", "openai"] = "mock"
    openai_api_key: SecretStr | None = None
    # Model names are configuration, not code: override per environment.
    llm_model: str = Field(default="gpt-4.1-mini", min_length=1, max_length=100)
    llm_report_model: str | None = Field(default=None, max_length=100)
    llm_timeout_seconds: float = Field(default=45.0, gt=0, le=300)
    llm_max_output_tokens: int = Field(default=1500, ge=64, le=16000)

    # ----------------------------------------------------------------- RAG
    rag_provider: Literal["mock", "http"] = "mock"
    rag_service_url: str = "http://localhost:8000"
    rag_service_token: SecretStr | None = None
    rag_timeout_seconds: float = Field(default=30.0, gt=0, le=300)

    # -------------------------------------------------------------- Search
    search_provider: Literal["mock", "tavily"] = "mock"
    tavily_api_key: SecretStr | None = None
    search_timeout_seconds: float = Field(default=10.0, gt=0, le=60)
    search_max_results: int = Field(default=5, ge=1, le=10)

    # --------------------------------------------------------------- Agent
    agent_max_refinements: int = Field(default=2, ge=0, le=3)
    agent_max_tool_calls: int = Field(default=8, ge=1, le=20)
    agent_recursion_limit: int = Field(default=25, ge=5, le=50)
    agent_timeout_seconds: float = Field(default=150.0, gt=0, le=600)

    # ------------------------------------------------ Module 2.1 additions
    # Notifications are mock-only: there is no real e-mail implementation.
    # "disabled" makes notification steps fail with UnsupportedOperation.
    notify_provider: Literal["mock", "disabled"] = "mock"
    notify_timeout_seconds: float = Field(default=10.0, gt=0, le=60)
    # Simulated per-item work in llm.summarize_batch, so a worker can be
    # killed mid-batch in the crash-recovery experiment. 0 in tests.
    batch_item_delay_seconds: float = Field(default=0.0, ge=0, le=10)

    @field_validator(
        "openai_api_key",
        "rag_service_token",
        "tavily_api_key",
        "llm_report_model",
        mode="before",
    )
    @classmethod
    def _blank_is_unset(cls, value: object) -> object:
        # `KEY=` in .env means "not configured", never an empty credential
        # (which would otherwise be sent as "Authorization: Bearer ").
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @property
    def report_model(self) -> str:
        return self.llm_report_model or self.llm_model


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


Scope = Literal["llm", "rag", "search", "agent"]
ALL_SCOPES: frozenset[Scope] = frozenset({"llm", "rag", "search", "agent"})


def config_problems(
    settings: AISettings, scopes: frozenset[Scope] = ALL_SCOPES
) -> list[str]:
    """Problems that make the configured providers unusable (empty if fine).

    The worker checks every scope at startup; an activity checks only the
    providers it is about to use.
    """
    problems: list[str] = []
    openai_unkeyed = settings.llm_provider == "openai" and not settings.openai_api_key
    if "llm" in scopes and openai_unkeyed:
        problems.append("LLM_PROVIDER=openai requires OPENAI_API_KEY")
    tavily_unkeyed = (
        settings.search_provider == "tavily" and not settings.tavily_api_key
    )
    if "search" in scopes and tavily_unkeyed:
        problems.append("SEARCH_PROVIDER=tavily requires TAVILY_API_KEY")
    if "rag" in scopes and settings.rag_provider == "http":
        parts = urlsplit(settings.rag_service_url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            problems.append("RAG_SERVICE_URL must be an absolute http(s) URL")
        elif (
            parts.scheme == "http"
            and settings.rag_service_token is not None
            and not _is_loopback(parts.hostname)
        ):
            # Never send a bearer token in clear text off this machine.
            problems.append(
                "RAG_SERVICE_URL must use https when RAG_SERVICE_TOKEN is set "
                "and the host is not loopback"
            )
        if parts.username or parts.password:
            problems.append("RAG_SERVICE_URL must not embed credentials")
    # LangGraph super-steps for a full run: the input step, then plan,
    # retrieve, analyze, evaluate, plus refine/retrieve/analyze/evaluate per
    # refinement (measured; see tests/test_agent.py).
    min_recursion = 5 + 4 * settings.agent_max_refinements
    if "agent" in scopes and settings.agent_recursion_limit < min_recursion:
        problems.append(
            f"AGENT_RECURSION_LIMIT must be >= {min_recursion} for "
            f"AGENT_MAX_REFINEMENTS={settings.agent_max_refinements}"
        )
    return problems


@lru_cache
def get_ai_settings() -> AISettings:
    return AISettings()
