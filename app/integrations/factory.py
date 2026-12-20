"""Build the configured providers from ``AISettings``.

Activities call these per invocation (clients are cheap; no shared state
across event loops). Tests replace them with ``monkeypatch.setattr``.
"""

from __future__ import annotations

from app.activities.budget import current_budget
from app.integrations import errors as e
from app.integrations.budgeted_llm import BudgetedLLMProvider
from app.integrations.errors import IntegrationError
from app.integrations.llm import LLMProvider, MockLLMProvider, OpenAIProvider
from app.integrations.notify import MOCK_EMAIL, NotificationProvider
from app.integrations.rag import HttpRAGClient, MockRAGClient, RAGClient
from app.integrations.search import MockSearch, SearchProvider, TavilySearch
from app.integrations.settings import (
    AISettings,
    Scope,
    config_problems,
    get_ai_settings,
)


def _checked(settings: AISettings | None, scope: Scope) -> AISettings:
    settings = settings or get_ai_settings()
    problems = config_problems(settings, frozenset({scope}))
    if problems:
        raise IntegrationError(
            e.INTEGRATION_CONFIG_ERROR, "; ".join(problems), retryable=False
        )
    return settings


def build_llm_provider(settings: AISettings | None = None) -> LLMProvider:
    settings = _checked(settings, "llm")
    provider: LLMProvider = (
        OpenAIProvider(settings)
        if settings.llm_provider == "openai"
        else MockLLMProvider()
    )
    budget = current_budget.get()
    if budget is not None:
        return BudgetedLLMProvider(provider, budget, settings.llm_max_output_tokens)
    return provider


def build_rag_client(settings: AISettings | None = None) -> RAGClient:
    settings = _checked(settings, "rag")
    if settings.rag_provider == "http":
        return HttpRAGClient(settings)
    return MockRAGClient()


def build_notification_provider(
    settings: AISettings | None = None,
) -> NotificationProvider:
    settings = settings or get_ai_settings()
    if settings.notify_provider == "disabled":
        raise IntegrationError(
            e.UNSUPPORTED_OPERATION,
            "Notifications are disabled (NOTIFY_PROVIDER=disabled)",
            retryable=False,
        )
    return MOCK_EMAIL  # the only implementation: no real e-mail is sent


def build_search_provider(settings: AISettings | None = None) -> SearchProvider:
    settings = _checked(settings, "search")
    if settings.search_provider == "tavily":
        return TavilySearch(settings)
    return MockSearch()
