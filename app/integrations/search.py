"""Web search adapters: Tavily (HTTP) and a deterministic mock.

The endpoint is a constant: a workflow supplies only the query text and a
result count. There is no "fetch this URL" capability anywhere in the
engine, so user input can never direct a request to an arbitrary host.
Result URLs are returned as data and are never fetched.
"""

from __future__ import annotations

import hashlib
import json
from typing import Protocol
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, ValidationError

from app.activities.research import lookup_company
from app.integrations import errors as e
from app.integrations.errors import IntegrationError, parse_retry_after
from app.integrations.settings import AISettings
from app.integrations.types import (
    MAX_SNIPPET_CHARS,
    SearchResponse,
    SearchResult,
    clip,
)
from app.observability.runtime import measured

TAVILY_SEARCH_URL = "https://api.tavily.com/search"
MAX_QUERY_CHARS = 400
MAX_RESPONSE_BYTES = 2_000_000


class SearchProvider(Protocol):
    name: str

    async def search(self, query: str, max_results: int) -> SearchResponse: ...


class _TavilyResult(BaseModel):
    model_config = ConfigDict(extra="ignore")
    title: str = ""
    url: str
    content: str = ""
    score: float | None = None


class _TavilyResponse(BaseModel):
    model_config = ConfigDict(extra="ignore")
    results: list[_TavilyResult]


def _is_web_url(url: str) -> bool:
    parts = urlsplit(url)
    return parts.scheme in ("http", "https") and bool(parts.hostname)


class TavilySearch:
    name = "tavily"

    def __init__(
        self, settings: AISettings, *, transport: httpx.AsyncBaseTransport | None = None
    ):
        if settings.tavily_api_key is None:
            raise IntegrationError(
                e.INTEGRATION_CONFIG_ERROR,
                "TAVILY_API_KEY is not configured",
                retryable=False,
            )
        self._key = settings.tavily_api_key
        self._timeout = httpx.Timeout(settings.search_timeout_seconds, connect=5.0)
        self._transport = transport

    @measured("search.tavily.query")
    async def search(self, query: str, max_results: int) -> SearchResponse:
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout,
                transport=self._transport,
                follow_redirects=False,
            ) as client:
                response = await client.post(
                    TAVILY_SEARCH_URL,
                    json={
                        "query": query,
                        "max_results": max_results,
                        "search_depth": "basic",
                    },
                    headers={"Authorization": f"Bearer {self._key.get_secret_value()}"},
                )
        except httpx.TimeoutException:
            raise IntegrationError(
                e.SEARCH_TIMEOUT, "Web search timed out", retryable=True
            ) from None
        except httpx.HTTPError:
            raise IntegrationError(
                e.SEARCH_UNAVAILABLE,
                "Could not reach the web search provider",
                retryable=True,
            ) from None

        status = response.status_code
        if status in (401, 403):
            raise IntegrationError(
                e.SEARCH_AUTH_ERROR,
                f"Web search provider rejected the credentials (HTTP {status})",
                retryable=False,
            )
        if status in (432, 433):  # Tavily: plan / pay-as-you-go limit reached
            raise IntegrationError(
                e.SEARCH_QUOTA_EXCEEDED,
                f"Web search quota exhausted (HTTP {status})",
                retryable=False,
            )
        if status == 429:
            raise IntegrationError(
                e.SEARCH_RATE_LIMITED,
                "Web search provider rate-limited the request",
                retryable=True,
                retry_after=parse_retry_after(response.headers.get("retry-after")),
            )
        if status >= 500 or status == 408:
            raise IntegrationError(
                e.SEARCH_UNAVAILABLE,
                f"Web search provider error (HTTP {status})",
                retryable=True,
            )
        if status != 200:
            raise IntegrationError(
                e.SEARCH_REQUEST_ERROR,
                f"Web search provider rejected the request (HTTP {status})",
                retryable=False,
            )
        if len(response.content) > MAX_RESPONSE_BYTES:
            raise IntegrationError(
                e.SEARCH_RESPONSE_INVALID,
                "Web search response is too large",
                retryable=False,
            )
        try:
            wire = _TavilyResponse.model_validate(json.loads(response.content))
        except (ValueError, ValidationError):
            raise IntegrationError(
                e.SEARCH_RESPONSE_INVALID,
                "Web search response did not match the expected schema",
                retryable=False,
            ) from None

        results = [
            SearchResult(
                title=clip(r.title or r.url, 300),
                url=r.url,
                snippet=clip(r.content, MAX_SNIPPET_CHARS),
                score=r.score,
            )
            for r in wire.results
            if _is_web_url(r.url) and len(r.url) <= 2048
        ][:max_results]
        return SearchResponse(query=query, provider=self.name, results=results)


class MockSearch:
    """Deterministic offline results derived from the query text."""

    name = "mock"

    @measured("search.mock.query")
    async def search(self, query: str, max_results: int) -> SearchResponse:
        digest = hashlib.sha256(query.lower().encode()).hexdigest()[:8]
        subject = query.split(" ")[0] if query else "topic"
        profile = lookup_company(query.rsplit(" ", 1)[0] if " " in query else query)
        results = [
            SearchResult(
                title=f"{query} - overview",
                url=f"https://example.com/search/{digest}/overview",
                snippet=clip(
                    f"{profile.company_name} operates in {profile.industry} and is "
                    f"headquartered in {profile.headquarters}. "
                    + " ".join(profile.key_facts[:2]),
                    MAX_SNIPPET_CHARS,
                ),
                score=0.9,
            ),
            SearchResult(
                title=f"{query} - analysis",
                url=f"https://example.org/articles/{digest}",
                snippet=f"Independent coverage of {subject}: roughly "
                f"{profile.employees:,} employees, founded {profile.founded}.",
                score=0.7,
            ),
        ]
        return SearchResponse(
            query=query, provider=self.name, results=results[:max_results]
        )
