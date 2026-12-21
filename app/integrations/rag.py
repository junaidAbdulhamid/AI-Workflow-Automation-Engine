"""Client for the Agentic RAG service (the separate Agentic-Rag-Application).

Contract (from that project's ``app/api``)::

    POST {RAG_SERVICE_URL}/query
    Authorization: Bearer rag_<token>
    {"question": "..."}                       (1-2000 chars, no NUL)
    -> 200 {"answer": "...", "sources": [{source_id, chunk_id, filename,
            page_number, similarity?, keyword_score?, rrf_score?,
            rerank_score?}]}
    401 bad token | 422 invalid question | 429 rate limited
    503 deadline exceeded (Retry-After) | 500 processing failed

An answer with no sources is an abstention (a normal 200). Citation metadata
is preserved field for field. The URL and token are operator configuration
read from the worker environment; a workflow can only supply the question.
"""

from __future__ import annotations

import json
from typing import Protocol

import httpx
from pydantic import BaseModel, ConfigDict, ValidationError

from app.integrations import errors as e
from app.integrations.errors import IntegrationError, parse_retry_after
from app.integrations.settings import AISettings
from app.integrations.types import RAGAnswer, RAGCitation
from app.observability.runtime import enabled, measured

MAX_QUESTION_CHARS = 2000
MAX_ANSWER_CHARS = 8000
MAX_CITATIONS = 20
MAX_RESPONSE_BYTES = 1_000_000


class _WireSource(BaseModel):
    # Lenient on purpose: new fields added by the RAG service are ignored.
    model_config = ConfigDict(extra="ignore")
    source_id: int
    chunk_id: int
    filename: str
    page_number: int
    similarity: float | None = None
    keyword_score: float | None = None
    rrf_score: float | None = None
    rerank_score: float | None = None


class _WireResponse(BaseModel):
    model_config = ConfigDict(extra="ignore")
    answer: str
    sources: list[_WireSource]


class RAGClient(Protocol):
    name: str

    async def query(self, question: str) -> RAGAnswer: ...


class HttpRAGClient:
    name = "http"

    def __init__(
        self, settings: AISettings, *, transport: httpx.AsyncBaseTransport | None = None
    ):
        self._base_url = settings.rag_service_url.rstrip("/")
        self._token = settings.rag_service_token
        self._timeout = httpx.Timeout(settings.rag_timeout_seconds, connect=5.0)
        self._transport = transport

    @measured("rag.http.query")
    async def query(self, question: str) -> RAGAnswer:
        headers = {"Accept": "application/json"}
        if self._token is not None:
            headers["Authorization"] = f"Bearer {self._token.get_secret_value()}"
        if enabled():
            from opentelemetry.propagate import inject

            inject(headers)
        try:
            async with httpx.AsyncClient(
                base_url=self._base_url,
                timeout=self._timeout,
                transport=self._transport,
                follow_redirects=False,  # never forward the token elsewhere
            ) as client:
                response = await client.post(
                    "/query", json={"question": question}, headers=headers
                )
        except httpx.TimeoutException:
            raise IntegrationError(
                e.RAG_TIMEOUT, "RAG service request timed out", retryable=True
            ) from None
        except httpx.HTTPError:
            raise IntegrationError(
                e.RAG_UNAVAILABLE, "Could not reach the RAG service", retryable=True
            ) from None
        return _parse_response(question, response)


def _parse_response(question: str, response: httpx.Response) -> RAGAnswer:
    status = response.status_code
    retry_after = parse_retry_after(response.headers.get("retry-after"))
    if status in (401, 403):
        raise IntegrationError(
            e.RAG_AUTH_ERROR,
            f"RAG service rejected the credentials (HTTP {status})",
            retryable=False,
        )
    if status == 402:
        # Billing quota exhausted: no amount of waiting within this
        # workflow's retry budget fixes it, unlike a temporary 429.
        raise IntegrationError(
            e.RAG_QUOTA_EXCEEDED,
            "RAG service quota exhausted (HTTP 402)",
            retryable=False,
        )
    if status == 429:
        raise IntegrationError(
            e.RAG_RATE_LIMITED,
            "RAG service rate-limited the request",
            retryable=True,
            retry_after=retry_after,
        )
    if status >= 500 or status == 408:
        raise IntegrationError(
            e.RAG_UNAVAILABLE,
            f"RAG service error (HTTP {status})",
            retryable=True,
            retry_after=retry_after,
        )
    if status != 200:
        raise IntegrationError(
            e.RAG_REQUEST_ERROR,
            f"RAG service rejected the request (HTTP {status})",
            retryable=False,
        )
    if len(response.content) > MAX_RESPONSE_BYTES:
        raise IntegrationError(
            e.RAG_RESPONSE_INVALID,
            "RAG service response is too large",
            retryable=False,
        )
    try:
        wire = _WireResponse.model_validate(json.loads(response.content))
    except (ValueError, ValidationError):
        # A contract mismatch: retrying will not change the response shape.
        raise IntegrationError(
            e.RAG_RESPONSE_INVALID,
            "RAG service response did not match the expected schema",
            retryable=False,
        ) from None

    answer = wire.answer.strip()
    truncated = len(answer) > MAX_ANSWER_CHARS or len(wire.sources) > MAX_CITATIONS
    return RAGAnswer(
        question=question,
        answer=answer[:MAX_ANSWER_CHARS],
        citations=[
            RAGCitation(
                **s.model_dump(),
            )
            for s in wire.sources[:MAX_CITATIONS]
        ],
        abstained=not wire.sources,
        truncated=truncated,
    )


class MockRAGClient:
    """Offline stand-in with a fixed, citation-bearing answer."""

    name = "mock"

    @measured("rag.mock.query")
    async def query(self, question: str) -> RAGAnswer:
        return RAGAnswer(
            question=question,
            answer=(
                "According to the internal knowledge base, the requested "
                "information is covered in the operations handbook "
                "(mock RAG response)."
            ),
            citations=[
                RAGCitation(
                    source_id=1,
                    chunk_id=11,
                    filename="operations_handbook.pdf",
                    page_number=4,
                    similarity=0.82,
                    keyword_score=0.4,
                    rrf_score=0.031,
                    rerank_score=0.77,
                ),
                RAGCitation(
                    source_id=2,
                    chunk_id=27,
                    filename="company_overview.pdf",
                    page_number=1,
                    similarity=0.74,
                    rrf_score=0.016,
                ),
            ],
        )
