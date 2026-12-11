"""Data models shared by integrations, tools, the agent and activities.

Strict (unknown fields rejected) and size-bounded, because instances end up
in activity results and therefore in Temporal event history.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

MAX_SNIPPET_CHARS = 500


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class SourceRef(StrictModel):
    """One piece of evidence the agent collected, with its provenance."""

    id: str = Field(pattern=r"^[A-Z][0-9]{1,3}$", description="e.g. W1, R2, P1")
    origin: Literal["web", "rag", "profile"]
    title: str = Field(max_length=300)
    snippet: str = Field(default="", max_length=MAX_SNIPPET_CHARS)
    url: str | None = Field(default=None, max_length=2048)
    # RAG provenance (origin == "rag"), preserved from the RAG service.
    filename: str | None = Field(default=None, max_length=300)
    page_number: int | None = None
    source_id: int | None = None
    chunk_id: int | None = None


class RAGCitation(StrictModel):
    """A source cited by the Agentic RAG service, as it returns it."""

    source_id: int
    chunk_id: int
    filename: str = Field(max_length=300)
    page_number: int
    # Ranking signals, not calibrated confidence values (None if the chunk
    # was found by only one retriever).
    similarity: float | None = None
    keyword_score: float | None = None
    rrf_score: float | None = None
    rerank_score: float | None = None


class RAGAnswer(StrictModel):
    question: str
    answer: str
    citations: list[RAGCitation] = Field(default_factory=list, max_length=20)
    abstained: bool = False
    truncated: bool = False


class SearchResult(StrictModel):
    title: str = Field(max_length=300)
    url: str = Field(max_length=2048)
    snippet: str = Field(default="", max_length=MAX_SNIPPET_CHARS)
    score: float | None = None


class SearchResponse(StrictModel):
    query: str
    provider: str
    results: list[SearchResult] = Field(default_factory=list, max_length=10)


def clip(text: str, limit: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"
