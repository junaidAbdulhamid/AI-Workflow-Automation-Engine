"""Input/output schemas for the AI activities (LLM, agent, RAG, tools, QA).

These are the step contracts the registry and the input-mapping validator
use. All are strict and size-bounded. Free text is checked for control
characters (PostgreSQL JSONB rejects NUL, and they have no place in prompts).
"""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import AfterValidator, Field, model_validator

from app.integrations.types import (
    RAGAnswer,
    RAGCitation,
    SearchResponse,
    SourceRef,
    StrictModel,
)
from app.tools.registry import no_control_chars

Text = Annotated[str, AfterValidator(no_control_chars)]

MAX_TEXT_CHARS = 20_000

# ---------------------------------------------------------------- summarize


class SummarizeInput(StrictModel):
    text: Text = Field(min_length=1, max_length=MAX_TEXT_CHARS)
    max_words: int = Field(default=120, ge=20, le=500)
    focus: Text | None = Field(default=None, max_length=200)


class SummaryOutput(StrictModel):
    summary: str
    key_points: list[str] = Field(max_length=5)
    word_count: int
    model: str


# ----------------------------------------------------------------- classify


class ClassifyInput(StrictModel):
    text: Text = Field(min_length=1, max_length=MAX_TEXT_CHARS)
    labels: list[Annotated[Text, Field(min_length=1, max_length=50)]] = Field(
        min_length=2, max_length=20
    )
    multi_label: bool = False

    @model_validator(mode="after")
    def _unique_labels(self) -> ClassifyInput:
        if len({label.lower() for label in self.labels}) != len(self.labels):
            raise ValueError("labels must be unique (case-insensitive)")
        return self


class ClassificationOutput(StrictModel):
    labels: list[str] = Field(min_length=1)
    primary_label: str
    confidence: float = Field(ge=0, le=1)
    rationale: str
    model: str


# ------------------------------------------------------------------- report


class ReportCitation(StrictModel):
    id: str
    origin: Literal["web", "rag", "profile"]
    title: str
    url: str | None = None
    filename: str | None = None
    page_number: int | None = None
    source_id: int | None = None
    chunk_id: int | None = None


class ReportSection(StrictModel):
    heading: str = Field(max_length=200)
    body: str = Field(max_length=6000)


class GenerateReportInput(StrictModel):
    topic: Text = Field(min_length=1, max_length=200)
    findings: list[Annotated[Text, Field(max_length=1000)]] = Field(
        default_factory=list, max_length=30
    )
    analysis: Text = Field(default="", max_length=8000)
    sources: list[SourceRef] = Field(default_factory=list, max_length=30)
    rag_answer: Text | None = Field(default=None, max_length=8000)
    rag_citations: list[RAGCitation] = Field(default_factory=list, max_length=20)
    audience: Text = Field(default="executive", min_length=1, max_length=50)
    max_words: int = Field(default=600, ge=100, le=2000)


class GeneratedReport(StrictModel):
    topic: str
    title: str = Field(max_length=300)
    executive_summary: str = Field(max_length=3000)
    sections: list[ReportSection] = Field(max_length=8)
    citations: list[ReportCitation] = Field(max_length=50)
    word_count: int
    model: str


# --------------------------------------------------------------- validation


class ValidateReportInput(StrictModel):
    report: GeneratedReport
    min_sections: int = Field(default=2, ge=1, le=8)
    require_citations: bool = True
    max_words: int = Field(default=2500, ge=100, le=10000)


class ValidationIssue(StrictModel):
    code: str
    message: str
    location: str


class ReportValidation(StrictModel):
    valid: bool
    issues: list[ValidationIssue]
    word_count: int
    citation_count: int
    report: GeneratedReport


# -------------------------------------------------------------------- agent


class ResearchAgentInput(StrictModel):
    topic: Text = Field(min_length=1, max_length=200)
    questions: list[Annotated[Text, Field(min_length=1, max_length=300)]] = Field(
        default_factory=list, max_length=5
    )
    use_web: bool = True
    use_rag: bool = False
    min_sources: int = Field(default=3, ge=1, le=10)


class ResearchAgentOutput(StrictModel):
    topic: str
    summary: str
    findings: list[str] = Field(max_length=10)
    analysis: str
    sources: list[SourceRef] = Field(max_length=15)
    sufficient: bool
    stop_reason: Literal[
        "sufficient", "max_refinements", "tool_budget", "no_new_queries"
    ]
    refinements: int
    tool_calls: int
    queries: list[str]
    missing_information: list[str]


# ---------------------------------------------------------------- RAG/tools


class RAGQueryInput(StrictModel):
    question: Text = Field(min_length=1, max_length=2000)


RAGQueryOutput = RAGAnswer


class WebSearchInput(StrictModel):
    query: Text = Field(min_length=1, max_length=400)
    max_results: int = Field(default=5, ge=1, le=10)


WebSearchOutput = SearchResponse
