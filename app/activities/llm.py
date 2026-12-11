"""LLM activities: summarize, classify and generate a cited report.

Each activity validates its input against its schema, calls the configured
LLM provider once (provider retries are off; Temporal retries the activity),
validates and bounds the structured output, and returns JSON. Logs carry
sizes and model names, never prompt or response text.
"""

from __future__ import annotations

import re

from pydantic import BaseModel
from temporalio import activity

from app.activities.ai_schemas import (
    ClassificationOutput,
    ClassifyInput,
    GeneratedReport,
    GenerateReportInput,
    ReportCitation,
    ReportSection,
    SummarizeInput,
    SummaryOutput,
)
from app.activities.common import (
    dump_step_output,
    keep_alive,
    parse_step_input,
    raise_application_error,
)
from app.agents import prompts
from app.integrations import errors as e
from app.integrations import factory
from app.integrations.errors import IntegrationError
from app.integrations.settings import get_ai_settings
from app.integrations.types import SourceRef, clip

CITATION_MARKER = re.compile(r"\[([A-Z][0-9]{1,3})\]")

# ------------------------------------------------- LLM structured outputs
# Plain models (no defaults / constraints): valid OpenAI strict schemas.


class SummaryDraft(BaseModel):
    summary: str
    key_points: list[str]


class ClassificationDraft(BaseModel):
    labels: list[str]
    confidence: float
    rationale: str


class SectionDraft(BaseModel):
    heading: str
    body: str


class ReportDraft(BaseModel):
    title: str
    executive_summary: str
    sections: list[SectionDraft]


def _word_count(*texts: str) -> int:
    return sum(len(t.split()) for t in texts)


@activity.defn(name="llm.summarize.v1")
async def summarize_activity(payload: dict) -> dict:
    data = parse_step_input(SummarizeInput, payload)
    settings = get_ai_settings()
    try:
        llm = factory.build_llm_provider()
        async with keep_alive():
            result = await llm.generate(
                task="summarize",
                instructions=prompts.SUMMARIZE,
                payload=data.model_dump(),
                schema=SummaryDraft,
                model=settings.llm_model,
            )
    except IntegrationError as err:
        raise_application_error(err)
    draft = result.output
    summary = clip(draft.summary, 4000)
    activity.logger.info(
        "llm.summarize: %d chars -> %d words (%s)",
        len(data.text),
        _word_count(summary),
        result.model,
    )
    return dump_step_output(
        SummaryOutput(
            summary=summary,
            key_points=[clip(p, 300) for p in draft.key_points if p.strip()][:5],
            word_count=_word_count(summary),
            model=result.model,
        )
    )


@activity.defn(name="llm.classify.v1")
async def classify_activity(payload: dict) -> dict:
    data = parse_step_input(ClassifyInput, payload)
    settings = get_ai_settings()
    try:
        llm = factory.build_llm_provider()
        async with keep_alive():
            result = await llm.generate(
                task="classify",
                instructions=prompts.CLASSIFY,
                payload=data.model_dump(),
                schema=ClassificationDraft,
                model=settings.llm_model,
            )
        # Only allowlisted labels are accepted, canonicalised to the caller's
        # spelling. A label outside the set is an invalid output: retrying
        # samples again, within the activity's bounded attempts.
        canonical = {label.lower(): label for label in data.labels}
        chosen: list[str] = []
        for label in result.output.labels:
            match = canonical.get(label.strip().lower())
            if match and match not in chosen:
                chosen.append(match)
        if not chosen:
            raise IntegrationError(
                e.LLM_OUTPUT_INVALID,
                "LLM returned no label from the allowed set",
                retryable=True,
            )
    except IntegrationError as err:
        raise_application_error(err)
    if not data.multi_label:
        chosen = chosen[:1]
    return dump_step_output(
        ClassificationOutput(
            labels=chosen,
            primary_label=chosen[0],
            confidence=min(max(result.output.confidence, 0.0), 1.0),
            rationale=clip(result.output.rationale, 500),
            model=result.model,
        )
    )


def _numbered_sources(data: GenerateReportInput) -> list[SourceRef]:
    """Agent sources keep their ids; RAG-step citations become K1, K2, ..."""
    sources = list(data.sources)
    answer = clip(data.rag_answer or "", 300)
    for i, c in enumerate(data.rag_citations, start=1):
        sources.append(
            SourceRef(
                id=f"K{i}",
                origin="rag",
                title=f"{c.filename} p.{c.page_number}",
                snippet=answer,
                filename=c.filename,
                page_number=c.page_number,
                source_id=c.source_id,
                chunk_id=c.chunk_id,
            )
        )
    return sources


@activity.defn(name="llm.generate_report.v1")
async def generate_report_activity(payload: dict) -> dict:
    data = parse_step_input(GenerateReportInput, payload)
    settings = get_ai_settings()
    sources = _numbered_sources(data)
    try:
        llm = factory.build_llm_provider()
        async with keep_alive():
            result = await llm.generate(
                task="report",
                instructions=prompts.REPORT,
                payload={
                    "topic": data.topic,
                    "audience": data.audience,
                    "max_words": data.max_words,
                    "findings": data.findings,
                    "analysis": data.analysis,
                    "rag_answer": data.rag_answer,
                    "sources": [
                        {
                            "id": s.id,
                            "origin": s.origin,
                            "title": s.title,
                            "snippet": s.snippet,
                        }
                        for s in sources
                    ],
                },
                schema=ReportDraft,
                model=settings.report_model,
            )
    except IntegrationError as err:
        raise_application_error(err)

    draft = result.output
    sections = [
        ReportSection(heading=clip(s.heading, 200), body=s.body.strip()[:6000])
        for s in draft.sections
        if s.heading.strip() or s.body.strip()
    ][:8]
    summary = draft.executive_summary.strip()[:3000]

    # Citations are built from the sources the text actually references, so
    # provenance (URL, file, page, chunk) comes from retrieval, not the model.
    # Markers naming unknown ids are left in place for the validator.
    by_id = {s.id: s for s in sources}
    cited: list[ReportCitation] = []
    for text in [summary, *(s.body for s in sections)]:
        for ref in CITATION_MARKER.findall(text):
            src = by_id.get(ref)
            if src is not None and all(c.id != ref for c in cited):
                cited.append(
                    ReportCitation(
                        id=src.id,
                        origin=src.origin,
                        title=src.title,
                        url=src.url,
                        filename=src.filename,
                        page_number=src.page_number,
                        source_id=src.source_id,
                        chunk_id=src.chunk_id,
                    )
                )
    words = _word_count(summary, *(s.body for s in sections))
    activity.logger.info(
        "llm.generate_report: %d sections, %d words, %d/%d sources cited (%s)",
        len(sections),
        words,
        len(cited),
        len(sources),
        result.model,
    )
    return dump_step_output(
        GeneratedReport(
            topic=data.topic,
            title=clip(draft.title, 300),
            executive_summary=summary,
            sections=sections,
            citations=cited,
            word_count=words,
            model=result.model,
        )
    )
