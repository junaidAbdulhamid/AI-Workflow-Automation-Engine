"""Deterministic report validation (no LLM, no I/O).

Checks structure and citation integrity of a generated report and returns
the verdict plus the report itself, so a workflow's final output carries
both. With ``fail_on_invalid`` the step fails (non-retryably) instead.
"""

from __future__ import annotations

from pydantic import Field
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.activities.ai_schemas import (
    ReportValidation,
    ValidateReportInput,
    ValidationIssue,
)
from app.activities.common import dump_step_output, parse_step_input
from app.activities.llm import CITATION_MARKER

REPORT_INVALID_ERROR = "ReportInvalidError"


class ValidateReportStepInput(ValidateReportInput):
    fail_on_invalid: bool = Field(default=False)


def validate_report(data: ValidateReportInput) -> ReportValidation:
    report = data.report
    issues: list[ValidationIssue] = []

    def issue(code: str, message: str, location: str) -> None:
        issues.append(ValidationIssue(code=code, message=message, location=location))

    if not report.title.strip():
        issue("empty_title", "Report has no title", "title")
    if not report.executive_summary.strip():
        issue("empty_summary", "Executive summary is empty", "executive_summary")
    if len(report.sections) < data.min_sections:
        issue(
            "too_few_sections",
            f"Report has {len(report.sections)} section(s); "
            f"at least {data.min_sections} required",
            "sections",
        )
    headings: set[str] = set()
    for i, section in enumerate(report.sections):
        if not section.body.strip():
            issue(
                "empty_section",
                f"Section {section.heading!r} is empty",
                f"sections[{i}].body",
            )
        key = section.heading.strip().lower()
        if key in headings:
            issue(
                "duplicate_heading",
                f"Duplicate heading {section.heading!r}",
                f"sections[{i}].heading",
            )
        headings.add(key)

    known = {c.id for c in report.citations}
    texts = [("executive_summary", report.executive_summary)] + [
        (f"sections[{i}].body", s.body) for i, s in enumerate(report.sections)
    ]
    for location, text in texts:
        for ref in sorted(set(CITATION_MARKER.findall(text)) - known):
            issue(
                "unknown_citation",
                f"Citation [{ref}] does not match any retrieved source",
                location,
            )
    if data.require_citations and not report.citations:
        issue("no_citations", "Report cites no sources", "citations")
    if report.word_count > data.max_words:
        issue(
            "too_long",
            f"Report has {report.word_count} words; the limit is {data.max_words}",
            "word_count",
        )

    return ReportValidation(
        valid=not issues,
        issues=issues,
        word_count=report.word_count,
        citation_count=len(report.citations),
        report=report,
    )


@activity.defn(name="report.validate.v1")
async def validate_report_activity(payload: dict) -> dict:
    data = parse_step_input(ValidateReportStepInput, payload)
    verdict = validate_report(data)
    if data.fail_on_invalid and not verdict.valid:
        raise ApplicationError(
            f"Report failed validation with {len(verdict.issues)} issue(s)",
            {"issues": [i.model_dump() for i in verdict.issues]},
            type=REPORT_INVALID_ERROR,
            non_retryable=True,
        )
    return dump_step_output(verdict)
