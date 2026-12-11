"""Allowlisted, versioned activity registry for DynamicWorkflow.

Workflow definitions can only reference activities listed here, by
``(name, version)``. Each entry maps to an already-imported, decorated
Temporal activity plus its input/output schema, timeout and retry policy,
the error types a retry cannot fix, and permission metadata. There is no
dynamic import, so a definition can never make the worker load or run
arbitrary code.

Temporal activity type names are frozen per version (``<name>.v<n>``), so a
changed implementation ships as a new version while executions that froze
the old one keep calling it. The three Module 1.2 activities keep their
original type names (``dynamic.*``) so in-flight 1.2 executions still find
them.

Side effects: activities with ``write_external`` side effects are refused at
definition validation (``DISABLED_SIDE_EFFECTS``) until idempotency keys and
authorization exist for them. None are registered today.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from types import MappingProxyType
from typing import Literal

from pydantic import BaseModel

from app.activities.agent import research_agent_activity
from app.activities.ai_schemas import (
    ClassificationOutput,
    ClassifyInput,
    GeneratedReport,
    GenerateReportInput,
    RAGQueryInput,
    RAGQueryOutput,
    ReportValidation,
    ResearchAgentInput,
    ResearchAgentOutput,
    SummarizeInput,
    SummaryOutput,
    WebSearchInput,
    WebSearchOutput,
)
from app.activities.common import PAYLOAD_TOO_LARGE_ERROR
from app.activities.llm import (
    classify_activity,
    generate_report_activity,
    summarize_activity,
)
from app.activities.pipeline import (
    INVALID_STEP_INPUT_ERROR,
    analyze_research_step,
    generate_report_step,
    research_company_step,
)
from app.activities.quality import (
    REPORT_INVALID_ERROR,
    ValidateReportStepInput,
    validate_report_activity,
)
from app.activities.retrieval import rag_query_activity, web_search_activity
from app.activities.schemas import (
    CompanyProfile,
    CompanyReport,
    ResearchAnalysis,
    ResearchCompanyInput,
)
from app.integrations import errors as ie
from app.tools.registry import PERM_LLM, PERM_RAG, PERM_SEARCH
from app.workflows.dynamic_types import NON_RETRYABLE_ACTIVITY_ERRORS

Category = Literal["simulated", "llm", "agent", "rag", "tool", "quality"]
SideEffects = Literal["none", "read_external", "write_external"]

DISABLED_SIDE_EFFECTS: frozenset[str] = frozenset({"write_external"})

# Errors no activity should ever retry (bad input, bad config, too large).
_BASE_NON_RETRYABLE = (
    *NON_RETRYABLE_ACTIVITY_ERRORS,
    INVALID_STEP_INPUT_ERROR,
    PAYLOAD_TOO_LARGE_ERROR,
    ie.INTEGRATION_CONFIG_ERROR,
)
_LLM_NON_RETRYABLE = (
    ie.LLM_AUTH_ERROR,
    ie.LLM_QUOTA_EXCEEDED,
    ie.LLM_REQUEST_ERROR,
    ie.LLM_REFUSED,
)
_RAG_NON_RETRYABLE = (ie.RAG_AUTH_ERROR, ie.RAG_REQUEST_ERROR, ie.RAG_RESPONSE_INVALID)
_SEARCH_NON_RETRYABLE = (
    ie.SEARCH_AUTH_ERROR,
    ie.SEARCH_QUOTA_EXCEEDED,
    ie.SEARCH_REQUEST_ERROR,
    ie.SEARCH_RESPONSE_INVALID,
)


@dataclass(frozen=True)
class RegisteredActivity:
    name: str
    activity_type: str  # Temporal activity type name used by the worker
    function: Callable[[dict], Awaitable[dict]]
    input_model: type[BaseModel]
    output_model: type[BaseModel]
    description: str
    start_to_close: timedelta
    heartbeat: timedelta | None = timedelta(seconds=5)
    retry_initial_interval: timedelta = timedelta(seconds=1)
    retry_maximum_interval: timedelta = timedelta(seconds=10)
    retry_max_attempts: int = 3
    retry_backoff_coefficient: float = 2.0
    version: int = 1
    category: Category = "simulated"
    permissions: frozenset[str] = field(default_factory=frozenset)
    side_effects: SideEffects = "none"
    # None: the Module 1.2 behaviour (legacy constant, not frozen in the
    # snapshot), which keeps 1.2 snapshots byte-for-byte unchanged.
    non_retryable_errors: tuple[str, ...] | None = None


_ACTIVITIES = (
    # ---------------------------------------------- Module 1.2 (simulated)
    RegisteredActivity(
        name="research_company",
        activity_type="dynamic.research_company",
        function=research_company_step,
        input_model=ResearchCompanyInput,
        output_model=CompanyProfile,
        description="Look up a company profile (simulated).",
        start_to_close=timedelta(seconds=30),
    ),
    RegisteredActivity(
        name="analyze_research",
        activity_type="dynamic.analyze_research",
        function=analyze_research_step,
        input_model=CompanyProfile,
        output_model=ResearchAnalysis,
        description="Score a company profile and flag risks (simulated).",
        start_to_close=timedelta(seconds=15),
    ),
    RegisteredActivity(
        name="generate_report",
        activity_type="dynamic.generate_report",
        function=generate_report_step,
        input_model=ResearchAnalysis,
        output_model=CompanyReport,
        description="Write a report from an analysis (simulated).",
        start_to_close=timedelta(seconds=15),
    ),
    # --------------------------------------------------------- LLM (1.3)
    RegisteredActivity(
        name="llm.summarize",
        activity_type="llm.summarize.v1",
        function=summarize_activity,
        input_model=SummarizeInput,
        output_model=SummaryOutput,
        description="Summarise text with the configured LLM (structured output).",
        category="llm",
        start_to_close=timedelta(seconds=60),
        heartbeat=timedelta(seconds=10),
        retry_initial_interval=timedelta(seconds=2),
        retry_maximum_interval=timedelta(seconds=30),
        permissions=frozenset({PERM_LLM}),
        side_effects="read_external",
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_LLM_NON_RETRYABLE),
    ),
    RegisteredActivity(
        name="llm.classify",
        activity_type="llm.classify.v1",
        function=classify_activity,
        input_model=ClassifyInput,
        output_model=ClassificationOutput,
        description="Classify text into caller-supplied labels with the LLM.",
        category="llm",
        start_to_close=timedelta(seconds=60),
        heartbeat=timedelta(seconds=10),
        retry_initial_interval=timedelta(seconds=2),
        retry_maximum_interval=timedelta(seconds=30),
        permissions=frozenset({PERM_LLM}),
        side_effects="read_external",
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_LLM_NON_RETRYABLE),
    ),
    RegisteredActivity(
        name="llm.generate_report",
        activity_type="llm.generate_report.v1",
        function=generate_report_activity,
        input_model=GenerateReportInput,
        output_model=GeneratedReport,
        description="Write a cited research report from findings and sources.",
        category="llm",
        start_to_close=timedelta(seconds=90),
        heartbeat=timedelta(seconds=10),
        retry_initial_interval=timedelta(seconds=2),
        retry_maximum_interval=timedelta(seconds=30),
        permissions=frozenset({PERM_LLM}),
        side_effects="read_external",
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_LLM_NON_RETRYABLE),
    ),
    # ------------------------------------------------------- Agent (1.3)
    RegisteredActivity(
        name="agent.research",
        activity_type="agent.research.v1",
        function=research_agent_activity,
        input_model=ResearchAgentInput,
        output_model=ResearchAgentOutput,
        description=(
            "Bounded LangGraph research agent: plan, retrieve (approved tools), "
            "analyse, evaluate, refine."
        ),
        category="agent",
        start_to_close=timedelta(seconds=180),
        heartbeat=timedelta(seconds=15),
        retry_initial_interval=timedelta(seconds=5),
        retry_maximum_interval=timedelta(seconds=30),
        retry_max_attempts=2,  # each attempt re-runs the whole graph
        permissions=frozenset({PERM_LLM, PERM_SEARCH, PERM_RAG}),
        side_effects="read_external",
        non_retryable_errors=(
            *_BASE_NON_RETRYABLE,
            *_LLM_NON_RETRYABLE,
            *_RAG_NON_RETRYABLE,
            *_SEARCH_NON_RETRYABLE,
            ie.AGENT_LIMIT_EXCEEDED,
            ie.TOOL_NOT_ALLOWED,
            ie.TOOL_BUDGET_EXCEEDED,
            ie.TOOL_INPUT_INVALID,
        ),
    ),
    # --------------------------------------------------- Retrieval (1.3)
    RegisteredActivity(
        name="rag.query",
        activity_type="rag.query.v1",
        function=rag_query_activity,
        input_model=RAGQueryInput,
        output_model=RAGQueryOutput,
        description="Ask the Agentic RAG service; returns a cited answer.",
        category="rag",
        start_to_close=timedelta(seconds=45),
        heartbeat=timedelta(seconds=10),
        retry_initial_interval=timedelta(seconds=2),
        retry_maximum_interval=timedelta(seconds=20),
        permissions=frozenset({PERM_RAG}),
        side_effects="read_external",
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_RAG_NON_RETRYABLE),
    ),
    RegisteredActivity(
        name="tools.web_search",
        activity_type="tools.web_search.v1",
        function=web_search_activity,
        input_model=WebSearchInput,
        output_model=WebSearchOutput,
        description="Approved web search (fixed provider endpoint).",
        category="tool",
        start_to_close=timedelta(seconds=20),
        heartbeat=timedelta(seconds=10),
        permissions=frozenset({PERM_SEARCH}),
        side_effects="read_external",
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_SEARCH_NON_RETRYABLE),
    ),
    # ----------------------------------------------------- Quality (1.3)
    RegisteredActivity(
        name="report.validate",
        activity_type="report.validate.v1",
        function=validate_report_activity,
        input_model=ValidateReportStepInput,
        output_model=ReportValidation,
        description="Deterministically check report structure and citations.",
        category="quality",
        start_to_close=timedelta(seconds=10),
        heartbeat=None,
        retry_max_attempts=2,
        non_retryable_errors=(*_BASE_NON_RETRYABLE, REPORT_INVALID_ERROR),
    ),
)

ACTIVITY_VERSIONS: Mapping[tuple[str, int], RegisteredActivity] = MappingProxyType(
    {(a.name, a.version): a for a in _ACTIVITIES}
)


def _latest() -> dict[str, RegisteredActivity]:
    latest: dict[str, RegisteredActivity] = {}
    for a in _ACTIVITIES:
        if a.name not in latest or a.version > latest[a.name].version:
            latest[a.name] = a
    return latest


# Name -> latest version (what an unversioned step resolves to).
ACTIVITY_REGISTRY: Mapping[str, RegisteredActivity] = MappingProxyType(_latest())


def get_activity(name: str, version: int | None = None) -> RegisteredActivity | None:
    if version is None:
        return ACTIVITY_REGISTRY.get(name)
    return ACTIVITY_VERSIONS.get((name, version))


def worker_activities() -> list[Callable]:
    """Activity functions the worker must register to serve DynamicWorkflow."""
    return [a.function for a in _ACTIVITIES]


def runtime_config_problems() -> list[str]:
    """Worker-startup check: integration timeouts must fit activity timeouts."""
    from app.integrations.settings import config_problems, get_ai_settings

    settings = get_ai_settings()
    problems = config_problems(settings)
    margin = 5.0  # leave time to classify the error and report it
    checks = (
        ("llm.summarize", settings.llm_timeout_seconds, "LLM_TIMEOUT_SECONDS"),
        ("llm.generate_report", settings.llm_timeout_seconds, "LLM_TIMEOUT_SECONDS"),
        ("rag.query", settings.rag_timeout_seconds, "RAG_TIMEOUT_SECONDS"),
        ("tools.web_search", settings.search_timeout_seconds, "SEARCH_TIMEOUT_SECONDS"),
        ("agent.research", settings.agent_timeout_seconds, "AGENT_TIMEOUT_SECONDS"),
    )
    for name, configured, env in checks:
        limit = ACTIVITY_REGISTRY[name].start_to_close.total_seconds() - margin
        if configured > limit:
            problems.append(f"{env}={configured:g} must be <= {limit:g}s ({name})")
    return problems
