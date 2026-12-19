"""Allowlisted, versioned activity registry for DynamicWorkflow.

Workflow definitions can only reference activities listed here, by
``(name, version)``. Each entry maps to an already-imported, decorated
Temporal activity plus its input/output schema, its named and versioned
retry and timeout policies (app/registry/policies.py), the error types a
retry cannot fix (from the error catalog, app/registry/errors.py), and
permission metadata. There is no dynamic import, so a definition can never
make the worker load or run arbitrary code.

Temporal activity type names are frozen per version (``<name>.v<n>``), so a
changed implementation ships as a new version while executions that froze
the old one keep calling it. The three Module 1.2 activities keep their
original type names (``dynamic.*``) so in-flight 1.2 executions still find
them.

Side effects (Module 2.1):
- ``write_internal``: writes to this service's own PostgreSQL. Allowed; the
  write and its deduplication record commit in one transaction.
- ``write_external``: allowed only for activities that use a provider
  idempotency key *and* whose provider is mock-only (``mock_only``). Every
  other external write stays refused at definition validation.

Compensation (Saga): an activity with ``role="compensation"`` can only be
used as the registered compensation of a forward activity that lists it in
``compensations``. It cannot be a normal step.

The registry validates itself on import: every policy pair must satisfy
``policy_problems`` and every frozen error list must agree with the catalog.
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
from app.activities.batch import summarize_batch_activity
from app.activities.common import PAYLOAD_TOO_LARGE_ERROR
from app.activities.llm import (
    classify_activity,
    generate_report_activity,
    summarize_activity,
)
from app.activities.notify import send_correction_activity, send_email_activity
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
from app.activities.records import delete_report_activity, save_report_activity
from app.activities.retrieval import rag_query_activity, web_search_activity
from app.activities.saga_schemas import (
    CompensationRequest,
    CompensationResult,
    SaveReportInput,
    SaveReportOutput,
    SendEmailInput,
    SendEmailOutput,
    SummarizeBatchInput,
    SummarizeBatchOutput,
)
from app.activities.schemas import (
    CompanyProfile,
    CompanyReport,
    ResearchAnalysis,
    ResearchCompanyInput,
)
from app.integrations import errors as ie
from app.registry.errors import ERROR_CATALOG, NO_EFFECT_ERRORS, non_retryable
from app.registry.policies import (
    RETRY_AGENT,
    RETRY_COMPENSATION,
    RETRY_DB_WRITE,
    RETRY_PROVIDER,
    RETRY_QUICK,
    RETRY_RAG,
    RETRY_RESUMABLE,
    RETRY_SIDE_EFFECT,
    RETRY_STANDARD,
    TIMEOUT_AGENT,
    TIMEOUT_BATCH,
    TIMEOUT_COMPENSATION,
    TIMEOUT_DB_WRITE,
    TIMEOUT_LLM,
    TIMEOUT_LLM_REPORT,
    TIMEOUT_NOTIFY,
    TIMEOUT_QUICK,
    TIMEOUT_RAG,
    TIMEOUT_SEARCH,
    TIMEOUT_SIM_RESEARCH,
    TIMEOUT_SIM_STEP,
    RetryPolicySpec,
    TimeoutPolicySpec,
    policy_problems,
)
from app.registry.routing import CATEGORY_POOL, Pool
from app.tools.registry import PERM_LLM, PERM_RAG, PERM_SEARCH
from app.workflows.dynamic_types import NON_RETRYABLE_ACTIVITY_ERRORS

Category = Literal[
    "simulated", "llm", "agent", "rag", "tool", "quality", "records", "notify"
]
SideEffects = Literal["none", "read_external", "write_internal", "write_external"]
Role = Literal["step", "compensation"]
Idempotency = Literal["none", "natural", "ledger", "provider_key"]

DISABLED_SIDE_EFFECTS: frozenset[str] = frozenset({"write_external"})

PERM_DB_WRITE = "db:write"
PERM_NOTIFY = "notify:send"

# Errors no activity should ever retry (bad input, bad config, too large).
_BASE_NON_RETRYABLE = non_retryable(
    *NON_RETRYABLE_ACTIVITY_ERRORS,
    INVALID_STEP_INPUT_ERROR,
    PAYLOAD_TOO_LARGE_ERROR,
    ie.INTEGRATION_CONFIG_ERROR,
)
_LLM_NON_RETRYABLE = non_retryable(
    ie.LLM_AUTH_ERROR,
    ie.LLM_QUOTA_EXCEEDED,
    ie.LLM_REQUEST_ERROR,
    ie.LLM_REFUSED,
)
_RAG_NON_RETRYABLE = non_retryable(
    ie.RAG_AUTH_ERROR, ie.RAG_REQUEST_ERROR, ie.RAG_RESPONSE_INVALID
)
_SEARCH_NON_RETRYABLE = non_retryable(
    ie.SEARCH_AUTH_ERROR,
    ie.SEARCH_QUOTA_EXCEEDED,
    ie.SEARCH_REQUEST_ERROR,
    ie.SEARCH_RESPONSE_INVALID,
)
# Module 2.1
_SIDE_EFFECT_NON_RETRYABLE = non_retryable(
    ie.UNSUPPORTED_OPERATION,
    ie.IDEMPOTENCY_CONFLICT,
    ie.OPERATION_COMPENSATED,
    ie.OPERATION_OUTCOME_UNKNOWN,
)
_NOTIFY_NON_RETRYABLE = non_retryable(
    ie.NOTIFY_AUTH_ERROR, ie.NOTIFY_QUOTA_EXCEEDED, ie.NOTIFY_REQUEST_ERROR
)


@dataclass(frozen=True)
class RegisteredActivity:
    name: str
    activity_type: str  # Temporal activity type name used by the worker
    function: Callable[[dict], Awaitable[dict]]
    input_model: type[BaseModel]
    output_model: type[BaseModel]
    description: str
    timeouts: TimeoutPolicySpec
    retry: RetryPolicySpec = RETRY_STANDARD
    version: int = 1
    category: Category = "simulated"
    permissions: frozenset[str] = field(default_factory=frozenset)
    side_effects: SideEffects = "none"
    # None: the Module 1.2 behaviour (legacy constant, not frozen in the
    # snapshot), which keeps 1.2 snapshots byte-for-byte unchanged.
    non_retryable_errors: tuple[str, ...] | None = None
    # ---- Module 2.1 ----
    role: Role = "step"
    # (name, version) of the compensations a definition may attach.
    compensations: tuple[tuple[str, int], ...] = ()
    # Failures that prove the activity had no effect (no compensation needed).
    no_effect_errors: tuple[str, ...] = NO_EFFECT_ERRORS
    idempotency: Idempotency = "natural"
    # The only provider implementation is a mock (no real external effect).
    mock_only: bool = False

    # Flat views of the policies (the Module 1.2/1.3 attribute names).
    @property
    def start_to_close(self) -> timedelta:
        return self.timeouts.start_to_close

    @property
    def heartbeat(self) -> timedelta | None:
        return self.timeouts.heartbeat

    @property
    def schedule_to_close(self) -> timedelta | None:
        return self.timeouts.schedule_to_close

    @property
    def schedule_to_start(self) -> timedelta | None:
        return self.timeouts.schedule_to_start

    @property
    def retry_initial_interval(self) -> timedelta:
        return self.retry.initial_interval

    @property
    def retry_maximum_interval(self) -> timedelta:
        return self.retry.maximum_interval

    @property
    def retry_max_attempts(self) -> int:
        return self.retry.maximum_attempts

    @property
    def retry_backoff_coefficient(self) -> float:
        return self.retry.backoff_coefficient

    @property
    def pool(self) -> Pool:
        """Worker pool that runs this activity (Module 2.2 routing)."""
        return CATEGORY_POOL[self.category]


def side_effects_allowed(act: RegisteredActivity) -> bool:
    if act.side_effects not in DISABLED_SIDE_EFFECTS:
        return True
    # External writes: only idempotent, mock-only implementations.
    return act.idempotency == "provider_key" and act.mock_only


_ACTIVITIES = (
    # ---------------------------------------------- Module 1.2 (simulated)
    RegisteredActivity(
        name="research_company",
        activity_type="dynamic.research_company",
        function=research_company_step,
        input_model=ResearchCompanyInput,
        output_model=CompanyProfile,
        description="Look up a company profile (simulated).",
        timeouts=TIMEOUT_SIM_RESEARCH,
    ),
    RegisteredActivity(
        name="analyze_research",
        activity_type="dynamic.analyze_research",
        function=analyze_research_step,
        input_model=CompanyProfile,
        output_model=ResearchAnalysis,
        description="Score a company profile and flag risks (simulated).",
        timeouts=TIMEOUT_SIM_STEP,
    ),
    RegisteredActivity(
        name="generate_report",
        activity_type="dynamic.generate_report",
        function=generate_report_step,
        input_model=ResearchAnalysis,
        output_model=CompanyReport,
        description="Write a report from an analysis (simulated).",
        timeouts=TIMEOUT_SIM_STEP,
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
        timeouts=TIMEOUT_LLM,
        retry=RETRY_PROVIDER,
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
        timeouts=TIMEOUT_LLM,
        retry=RETRY_PROVIDER,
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
        timeouts=TIMEOUT_LLM_REPORT,
        retry=RETRY_PROVIDER,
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
        timeouts=TIMEOUT_AGENT,
        retry=RETRY_AGENT,
        permissions=frozenset({PERM_LLM, PERM_SEARCH, PERM_RAG}),
        side_effects="read_external",
        non_retryable_errors=(
            *_BASE_NON_RETRYABLE,
            *_LLM_NON_RETRYABLE,
            *_RAG_NON_RETRYABLE,
            *_SEARCH_NON_RETRYABLE,
            *non_retryable(
                ie.AGENT_LIMIT_EXCEEDED,
                ie.TOOL_NOT_ALLOWED,
                ie.TOOL_BUDGET_EXCEEDED,
                ie.TOOL_INPUT_INVALID,
            ),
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
        timeouts=TIMEOUT_RAG,
        retry=RETRY_RAG,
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
        timeouts=TIMEOUT_SEARCH,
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
        timeouts=TIMEOUT_QUICK,
        retry=RETRY_QUICK,
        non_retryable_errors=(
            *_BASE_NON_RETRYABLE,
            *non_retryable(REPORT_INVALID_ERROR),
        ),
    ),
    # ------------------------------------------- Long-running batch (2.1)
    RegisteredActivity(
        name="llm.summarize_batch",
        activity_type="llm.summarize_batch.v1",
        function=summarize_batch_activity,
        input_model=SummarizeBatchInput,
        output_model=SummarizeBatchOutput,
        description=(
            "Summarise up to 20 documents; persists each result and resumes "
            "from the last checkpoint after a crash or retry."
        ),
        category="llm",
        timeouts=TIMEOUT_BATCH,
        retry=RETRY_RESUMABLE,
        permissions=frozenset({PERM_LLM, PERM_DB_WRITE}),
        side_effects="read_external",
        idempotency="ledger",
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_LLM_NON_RETRYABLE),
    ),
    # -------------------------------------------- Saga: database (2.1)
    RegisteredActivity(
        name="records.save_report",
        activity_type="records.save_report.v1",
        function=save_report_activity,
        input_model=SaveReportInput,
        output_model=SaveReportOutput,
        description=(
            "Store a report in PostgreSQL (deduplicated; compensate with "
            "records.delete_report)."
        ),
        category="records",
        timeouts=TIMEOUT_DB_WRITE,
        retry=RETRY_DB_WRITE,
        permissions=frozenset({PERM_DB_WRITE}),
        side_effects="write_internal",
        idempotency="ledger",
        compensations=(("records.delete_report", 1),),
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_SIDE_EFFECT_NON_RETRYABLE),
    ),
    RegisteredActivity(
        name="records.delete_report",
        activity_type="records.delete_report.v1",
        function=delete_report_activity,
        input_model=CompensationRequest,
        output_model=CompensationResult,
        description="Compensation: delete the report records.save_report stored.",
        category="records",
        role="compensation",
        timeouts=TIMEOUT_COMPENSATION,
        retry=RETRY_COMPENSATION,
        permissions=frozenset({PERM_DB_WRITE}),
        side_effects="write_internal",
        idempotency="ledger",
        non_retryable_errors=(*_BASE_NON_RETRYABLE, *_SIDE_EFFECT_NON_RETRYABLE),
    ),
    # ----------------------------------------- Saga: notification (2.1)
    RegisteredActivity(
        name="notify.send_email",
        activity_type="notify.send_email.v1",
        function=send_email_activity,
        input_model=SendEmailInput,
        output_model=SendEmailOutput,
        description=(
            "Send an e-mail through the MOCK provider (never real) with an "
            "idempotency key; compensate with notify.send_correction."
        ),
        category="notify",
        timeouts=TIMEOUT_NOTIFY,
        retry=RETRY_SIDE_EFFECT,
        permissions=frozenset({PERM_NOTIFY, PERM_DB_WRITE}),
        side_effects="write_external",
        idempotency="provider_key",
        mock_only=True,
        compensations=(("notify.send_correction", 1),),
        non_retryable_errors=(
            *_BASE_NON_RETRYABLE,
            *_SIDE_EFFECT_NON_RETRYABLE,
            *_NOTIFY_NON_RETRYABLE,
        ),
    ),
    RegisteredActivity(
        name="notify.send_correction",
        activity_type="notify.send_correction.v1",
        function=send_correction_activity,
        input_model=CompensationRequest,
        output_model=CompensationResult,
        description=(
            "Compensation: e-mail cannot be unsent, so send a correcting "
            "message (MOCK provider) if the original was accepted."
        ),
        category="notify",
        role="compensation",
        timeouts=TIMEOUT_COMPENSATION,
        retry=RETRY_COMPENSATION,
        permissions=frozenset({PERM_NOTIFY, PERM_DB_WRITE}),
        side_effects="write_external",
        idempotency="provider_key",
        mock_only=True,
        non_retryable_errors=(
            *_BASE_NON_RETRYABLE,
            *_SIDE_EFFECT_NON_RETRYABLE,
            *_NOTIFY_NON_RETRYABLE,
        ),
    ),
)


def registry_problems(activities: tuple[RegisteredActivity, ...]) -> list[str]:
    """Static invariants of the registry (checked on import and in tests)."""
    problems: list[str] = []
    by_key = {(a.name, a.version): a for a in activities}
    for a in activities:
        where = f"{a.name} v{a.version}"
        problems += [f"{where}: {p}" for p in policy_problems(a.retry, a.timeouts)]
        for t in (*(a.non_retryable_errors or ()), *a.no_effect_errors):
            spec = ERROR_CATALOG.get(t)
            if spec is None:
                problems.append(f"{where}: {t} is not in the error catalog")
        for t in a.non_retryable_errors or ():
            if t in ERROR_CATALOG and ERROR_CATALOG[t].retryable is not False:
                problems.append(f"{where}: retryable {t} frozen as non-retryable")
        for comp in a.compensations:
            target = by_key.get(comp)
            if target is None or target.role != "compensation":
                problems.append(f"{where}: compensation {comp} is not registered")
        if a.role == "compensation" and a.compensations:
            problems.append(f"{where}: a compensation cannot itself be compensated")
        if a.category not in CATEGORY_POOL:
            problems.append(f"{where}: category {a.category!r} has no worker pool")
        if a.side_effects in ("write_internal", "write_external") and (
            a.idempotency not in ("ledger", "provider_key")
        ):
            problems.append(f"{where}: writes need ledger or provider-key idempotency")
    return problems


_PROBLEMS = registry_problems(_ACTIVITIES)
if _PROBLEMS:  # pragma: no cover - a programming error, caught by any import
    raise RuntimeError("Invalid activity registry: " + "; ".join(_PROBLEMS))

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


def worker_activities(pool: str | None = None) -> list[Callable]:
    """Activity functions a worker registers (all, or one pool's)."""
    return [a.function for a in _ACTIVITIES if pool is None or a.pool == pool]


def all_permissions() -> frozenset[str]:
    """Every capability some registered activity requires."""
    return frozenset(p for a in _ACTIVITIES for p in a.permissions)


def runtime_config_problems() -> list[str]:
    """Worker-startup check: integration timeouts must fit activity timeouts."""
    from app.integrations.settings import config_problems, get_ai_settings

    settings = get_ai_settings()
    problems = config_problems(settings)
    margin = 5.0  # leave time to classify the error and report it
    checks: tuple[tuple[str, float, str], ...] = (
        ("llm.summarize", settings.llm_timeout_seconds, "LLM_TIMEOUT_SECONDS"),
        ("llm.generate_report", settings.llm_timeout_seconds, "LLM_TIMEOUT_SECONDS"),
        ("rag.query", settings.rag_timeout_seconds, "RAG_TIMEOUT_SECONDS"),
        ("tools.web_search", settings.search_timeout_seconds, "SEARCH_TIMEOUT_SECONDS"),
        ("agent.research", settings.agent_timeout_seconds, "AGENT_TIMEOUT_SECONDS"),
    )
    # Module 2.1: a single provider request must also fit inside the
    # activities that make one per item (batch) or per attempt (notify).
    checks += (
        (
            "llm.summarize_batch",
            settings.llm_timeout_seconds + settings.batch_item_delay_seconds,
            "LLM_TIMEOUT_SECONDS + BATCH_ITEM_DELAY_SECONDS",
        ),
        (
            "notify.send_email",
            settings.notify_timeout_seconds,
            "NOTIFY_TIMEOUT_SECONDS",
        ),
        (
            "notify.send_correction",
            settings.notify_timeout_seconds,
            "NOTIFY_TIMEOUT_SECONDS",
        ),
    )
    for name, configured, env in checks:
        limit = ACTIVITY_REGISTRY[name].start_to_close.total_seconds() - margin
        if configured > limit:
            problems.append(f"{env}={configured:g} must be <= {limit:g}s ({name})")
    # The agent's own wall clock must leave room for at least one LLM call.
    if settings.llm_timeout_seconds >= settings.agent_timeout_seconds:
        problems.append(
            "LLM_TIMEOUT_SECONDS must be < AGENT_TIMEOUT_SECONDS (one LLM call "
            "must fit inside an agent run)"
        )
    return problems
