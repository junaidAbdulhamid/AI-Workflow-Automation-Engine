"""Approved tool registry.

Agents can call only the tools listed here, by name, through
``ToolExecutor``. Each tool has a fixed implementation, strict input/output
schemas and permission metadata. What is deliberately *not* here:

- no tool that fetches a caller-supplied URL (no SSRF / unrestricted network)
- no Python, shell or code execution
- no tool with external side effects (``write_external``): those stay
  disabled until idempotency keys and authorization exist for them, and the
  executor refuses them even if one is registered by mistake

Credentials are resolved inside the tool implementation from worker
settings; tool inputs and outputs never contain them.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationError, field_validator

from app.activities.research import lookup_company
from app.integrations import errors as e
from app.integrations.errors import IntegrationError
from app.integrations.rag import MAX_QUESTION_CHARS, RAGClient
from app.integrations.search import MAX_QUERY_CHARS, SearchProvider
from app.integrations.types import RAGAnswer, SearchResponse, StrictModel

SideEffects = Literal["none", "read_external", "write_external"]

# Permission names (also used by the activity registry).
PERM_LLM = "llm:invoke"
PERM_SEARCH = "network:web_search"
PERM_RAG = "network:rag_service"


def no_control_chars(value: str) -> str:
    if any(ord(c) < 32 and c not in "\t\n\r" for c in value):
        raise ValueError("must not contain control characters")
    return value


# -------------------------------------------------------------- tool schemas


class WebSearchArgs(StrictModel):
    query: str = Field(min_length=1, max_length=MAX_QUERY_CHARS)
    max_results: int = Field(default=5, ge=1, le=10)

    _clean = field_validator("query")(no_control_chars)


class RAGQueryArgs(StrictModel):
    question: str = Field(min_length=1, max_length=MAX_QUESTION_CHARS)

    _clean = field_validator("question")(no_control_chars)


class CompanyLookupArgs(StrictModel):
    company_name: str = Field(min_length=1, max_length=200)

    _clean = field_validator("company_name")(no_control_chars)


class CompanyFacts(StrictModel):
    company_name: str
    industry: str
    headquarters: str
    employees: int
    founded: int
    key_facts: list[str]
    source: Literal["fixture", "synthetic"]


# ------------------------------------------------------------ dependencies


@dataclass
class ToolDeps:
    """Clients a tool may use; built from worker settings by the caller."""

    search: SearchProvider | None = None
    rag: RAGClient | None = None
    search_max_results: int = 5


ToolHandler = Callable[[ToolDeps, Any], Awaitable[BaseModel]]


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    input_model: type[BaseModel]
    output_model: type[BaseModel]
    handler: ToolHandler
    permissions: frozenset[str] = field(default_factory=frozenset)
    side_effects: SideEffects = "none"


def _missing(tool: str) -> IntegrationError:
    return IntegrationError(
        e.INTEGRATION_CONFIG_ERROR,
        f"Tool {tool!r} has no client configured",
        retryable=False,
    )


async def _web_search(deps: ToolDeps, args: WebSearchArgs) -> SearchResponse:
    if deps.search is None:
        raise _missing("web_search")
    limit = min(args.max_results, deps.search_max_results)
    return await deps.search.search(args.query, limit)


async def _rag_query(deps: ToolDeps, args: RAGQueryArgs) -> RAGAnswer:
    if deps.rag is None:
        raise _missing("rag_query")
    return await deps.rag.query(args.question)


async def _company_lookup(deps: ToolDeps, args: CompanyLookupArgs) -> CompanyFacts:
    profile = lookup_company(args.company_name)
    return CompanyFacts(
        company_name=profile.company_name,
        industry=profile.industry,
        headquarters=profile.headquarters,
        employees=profile.employees,
        founded=profile.founded,
        key_facts=list(profile.key_facts),
        source=profile.source,  # type: ignore[arg-type]
    )


_TOOLS = (
    ToolSpec(
        name="web_search",
        description="Search the public web; returns titles, URLs and snippets.",
        input_model=WebSearchArgs,
        output_model=SearchResponse,
        handler=_web_search,
        permissions=frozenset({PERM_SEARCH}),
        side_effects="read_external",
    ),
    ToolSpec(
        name="rag_query",
        description="Ask the internal Agentic RAG service; returns a cited answer.",
        input_model=RAGQueryArgs,
        output_model=RAGAnswer,
        handler=_rag_query,
        permissions=frozenset({PERM_RAG}),
        side_effects="read_external",
    ),
    ToolSpec(
        name="company_lookup",
        description="Look up a company profile from the local reference data.",
        input_model=CompanyLookupArgs,
        output_model=CompanyFacts,
        handler=_company_lookup,
    ),
)

TOOL_REGISTRY: Mapping[str, ToolSpec] = MappingProxyType({t.name: t for t in _TOOLS})


class ToolExecutor:
    """Runs approved tools by name, within an allowlist and a call budget."""

    def __init__(
        self,
        deps: ToolDeps,
        *,
        allowed: frozenset[str],
        max_calls: int,
        registry: Mapping[str, ToolSpec] = TOOL_REGISTRY,
        before_call: Callable[[str], Awaitable[None]] | None = None,
    ):
        self._deps = deps
        self._allowed = allowed
        self._registry = registry
        self._before_call = before_call
        self.max_calls = max_calls
        self.calls = 0
        self.log: list[str] = []

    @property
    def remaining(self) -> int:
        return max(self.max_calls - self.calls, 0)

    async def call(self, name: str, args: Mapping[str, Any]) -> BaseModel:
        spec = self._registry.get(name)
        if spec is None or name not in self._allowed:
            raise IntegrationError(
                e.TOOL_NOT_ALLOWED,
                f"Tool {name!r} is not approved for this agent",
                retryable=False,
            )
        if spec.side_effects == "write_external":
            raise IntegrationError(
                e.TOOL_NOT_ALLOWED,
                f"Tool {name!r} has external side effects, which are disabled",
                retryable=False,
            )
        if self.calls >= self.max_calls:
            raise IntegrationError(
                e.TOOL_BUDGET_EXCEEDED,
                f"Tool-call budget of {self.max_calls} exhausted",
                retryable=False,
            )
        try:
            parsed = spec.input_model.model_validate(dict(args))
        except ValidationError:
            raise IntegrationError(
                e.TOOL_INPUT_INVALID,
                f"Invalid arguments for tool {name!r}",
                retryable=False,
            ) from None
        if self._before_call is not None:
            await self._before_call(name)
        self.calls += 1
        self.log.append(name)
        return await spec.handler(self._deps, parsed)
