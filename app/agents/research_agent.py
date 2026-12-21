"""Bounded LangGraph research agent.

Graph::

    START -> plan -> retrieve -> analyze -> evaluate --sufficient/limit--> END
                        ^                      |
                        +------- refine <------+  (insufficient, budget left)

- plan:     LLM turns the topic into up to 3 search queries.
- retrieve: approved tools only (company_lookup, web_search, rag_query),
            through a ToolExecutor with a hard call budget.
- analyze:  LLM condenses the evidence into findings with evidence ids.
- evaluate: LLM judges sufficiency; the node then decides deterministically
            whether to refine or stop (limits are enforced in code, not left
            to the model).
- refine:   queue the single refined query for another retrieval round.

Bounds (all enforced in code):
- ``max_refinements`` extra retrieval rounds,
- ``max_tool_calls`` across the whole run (ToolExecutor),
- LangGraph ``recursion_limit`` as a backstop against routing bugs,
- ``timeout_seconds`` wall-clock limit for the whole run.

Durability: this agent keeps its state in memory only. When it runs inside a
Temporal activity, the activity is the unit of recovery: a crash or retry
re-runs the graph from START. No node-level checkpoint is written (see the
README section "Activity-level recovery vs node-level checkpointing").
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal, TypedDict

from langgraph.errors import GraphRecursionError
from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, Field

from app.agents import prompts
from app.integrations import errors as e
from app.integrations.errors import IntegrationError
from app.integrations.llm import LLMProvider
from app.integrations.types import (
    MAX_SNIPPET_CHARS,
    RAGAnswer,
    SearchResponse,
    SourceRef,
    clip,
)
from app.observability.runtime import measured
from app.tools.registry import CompanyFacts, ToolExecutor

StopReason = Literal["sufficient", "max_refinements", "tool_budget", "no_new_queries"]

MAX_SOURCES = 15
MAX_FINDINGS = 8

# ----------------------------------------------------- LLM output schemas
# Plain fields only (no defaults, no constraints) so they are valid
# OpenAI strict structured-output schemas; bounds are applied after parsing.


class ResearchPlan(BaseModel):
    queries: list[str]
    rationale: str


class EvidenceAnalysis(BaseModel):
    summary: str
    findings: list[str]
    analysis: str


class ContextEvaluation(BaseModel):
    sufficient: bool
    missing_information: list[str]
    refined_query: str | None


# ------------------------------------------------------------- run models


@dataclass(frozen=True)
class AgentLimits:
    max_refinements: int = 2
    max_tool_calls: int = 8
    recursion_limit: int = 25
    timeout_seconds: float = 150.0
    max_queries_per_round: int = 3


class AgentRequest(BaseModel):
    topic: str
    questions: list[str] = Field(default_factory=list)
    use_web: bool = True
    use_rag: bool = False
    min_sources: int = 3


class AgentReport(BaseModel):
    topic: str
    summary: str
    findings: list[str]
    analysis: str
    sources: list[SourceRef]
    sufficient: bool
    stop_reason: StopReason
    refinements: int
    tool_calls: int
    queries: list[str]
    missing_information: list[str]


class AgentState(TypedDict, total=False):
    request: AgentRequest
    pending: list[str]
    queries_run: list[str]
    sources: list[SourceRef]
    profile_done: bool
    summary: str
    findings: list[str]
    analysis: str
    sufficient: bool
    missing: list[str]
    refined_query: str | None
    refinements: int
    stop_reason: StopReason | None


def _norm(query: str) -> str:
    return " ".join(query.lower().split())


class ResearchAgent:
    def __init__(
        self,
        llm: LLMProvider,
        tools: ToolExecutor,
        limits: AgentLimits,
        *,
        on_progress: Callable[[str], None] | None = None,
        before_iteration: Callable[[], Awaitable[None]] | None = None,
        model: str | None = None,
    ):
        self._llm = llm
        self._tools = tools
        self._limits = limits
        self._progress = on_progress or (lambda _node: None)
        self._model = model
        self._before_iteration = before_iteration
        self.trace: list[str] = []
        self._graph = self._build()

    # ---------------------------------------------------------------- graph

    def _build(self):
        graph = StateGraph(AgentState)
        graph.add_node("plan", self._plan)
        graph.add_node("retrieve", self._retrieve)
        graph.add_node("analyze", self._analyze)
        graph.add_node("evaluate", self._evaluate)
        graph.add_node("refine", self._refine)
        graph.add_edge(START, "plan")
        graph.add_edge("plan", "retrieve")
        graph.add_edge("retrieve", "analyze")
        graph.add_edge("analyze", "evaluate")
        graph.add_conditional_edges(
            "evaluate",
            lambda s: "finish" if s.get("stop_reason") else "refine",
            {"finish": END, "refine": "refine"},
        )
        graph.add_edge("refine", "retrieve")
        return graph.compile()

    def _enter(self, node: str) -> None:
        self.trace.append(node)
        self._progress(node)

    @measured("langgraph.research")
    async def run(self, request: AgentRequest) -> AgentReport:
        initial: AgentState = {
            "request": request,
            "pending": [],
            "queries_run": [],
            "sources": [],
            "profile_done": False,
            "refinements": 0,
            "stop_reason": None,
        }
        try:
            async with asyncio.timeout(self._limits.timeout_seconds):
                state = await self._graph.ainvoke(
                    initial, config={"recursion_limit": self._limits.recursion_limit}
                )
        except TimeoutError:
            raise IntegrationError(
                e.AGENT_TIMEOUT,
                f"Research agent exceeded {self._limits.timeout_seconds:g}s",
                retryable=True,
            ) from None
        except GraphRecursionError:
            raise IntegrationError(
                e.AGENT_LIMIT_EXCEEDED,
                f"Research agent exceeded the recursion limit "
                f"({self._limits.recursion_limit})",
                retryable=False,
            ) from None

        return AgentReport(
            topic=request.topic,
            summary=state.get("summary", ""),
            findings=state.get("findings", []),
            analysis=state.get("analysis", ""),
            sources=state["sources"],
            sufficient=bool(state.get("sufficient")),
            stop_reason=state["stop_reason"] or "sufficient",
            refinements=state["refinements"],
            tool_calls=self._tools.calls,
            queries=state["queries_run"],
            missing_information=state.get("missing", []),
        )

    # ---------------------------------------------------------------- nodes

    async def _plan(self, state: AgentState) -> dict[str, Any]:
        self._enter("plan")
        if self._before_iteration is not None:
            await self._before_iteration()
        req = state["request"]
        result = await self._llm.generate(
            task="agent.plan",
            instructions=prompts.PLAN,
            payload={
                "topic": req.topic,
                "questions": req.questions,
                "max_queries": self._limits.max_queries_per_round,
            },
            schema=ResearchPlan,
            model=self._model,
        )
        queries: list[str] = []
        for q in result.output.queries:
            q = clip(q, 300)
            if q and _norm(q) not in {_norm(x) for x in queries}:
                queries.append(q)
        if not queries:
            queries = [req.topic]
        return {"pending": queries[: self._limits.max_queries_per_round]}

    async def _retrieve(self, state: AgentState) -> dict[str, Any]:
        self._enter("retrieve")
        req = state["request"]
        sources = list(state["sources"])
        seen_urls = {s.url for s in sources if s.url}
        counters = {
            o: sum(1 for s in sources if s.origin == o)
            for o in ("web", "rag", "profile")
        }

        def add(source: dict[str, Any]) -> None:
            if len(sources) >= MAX_SOURCES:
                return
            origin = source["origin"]
            counters[origin] += 1
            prefix = {"web": "W", "rag": "R", "profile": "P"}[origin]
            sources.append(SourceRef(id=f"{prefix}{counters[origin]}", **source))

        update: dict[str, Any] = {}
        if not state["profile_done"] and self._tools.remaining:
            facts = await self._tools.call(
                "company_lookup", {"company_name": req.topic}
            )
            assert isinstance(facts, CompanyFacts)
            if facts.source == "fixture":  # synthetic profiles are not evidence
                add(
                    {
                        "origin": "profile",
                        "title": f"{facts.company_name} reference profile",
                        "snippet": clip(
                            f"{facts.company_name}: {facts.industry}, HQ "
                            f"{facts.headquarters}, ~{facts.employees:,} employees, "
                            f"founded {facts.founded}. " + " ".join(facts.key_facts),
                            MAX_SNIPPET_CHARS,
                        ),
                    }
                )
            update["profile_done"] = True

        queries_run = list(state["queries_run"])
        for query in state["pending"]:
            queries_run.append(query)
            if req.use_web and self._tools.remaining:
                found = await self._tools.call("web_search", {"query": query})
                assert isinstance(found, SearchResponse)
                for r in found.results:
                    if r.url not in seen_urls:
                        seen_urls.add(r.url)
                        add(
                            {
                                "origin": "web",
                                "title": r.title,
                                "url": r.url,
                                "snippet": r.snippet,
                            }
                        )
            if req.use_rag and self._tools.remaining:
                rag = await self._tools.call("rag_query", {"question": query})
                assert isinstance(rag, RAGAnswer)
                if not rag.abstained:
                    for c in rag.citations[:3]:
                        add(
                            {
                                "origin": "rag",
                                "title": f"{c.filename} p.{c.page_number}",
                                "snippet": clip(rag.answer, 300),
                                "filename": c.filename,
                                "page_number": c.page_number,
                                "source_id": c.source_id,
                                "chunk_id": c.chunk_id,
                            }
                        )
        update.update({"sources": sources, "queries_run": queries_run, "pending": []})
        return update

    async def _analyze(self, state: AgentState) -> dict[str, Any]:
        self._enter("analyze")
        req = state["request"]
        result = await self._llm.generate(
            task="agent.analyze",
            instructions=prompts.ANALYZE,
            payload={
                "topic": req.topic,
                "questions": req.questions,
                "evidence": [
                    {
                        "id": s.id,
                        "origin": s.origin,
                        "title": s.title,
                        "snippet": s.snippet,
                    }
                    for s in state["sources"]
                ],
            },
            schema=EvidenceAnalysis,
            model=self._model,
        )
        out = result.output
        return {
            "summary": clip(out.summary, 2000),
            "findings": [clip(f, 500) for f in out.findings if f.strip()][
                :MAX_FINDINGS
            ],
            "analysis": clip(out.analysis, 4000),
        }

    async def _evaluate(self, state: AgentState) -> dict[str, Any]:
        self._enter("evaluate")
        req = state["request"]
        result = await self._llm.generate(
            task="agent.evaluate",
            instructions=prompts.EVALUATE,
            payload={
                "topic": req.topic,
                "questions": req.questions,
                "findings": state.get("findings", []),
                "evidence_count": len(state["sources"]),
                "min_sources": req.min_sources,
                "queries_run": state["queries_run"],
                "round": state["refinements"],
            },
            schema=ContextEvaluation,
            model=self._model,
        )
        verdict = result.output
        refined = clip(verdict.refined_query or "", 300)
        update: dict[str, Any] = {
            "sufficient": verdict.sufficient,
            "missing": [clip(m, 300) for m in verdict.missing_information][:5],
            "refined_query": refined or None,
        }
        # Deterministic stop decision: the model advises, code enforces.
        stop: StopReason | None = None
        if verdict.sufficient:
            stop = "sufficient"
        elif state["refinements"] >= self._limits.max_refinements:
            stop = "max_refinements"
        elif self._tools.remaining == 0:
            stop = "tool_budget"
        elif not refined or _norm(refined) in {_norm(q) for q in state["queries_run"]}:
            stop = "no_new_queries"
        update["stop_reason"] = stop
        return update

    async def _refine(self, state: AgentState) -> dict[str, Any]:
        self._enter("refine")
        if self._before_iteration is not None:
            await self._before_iteration()
        return {
            "pending": [state["refined_query"]],
            "refinements": state["refinements"] + 1,
        }
