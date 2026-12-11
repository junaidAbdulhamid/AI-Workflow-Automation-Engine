"""Bounded LangGraph research agent and the approved-tool executor (no I/O)."""

from __future__ import annotations

import asyncio
import dataclasses
from types import MappingProxyType

import pytest

from app.agents.research_agent import AgentLimits, AgentRequest, ResearchAgent
from app.integrations import errors as e
from app.integrations.errors import IntegrationError
from app.integrations.llm import MockLLMProvider
from app.integrations.rag import MockRAGClient
from app.integrations.search import MockSearch
from app.tools.registry import TOOL_REGISTRY, ToolDeps, ToolExecutor


def executor(
    *,
    allowed=("company_lookup", "web_search", "rag_query"),
    max_calls=8,
    registry=TOOL_REGISTRY,
):
    return ToolExecutor(
        ToolDeps(search=MockSearch(), rag=MockRAGClient()),
        allowed=frozenset(allowed),
        max_calls=max_calls,
        registry=registry,
    )


def never_sufficient(p):
    # Always asks for a fresh query, so only the code-enforced limits stop it.
    return {
        "sufficient": False,
        "missing_information": ["more"],
        "refined_query": f"{p['topic']} angle {p['round']}",
    }


def agent(llm=None, tools=None, **limits) -> ResearchAgent:
    return ResearchAgent(
        llm or MockLLMProvider(),
        tools or executor(),
        AgentLimits(**limits),
    )


async def test_sufficient_evidence_stops_after_one_round():
    a = agent()
    report = await a.run(AgentRequest(topic="Acme Corp", min_sources=3))

    assert a.trace == ["plan", "retrieve", "analyze", "evaluate"]
    assert report.stop_reason == "sufficient" and report.sufficient
    assert report.refinements == 0
    ids = [s.id for s in report.sources]
    assert ids[0] == "P1"  # curated profile first
    assert all(i[0] in "PW" for i in ids)
    assert len(ids) == len(set(ids))
    assert all("[" in f and "]" in f for f in report.findings)  # evidence ids


async def test_refinement_loop_is_bounded_by_max_refinements():
    llm = MockLLMProvider({"agent.evaluate": never_sufficient})
    a = agent(llm, max_refinements=2, max_tool_calls=20)
    report = await a.run(AgentRequest(topic="Acme Corp"))

    assert report.stop_reason == "max_refinements" and not report.sufficient
    assert report.refinements == 2
    assert a.trace.count("retrieve") == 3  # initial round + 2 refinements
    assert a.trace.count("evaluate") == 3
    assert report.queries[-2:] == ["Acme Corp angle 0", "Acme Corp angle 1"]


async def test_tool_budget_bounds_the_run():
    llm = MockLLMProvider({"agent.evaluate": never_sufficient})
    tools = executor(max_calls=3)
    report = await agent(llm, tools, max_refinements=3, max_tool_calls=3).run(
        AgentRequest(topic="Acme Corp", questions=["q1", "q2"])
    )
    assert report.stop_reason == "tool_budget"
    assert tools.calls == report.tool_calls == 3


async def test_repeated_refined_query_stops_the_loop():
    llm = MockLLMProvider(
        {
            "agent.evaluate": lambda p: {
                "sufficient": False,
                "missing_information": [],
                "refined_query": "  ACME CORP   overview ",  # same as a run query
            }
        }
    )
    report = await agent(llm).run(AgentRequest(topic="Acme Corp"))
    assert report.stop_reason == "no_new_queries" and report.refinements == 0


async def test_recursion_limit_is_a_hard_backstop():
    llm = MockLLMProvider({"agent.evaluate": never_sufficient})
    with pytest.raises(IntegrationError) as exc_info:
        await agent(llm, max_refinements=3, recursion_limit=6, max_tool_calls=20).run(
            AgentRequest(topic="Acme Corp")
        )
    assert exc_info.value.error_type == e.AGENT_LIMIT_EXCEEDED
    assert not exc_info.value.retryable


async def test_wall_clock_timeout():
    class SlowLLM(MockLLMProvider):
        async def generate(self, **kwargs):
            await asyncio.sleep(5)

    with pytest.raises(IntegrationError) as exc_info:
        await agent(SlowLLM(), timeout_seconds=0.05).run(AgentRequest(topic="x"))
    assert exc_info.value.error_type == e.AGENT_TIMEOUT
    assert exc_info.value.retryable


async def test_rag_evidence_keeps_provenance():
    report = await agent().run(
        AgentRequest(topic="Acme Corp", use_web=False, use_rag=True, min_sources=1)
    )
    rag = [s for s in report.sources if s.origin == "rag"]
    assert rag and rag[0].id == "R1"
    assert (rag[0].filename, rag[0].page_number, rag[0].source_id, rag[0].chunk_id) == (
        "operations_handbook.pdf",
        4,
        1,
        11,
    )


async def test_disallowed_tool_fails_the_run():
    tools = executor(allowed=("company_lookup",))  # web_search not approved
    with pytest.raises(IntegrationError) as exc_info:
        await agent(tools=tools).run(AgentRequest(topic="Acme Corp", use_web=True))
    assert exc_info.value.error_type == e.TOOL_NOT_ALLOWED


async def test_llm_failure_propagates_unchanged():
    llm = MockLLMProvider(
        failures={
            "agent.analyze": IntegrationError(
                e.LLM_AUTH_ERROR, "bad key", retryable=False
            )
        }
    )
    with pytest.raises(IntegrationError) as exc_info:
        await agent(llm).run(AgentRequest(topic="Acme Corp"))
    assert exc_info.value.error_type == e.LLM_AUTH_ERROR


async def test_model_output_is_bounded():
    llm = MockLLMProvider(
        {
            "agent.plan": lambda p: {
                "queries": ["q"] * 50 + [f"q{i}" for i in range(50)],
                "rationale": "r",
            },
            "agent.analyze": lambda p: {
                "summary": "s" * 10_000,
                "findings": ["f"] * 100,
                "analysis": "a",
            },
        }
    )
    tools = executor(max_calls=20)
    report = await agent(llm, tools, max_tool_calls=20).run(AgentRequest(topic="t"))
    assert len(report.queries) <= 3 + 2  # 3 per round, 1 per refinement
    assert len(report.findings) <= 8
    assert len(report.summary) <= 2000
    assert len(report.sources) <= 15


# --------------------------------------------------------------- tools


async def test_executor_rejects_unknown_tools_and_bad_arguments():
    tools = executor()
    for name in ("shell", "python", "http_get", "fetch_url"):
        with pytest.raises(IntegrationError) as exc_info:
            await tools.call(name, {"url": "http://169.254.169.254/"})
        assert exc_info.value.error_type == e.TOOL_NOT_ALLOWED
    for args in (
        {"query": ""},
        {"query": "x" * 401},
        {"query": "a\x00b"},
        {"query": "q", "url": "http://x"},
    ):
        with pytest.raises(IntegrationError) as exc_info:
            await tools.call("web_search", args)
        assert exc_info.value.error_type == e.TOOL_INPUT_INVALID
    assert tools.calls == 0  # rejected calls do not consume budget


async def test_executor_enforces_budget():
    tools = executor(max_calls=1)
    await tools.call("company_lookup", {"company_name": "Acme Corp"})
    with pytest.raises(IntegrationError) as exc_info:
        await tools.call("company_lookup", {"company_name": "Acme Corp"})
    assert exc_info.value.error_type == e.TOOL_BUDGET_EXCEEDED


async def test_executor_refuses_side_effecting_tools_even_if_registered():
    spec = dataclasses.replace(
        TOOL_REGISTRY["company_lookup"],
        name="send_email",
        side_effects="write_external",
    )
    registry = MappingProxyType({**TOOL_REGISTRY, "send_email": spec})
    tools = executor(allowed=("send_email",), registry=registry)
    with pytest.raises(IntegrationError) as exc_info:
        await tools.call("send_email", {"company_name": "x"})
    assert exc_info.value.error_type == e.TOOL_NOT_ALLOWED


@pytest.mark.parametrize("refinements", [0, 1, 2, 3])
async def test_configured_minimum_recursion_limit_is_exactly_enough(refinements):
    """config_problems' minimum must let a full run finish, and one less must not."""
    from app.integrations.settings import AISettings, config_problems

    minimum = next(
        limit
        for limit in range(5, 51)
        if not config_problems(
            AISettings(
                agent_max_refinements=refinements,
                agent_recursion_limit=limit,
                _env_file=None,
            )
        )
    )
    llm = MockLLMProvider({"agent.evaluate": never_sufficient})
    report = await agent(
        llm, max_refinements=refinements, recursion_limit=minimum, max_tool_calls=20
    ).run(AgentRequest(topic="Acme Corp"))
    assert report.refinements == refinements
    with pytest.raises(IntegrationError):
        await agent(
            llm,
            max_refinements=refinements,
            recursion_limit=minimum - 1,
            max_tool_calls=20,
        ).run(AgentRequest(topic="Acme Corp"))


def test_approved_tools_are_read_only_and_fixed():
    assert set(TOOL_REGISTRY) == {"web_search", "rag_query", "company_lookup"}
    for spec in TOOL_REGISTRY.values():
        assert spec.side_effects != "write_external"
        assert "url" not in spec.input_model.model_fields
