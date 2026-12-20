"""The LangGraph research agent as a Temporal activity.

The compiled graph runs entirely inside this activity. Temporal therefore
treats the whole agent run as one unit: if the worker crashes or the attempt
fails retryably, the next attempt starts the graph again from the beginning
(it does not resume at the node that was running). Heartbeats name the
current node so a stuck or dead attempt is visible and detected quickly.

Heartbeat details are diagnostics only. They do **not** restore LangGraph
state on a retry; nothing here checkpoints the graph (see README, "Heartbeats
and crash recovery").
"""

from __future__ import annotations

from temporalio import activity

from app.activities.ai_schemas import ResearchAgentInput, ResearchAgentOutput
from app.activities.budget import charge_tool, current_budget
from app.activities.common import (
    dump_step_output,
    parse_step_input,
    raise_application_error,
)
from app.activities.heartbeat import Heartbeater, heartbeating
from app.agents.research_agent import (
    AgentLimits,
    AgentReport,
    AgentRequest,
    ResearchAgent,
)
from app.integrations import factory
from app.integrations.errors import IntegrationError
from app.integrations.settings import AISettings, get_ai_settings
from app.tools.registry import ToolDeps, ToolExecutor


def _build_agent(
    data: ResearchAgentInput, settings: AISettings, heartbeater: Heartbeater
) -> ResearchAgent:
    allowed = {"company_lookup"}
    deps = ToolDeps(search_max_results=settings.search_max_results)
    if data.use_web:
        deps.search = factory.build_search_provider()
        allowed.add("web_search")
    if data.use_rag:
        deps.rag = factory.build_rag_client()
        allowed.add("rag_query")
    budget = current_budget.get()

    async def charge_iteration() -> None:
        assert budget is not None
        await budget.reserve(agent_iterations=1)

    async def charge_agent_tool(name: str) -> None:
        provider = {"web_search": deps.search, "rag_query": deps.rag}.get(name)
        await charge_tool(provider is not None and provider.name != "mock")

    return ResearchAgent(
        factory.build_llm_provider(),
        ToolExecutor(
            deps,
            allowed=frozenset(allowed),
            max_calls=settings.agent_max_tool_calls,
            before_call=charge_agent_tool if budget is not None else None,
        ),
        AgentLimits(
            max_refinements=settings.agent_max_refinements,
            max_tool_calls=settings.agent_max_tool_calls,
            recursion_limit=settings.agent_recursion_limit,
            timeout_seconds=settings.agent_timeout_seconds,
        ),
        # The periodic heartbeats re-send the current node name, so the
        # recorded details always say where the attempt was.
        on_progress=heartbeater.update,
        before_iteration=charge_iteration if budget is not None else None,
        model=settings.llm_model,
    )


@activity.defn(name="agent.research.v1")
async def research_agent_activity(payload: dict) -> dict:
    data = parse_step_input(ResearchAgentInput, payload)
    settings = get_ai_settings()
    try:
        async with heartbeating(2.0) as heartbeater:
            agent = _build_agent(data, settings, heartbeater)
            report: AgentReport = await agent.run(AgentRequest(**data.model_dump()))
    except IntegrationError as err:
        raise_application_error(err)

    activity.logger.info(
        "agent.research attempt %d: nodes=%s stop=%s tool_calls=%d sources=%d",
        activity.info().attempt,
        ",".join(agent.trace),
        report.stop_reason,
        report.tool_calls,
        len(report.sources),
    )
    return dump_step_output(ResearchAgentOutput.model_validate(report.model_dump()))
