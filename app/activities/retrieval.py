"""Retrieval activities: Agentic RAG service query and approved web search.

Both are read-only (no external side effects). The RAG URL/token and the
search API key are worker configuration; a workflow only supplies the
question or query text.
"""

from __future__ import annotations

from temporalio import activity

from app.activities.ai_schemas import (
    RAGQueryInput,
    RAGQueryOutput,
    WebSearchInput,
    WebSearchOutput,
)
from app.activities.budget import charge_tool
from app.activities.common import (
    dump_step_output,
    keep_alive,
    parse_step_input,
    raise_application_error,
)
from app.integrations import factory
from app.integrations.errors import IntegrationError
from app.integrations.settings import get_ai_settings


@activity.defn(name="rag.query.v1")
async def rag_query_activity(payload: dict) -> dict:
    data = parse_step_input(RAGQueryInput, payload)
    try:
        client = factory.build_rag_client()
        async with keep_alive():
            await charge_tool(client.name != "mock")
            answer = await client.query(data.question)
    except IntegrationError as err:
        raise_application_error(err)
    activity.logger.info(
        "rag.query (%s): %d citations, abstained=%s",
        client.name,
        len(answer.citations),
        answer.abstained,
    )
    return dump_step_output(RAGQueryOutput.model_validate(answer.model_dump()))


@activity.defn(name="tools.web_search.v1")
async def web_search_activity(payload: dict) -> dict:
    data = parse_step_input(WebSearchInput, payload)
    limit = min(data.max_results, get_ai_settings().search_max_results)
    try:
        provider = factory.build_search_provider()
        async with keep_alive():
            await charge_tool(provider.name != "mock")
            response = await provider.search(data.query, limit)
    except IntegrationError as err:
        raise_application_error(err)
    return dump_step_output(WebSearchOutput.model_validate(response.model_dump()))
