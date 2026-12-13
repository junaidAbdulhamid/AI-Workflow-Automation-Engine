"""AI activities in Temporal's ActivityEnvironment (mock providers, no I/O)."""

from __future__ import annotations

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from app.activities import agent as agent_module
from app.activities import llm as llm_module
from app.activities import retrieval as retrieval_module
from app.activities.agent import research_agent_activity
from app.activities.ai_schemas import SummaryOutput
from app.activities.common import (
    MAX_STEP_OUTPUT_BYTES,
    PAYLOAD_TOO_LARGE_ERROR,
    dump_step_output,
)
from app.activities.llm import (
    classify_activity,
    generate_report_activity,
    summarize_activity,
)
from app.activities.quality import REPORT_INVALID_ERROR, validate_report_activity
from app.activities.retrieval import rag_query_activity, web_search_activity
from app.integrations import errors as e
from app.integrations.errors import IntegrationError
from app.integrations.llm import MockLLMProvider

TEXT = (
    "Acme Corp makes industrial equipment. It runs 14 plants. "
    "It launched predictive maintenance. Revenue grew."
)


def run(fn, payload, *, heartbeats: list | None = None):
    env = ActivityEnvironment()
    if heartbeats is not None:
        env.on_heartbeat = lambda *details: heartbeats.append(details)
    return env.run(fn, payload)


def use_llm(monkeypatch, provider: MockLLMProvider) -> None:
    for module in (llm_module, agent_module):
        monkeypatch.setattr(module.factory, "build_llm_provider", lambda: provider)


# --------------------------------------------------------------------- LLM


async def test_summarize():
    out = await run(summarize_activity, {"text": TEXT, "max_words": 20})
    assert out["model"] == "mock-test-model"
    assert out["summary"] and 1 <= len(out["key_points"]) <= 5
    assert out["word_count"] <= 21


async def test_classify_canonicalises_labels():
    out = await run(
        classify_activity,
        {
            "text": "We need a refund for the broken pump.",
            "labels": ["Refund", "Complaint", "Sales"],
            "multi_label": True,
        },
    )
    assert out["labels"] == ["Refund"] and out["primary_label"] == "Refund"
    assert 0 <= out["confidence"] <= 1


async def test_classify_rejects_labels_outside_the_allowed_set(monkeypatch):
    use_llm(
        monkeypatch,
        MockLLMProvider(
            {
                "classify": lambda p: {
                    "labels": ["Hacked"],
                    "confidence": 2,
                    "rationale": "r",
                }
            }
        ),
    )
    with pytest.raises(ApplicationError) as exc_info:
        await run(classify_activity, {"text": "t", "labels": ["a", "b"]})
    assert exc_info.value.type == e.LLM_OUTPUT_INVALID
    assert not exc_info.value.non_retryable  # resampling may fix it


async def test_generate_report_builds_citations_from_retrieved_sources():
    out = await run(
        generate_report_activity,
        {
            "topic": "Acme Corp",
            "findings": ["Acme has 14 plants [W1]", "HQ in Phoenix [P1]"],
            "analysis": "Strong manufacturing base.",
            "sources": [
                {
                    "id": "W1",
                    "origin": "web",
                    "title": "Acme about",
                    "url": "https://acme.example/about",
                    "snippet": "14 plants",
                },
                {"id": "P1", "origin": "profile", "title": "Acme profile"},
            ],
            "rag_answer": "Internal docs mention a 30-day refund policy.",
            "rag_citations": [
                {
                    "source_id": 3,
                    "chunk_id": 41,
                    "filename": "policy.pdf",
                    "page_number": 2,
                }
            ],
        },
    )
    by_id = {c["id"]: c for c in out["citations"]}
    assert by_id["W1"]["url"] == "https://acme.example/about"
    assert by_id["K1"] == {
        "id": "K1",
        "origin": "rag",
        "title": "policy.pdf p.2",
        "url": None,
        "filename": "policy.pdf",
        "page_number": 2,
        "source_id": 3,
        "chunk_id": 41,
    }
    assert len(out["sections"]) >= 2 and out["model"] == "mock-test-model"


@pytest.mark.parametrize(
    "error, non_retryable",
    [
        (IntegrationError(e.LLM_AUTH_ERROR, "rejected", retryable=False), True),
        (
            IntegrationError(e.LLM_RATE_LIMITED, "slow", retryable=True, retry_after=4),
            False,
        ),
    ],
)
async def test_llm_errors_become_application_errors(monkeypatch, error, non_retryable):
    use_llm(monkeypatch, MockLLMProvider(failures={"summarize": error}))
    with pytest.raises(ApplicationError) as exc_info:
        await run(summarize_activity, {"text": TEXT})
    err = exc_info.value
    assert err.type == error.error_type and err.non_retryable is non_retryable
    if error.retry_after:
        assert err.next_retry_delay.total_seconds() == 4


async def test_missing_credentials_fail_fast_without_retry(monkeypatch):
    from app.integrations.settings import get_ai_settings

    monkeypatch.setenv("LLM_PROVIDER", "openai")
    get_ai_settings.cache_clear()
    with pytest.raises(ApplicationError) as exc_info:
        await run(summarize_activity, {"text": TEXT})
    assert exc_info.value.type == e.INTEGRATION_CONFIG_ERROR
    assert exc_info.value.non_retryable
    assert "OPENAI_API_KEY" in exc_info.value.message


@pytest.mark.parametrize(
    "fn, payload",
    [
        (summarize_activity, {}),
        (summarize_activity, {"text": "x", "max_words": 5}),
        (summarize_activity, {"text": "x", "api_key": "sk-..."}),
        (classify_activity, {"text": "x", "labels": ["a", "A"]}),
        (
            generate_report_activity,
            {
                "topic": "t",
                "sources": [{"id": "bad id", "origin": "web", "title": "t"}],
            },
        ),
        (rag_query_activity, {"question": "a\x00b"}),
        (web_search_activity, {"query": "q", "max_results": 50}),
        (research_agent_activity, {"topic": "t", "min_sources": 0}),
    ],
)
async def test_invalid_inputs_are_non_retryable(fn, payload):
    with pytest.raises(ApplicationError) as exc_info:
        await run(fn, payload)
    assert exc_info.value.type == "InvalidStepInput"
    assert exc_info.value.non_retryable


async def test_oversized_input_is_rejected():
    with pytest.raises(ApplicationError) as exc_info:
        await run(summarize_activity, {"text": "x" * 200_000})
    assert exc_info.value.type == PAYLOAD_TOO_LARGE_ERROR
    assert exc_info.value.non_retryable


def test_oversized_output_is_rejected():
    big = SummaryOutput(
        summary="x" * (MAX_STEP_OUTPUT_BYTES + 1),
        key_points=[],
        word_count=1,
        model="m",
    )
    with pytest.raises(ApplicationError) as exc_info:
        dump_step_output(big)
    assert exc_info.value.type == PAYLOAD_TOO_LARGE_ERROR
    assert exc_info.value.non_retryable


# ------------------------------------------------------- retrieval / tools


async def test_rag_query_activity_returns_citations():
    out = await run(rag_query_activity, {"question": "What is in the handbook?"})
    assert out["citations"][0]["filename"] == "operations_handbook.pdf"
    assert out["abstained"] is False


async def test_rag_failure_is_classified(monkeypatch):
    class DownRAG:
        name = "down"

        async def query(self, question):
            raise IntegrationError(e.RAG_UNAVAILABLE, "RAG down", retryable=True)

    monkeypatch.setattr(retrieval_module.factory, "build_rag_client", DownRAG)
    with pytest.raises(ApplicationError) as exc_info:
        await run(rag_query_activity, {"question": "q"})
    assert exc_info.value.type == e.RAG_UNAVAILABLE
    assert not exc_info.value.non_retryable


async def test_web_search_is_capped_by_worker_setting(monkeypatch):
    from app.integrations.settings import get_ai_settings

    monkeypatch.setenv("SEARCH_MAX_RESULTS", "1")
    get_ai_settings.cache_clear()
    out = await run(web_search_activity, {"query": "Acme Corp", "max_results": 10})
    assert len(out["results"]) == 1


# -------------------------------------------------------------- agent


async def test_research_agent_activity_heartbeats_node_names():
    heartbeats: list = []
    out = await run(
        research_agent_activity,
        {"topic": "Acme Corp", "questions": ["products"], "use_rag": True},
        heartbeats=heartbeats,
    )
    nodes = [h[0] for h in heartbeats if h]
    # Periodic heartbeats re-send the current node: collapse repeats.
    nodes = [n for i, n in enumerate(nodes) if i == 0 or nodes[i - 1] != n]
    assert nodes[:4] == ["plan", "retrieve", "analyze", "evaluate"]
    assert out["stop_reason"] == "sufficient"
    assert {s["origin"] for s in out["sources"]} >= {"web", "rag", "profile"}
    assert out["tool_calls"] <= 8


def endless_refinement(p):
    return {
        "sufficient": False,
        "missing_information": [],
        "refined_query": f"r{p['round']}",
    }


async def test_research_agent_activity_respects_refinement_limit(monkeypatch):
    from app.integrations.settings import get_ai_settings

    monkeypatch.setenv("AGENT_MAX_REFINEMENTS", "3")
    monkeypatch.setenv("AGENT_RECURSION_LIMIT", "17")  # the minimum for 3
    monkeypatch.setenv("AGENT_MAX_TOOL_CALLS", "20")
    get_ai_settings.cache_clear()
    use_llm(monkeypatch, MockLLMProvider({"agent.evaluate": endless_refinement}))
    out = await run(research_agent_activity, {"topic": "Acme Corp"})
    assert out["stop_reason"] == "max_refinements" and out["refinements"] == 3


async def test_research_agent_recursion_limit_is_non_retryable(monkeypatch):
    from app.integrations.settings import config_problems, get_ai_settings

    monkeypatch.setenv("AGENT_MAX_REFINEMENTS", "3")
    monkeypatch.setenv("AGENT_RECURSION_LIMIT", "6")
    monkeypatch.setenv("AGENT_MAX_TOOL_CALLS", "20")
    get_ai_settings.cache_clear()
    # The worker refuses to start with this configuration...
    assert any("AGENT_RECURSION_LIMIT" in p for p in config_problems(get_ai_settings()))
    # ...and if it ran anyway, the graph backstop stops it without a retry.
    use_llm(monkeypatch, MockLLMProvider({"agent.evaluate": endless_refinement}))
    with pytest.raises(ApplicationError) as exc_info:
        await run(research_agent_activity, {"topic": "Acme Corp"})
    assert exc_info.value.type == e.AGENT_LIMIT_EXCEEDED
    assert exc_info.value.non_retryable


# --------------------------------------------------------- validation


def report(**overrides):
    base = {
        "topic": "Acme",
        "title": "Acme report",
        "executive_summary": "Summary [W1]",
        "sections": [
            {"heading": "A", "body": "Body [W1]"},
            {"heading": "B", "body": "More"},
        ],
        "citations": [{"id": "W1", "origin": "web", "title": "t"}],
        "word_count": 5,
        "model": "m",
    }
    base.update(overrides)
    return base


async def test_validate_report_accepts_a_good_report():
    out = await run(validate_report_activity, {"report": report()})
    assert out["valid"] and out["issues"] == [] and out["citation_count"] == 1
    assert out["report"]["title"] == "Acme report"


async def test_validate_report_flags_problems():
    bad = report(
        title=" ",
        sections=[{"heading": "A", "body": "Cites [W9]"}, {"heading": "a", "body": ""}],
        citations=[],
        word_count=5000,
    )
    out = await run(validate_report_activity, {"report": bad})
    assert not out["valid"]
    assert {i["code"] for i in out["issues"]} == {
        "empty_title",
        "empty_section",
        "duplicate_heading",
        "unknown_citation",
        "no_citations",
        "too_long",
    }


async def test_validate_report_can_fail_the_step():
    with pytest.raises(ApplicationError) as exc_info:
        await run(
            validate_report_activity,
            {"report": report(citations=[]), "fail_on_invalid": True},
        )
    assert exc_info.value.type == REPORT_INVALID_ERROR and exc_info.value.non_retryable
