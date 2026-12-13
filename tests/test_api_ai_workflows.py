"""API tests for Module 1.3: AI workflow definitions end to end
(PostgreSQL + real Temporal dev server + mock AI providers)."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest_asyncio

from app.registry.definitions import SNAPSHOT_VERSION

from .test_api_executions import TERMINAL, wait_for_status

EXAMPLE = json.loads(
    (
        Path(__file__).parent.parent / "examples" / "ai_research_workflow.json"
    ).read_text()
)


@pytest_asyncio.fixture
async def http_api(api, local_env, dynamic_worker):
    def factory(**kwargs):
        kwargs.setdefault("client", local_env.client)
        return api(**kwargs)

    return factory


async def create(http, definition=None, name="ai-company-research"):
    return await http.post(
        "/workflows",
        json={"name": name, "definition": definition or EXAMPLE["definition"]},
    )


async def test_activity_registry_endpoint(api):
    async with api() as http:
        response = await http.get("/activities")
    assert response.status_code == 200
    items = {(a["name"], a["version"]): a for a in response.json()["items"]}
    report = items[("llm.generate_report", 1)]
    assert report["latest"] and report["category"] == "llm"
    assert report["activity_type"] == "llm.generate_report.v1"
    assert report["permissions"] == ["llm:invoke"]
    assert report["side_effects"] == "read_external"
    assert "LLMAuthError" in report["retry"]["non_retryable_error_types"]
    assert "topic" in report["input_schema"]["properties"]
    assert ("research_company", 1) in items  # 1.2 activities still listed


async def test_example_ai_workflow_runs_end_to_end(http_api):
    async with http_api() as http:
        created = await create(http)
        assert created.status_code == 201, created.text
        workflow = created.json()
        # Stored with defaults made explicit (e.g. "required": true).
        assert workflow["definition"]["steps"] == EXAMPLE["definition"]["steps"]
        assert workflow["definition"]["inputs"]["company"]["required"] is True

        started = await http.post(
            f"/workflows/{workflow['id']}/execute",
            json={"input": EXAMPLE["example_input"]},
        )
        assert started.status_code == 202, started.text
        execution = started.json()
        snapshot = execution["definition_snapshot"]
        assert snapshot["snapshot_version"] == SNAPSHOT_VERSION
        assert (
            snapshot["steps"][2]["input_mapping"]["sources"]
            == "$steps.research.sources"
        )

        done = await wait_for_status(http, execution["execution_id"], TERMINAL, 30)
        assert done["status"] == "COMPLETED", done
        result = (
            await http.get(f"/executions/{execution['execution_id']}/result")
        ).json()

    assert [s["step_id"] for s in result["result"]["steps"]] == [
        "research",
        "knowledge",
        "report",
        "validate",
    ]
    assert result["result"]["output"]["valid"] is True


async def test_invalid_mapping_is_rejected_before_execution(api):
    definition = copy.deepcopy(EXAMPLE["definition"])
    definition["steps"][2]["input"]["findings"] = "$steps.validate.report"  # later step
    definition["steps"][2]["input"]["analysis"] = (
        "$steps.research.findings"  # list->str
    )
    del definition["steps"][2]["input"]["topic"]
    async with api() as http:
        response = await create(http, definition)
    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_workflow_definition"
    assert {(d["loc"], d["code"]) for d in error["details"]} == {
        ("steps[2].input.findings", "reference_not_executed"),
        ("steps[2].input.analysis", "incompatible_type"),
        ("steps[2].input.topic", "missing_input_field"),
    }


async def test_execution_input_is_validated_against_declared_inputs(api):
    async with api() as http:
        workflow = (await create(http)).json()
        response = await http.post(
            f"/workflows/{workflow['id']}/execute",
            json={"input": {"company": "Acme Corp"}},  # missing two inputs
        )
    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_execution_input"
    assert "declared inputs" in error["message"]
    assert {tuple(d["loc"]) for d in error["details"]} == {
        ("questions",),
        ("internal_question",),
    }


async def test_credentials_cannot_be_smuggled_into_definitions(api):
    definition = copy.deepcopy(EXAMPLE["definition"])
    definition["steps"][1]["input"]["api_key"] = "sk-live-123"
    async with api() as http:
        response = await create(http, definition)
    assert response.status_code == 422
    assert ("steps[1].input.api_key", "unknown_input_field") in {
        (d["loc"], d["code"]) for d in response.json()["error"]["details"]
    }
