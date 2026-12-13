"""Module 2.1 through the API (PostgreSQL + Temporal): compensation in
definitions, registry policy metadata, and a compensated failure end to end.
Notifications go to the in-memory mock provider only."""

from __future__ import annotations

import json
from pathlib import Path

import pytest_asyncio
from sqlalchemy import func, select

from app.db.models import SavedReport
from app.integrations.notify import MOCK_EMAIL

from .test_api_executions import TERMINAL, wait_for_status

SAGA = json.loads(
    (
        Path(__file__).parent.parent / "examples" / "saga_report_workflow.json"
    ).read_text()
)


@pytest_asyncio.fixture
async def http_api(api, local_env, dynamic_worker, activity_db):
    def factory(**kwargs):
        kwargs.setdefault("client", local_env.client)
        return api(**kwargs)

    return factory


async def saved_reports(engine) -> int:
    async with engine.connect() as conn:
        return (
            await conn.execute(select(func.count()).select_from(SavedReport))
        ).scalar_one()


async def test_registry_endpoint_exposes_policies_and_compensations(api):
    async with api() as http:
        items = {
            (a["name"], a["version"]): a
            for a in (await http.get("/activities")).json()["items"]
        }
    save = items[("records.save_report", 1)]
    assert save["retry"]["policy"] == "db-write@v1"
    assert save["timeouts"]["policy"] == "db-write@v1"
    assert save["timeouts"]["schedule_to_close_seconds"] == 90
    assert save["compensations"] == [{"name": "records.delete_report", "version": 1}]
    assert save["idempotency"] == "ledger"
    assert items[("records.delete_report", 1)]["role"] == "compensation"
    notify = items[("notify.send_email", 1)]
    assert notify["mock_only"] is True
    assert notify["timeouts"]["schedule_to_start_seconds"] == 120
    # Module 1.3 fields are unchanged.
    assert items[("llm.summarize", 1)]["retry"]["max_attempts"] == 3


async def test_saga_definition_is_stored_as_posted(api):
    async with api() as http:
        response = await http.post(
            "/workflows", json={"name": SAGA["name"], "definition": SAGA["definition"]}
        )
    assert response.status_code == 201, response.text
    steps = response.json()["definition"]["steps"]
    assert steps[1]["compensation"] == {"activity": "records.delete_report"}
    assert "compensation" not in steps[0]


async def test_unregistered_compensation_is_a_422(api):
    definition = json.loads(json.dumps(SAGA["definition"]))
    definition["steps"][1]["compensation"] = {"activity": "notify.send_correction"}
    async with api() as http:
        response = await http.post(
            "/workflows", json={"name": "bad-saga", "definition": definition}
        )
    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "invalid_workflow_definition"
    assert any(d["code"] == "compensation_not_registered" for d in error["details"]), (
        error
    )


async def test_saga_succeeds_end_to_end(http_api, activity_db):
    async with http_api() as http:
        workflow = (
            await http.post(
                "/workflows",
                json={"name": SAGA["name"], "definition": SAGA["definition"]},
            )
        ).json()
        started = await http.post(
            f"/workflows/{workflow['id']}/execute",
            json={"input": SAGA["example_input"]},
        )
        assert started.status_code == 202, started.text
        execution = started.json()
        assert execution["definition_snapshot"]["snapshot_version"] == 3
        await wait_for_status(http, execution["execution_id"], TERMINAL)
        result = (
            await http.get(f"/executions/{execution['execution_id']}/result")
        ).json()
    assert result["status"] == "COMPLETED", result
    assert result["result"]["output"]["provider"] == "mock"
    assert await saved_reports(activity_db) == 1
    assert len(MOCK_EMAIL.deliveries) == 1


async def test_failed_saga_reports_compensation_through_the_api(http_api, activity_db):
    async with http_api() as http:
        workflow = (
            await http.post(
                "/workflows",
                json={"name": SAGA["name"], "definition": SAGA["definition"]},
            )
        ).json()
        started = await http.post(
            f"/workflows/{workflow['id']}/execute",
            json={"input": SAGA["failing_input"]},
        )
        execution_id = started.json()["execution_id"]
        await wait_for_status(http, execution_id, TERMINAL)
        result = (await http.get(f"/executions/{execution_id}/result")).json()

    assert result["status"] == "FAILED"
    error = result["error"]
    assert error["type"] == "StepFailedError"
    details = error["details"]
    assert details["failed_step"] == "notify"
    assert details["original_error"]["type"] == "InvalidStepInput"
    # The bad address was rejected before any send, so only the saved
    # report needed undoing.
    assert details["compensation"]["status"] == "COMPENSATED"
    assert [s["step_id"] for s in details["compensation"]["steps"]] == ["save"]
    assert await saved_reports(activity_db) == 0
    assert MOCK_EMAIL.deliveries == []
