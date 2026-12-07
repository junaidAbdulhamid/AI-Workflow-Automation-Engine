"""API tests: execution lifecycle (PostgreSQL + real Temporal dev server)."""

from __future__ import annotations

import asyncio
import time
import uuid

import pytest
import pytest_asyncio
from sqlalchemy import text
from temporalio import activity
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Worker

from app.activities.pipeline import research_company_step
from app.db.session import create_session_factory
from app.registry.activities import worker_activities
from app.services.execution_service import ExecutionService
from app.workflows.dynamic_workflow import DynamicWorkflow

from .conftest import API_TASK_QUEUE, create_pipeline

TERMINAL = {"COMPLETED", "FAILED", "TERMINATED", "CANCELED", "TIMED_OUT"}


# ---------------------------------------------------------------- helpers


@pytest_asyncio.fixture
async def http_api(api, local_env, dynamic_worker):
    """Factory: API client wired to the test Temporal server and worker."""

    def factory(**kwargs):
        kwargs.setdefault("client", local_env.client)
        return api(**kwargs)

    return factory


async def execute(http, workflow_id, company="Acme Corp", key=None, payload=None):
    headers = {"Idempotency-Key": key} if key else {}
    body = {"input": payload if payload is not None else {"company_name": company}}
    return await http.post(
        f"/workflows/{workflow_id}/execute", json=body, headers=headers
    )


async def wait_for_status(http, execution_id, wanted, within=20.0):
    deadline = time.monotonic() + within
    while True:
        body = (await http.get(f"/executions/{execution_id}")).json()
        if body.get("status") in wanted:
            return body
        if time.monotonic() > deadline:
            raise AssertionError(f"status never reached {wanted}: {body}")
        await asyncio.sleep(0.1)


async def db_rows(db, execution_id=None):
    query = "SELECT id, start_state FROM executions"
    params = {}
    if execution_id:
        query += " WHERE id = :id"
        params["id"] = execution_id
    async with db.connect() as conn:
        return (await conn.execute(text(query), params)).all()


class StartFailsClient:
    """Real client whose start_workflow raises ``error``.

    With ``start_first=True`` it really starts the workflow and *then* raises:
    the "request succeeded but the response was lost" case.
    """

    def __init__(self, real: Client, error: BaseException, *, start_first=False):
        self.real, self.error, self.start_first = real, error, start_first
        self.start_calls = 0

    async def start_workflow(self, *args, **kwargs):
        self.start_calls += 1
        if self.start_first:
            await self.real.start_workflow(*args, **kwargs)
        raise self.error

    def get_workflow_handle(self, *args, **kwargs):
        return self.real.get_workflow_handle(*args, **kwargs)


CONNECT_REFUSED = RuntimeError("Failed client connect: connection refused")
DEADLINE = RPCError("context deadline exceeded", RPCStatusCode.DEADLINE_EXCEEDED, b"")


# -------------------------------------------------------------- lifecycle


async def test_successful_execution_lifecycle(http_api, db):
    async with http_api() as http:
        workflow = await create_pipeline(http, name="lifecycle")

        started = time.monotonic()
        response = await execute(http, workflow["id"])
        assert time.monotonic() - started < 2  # returns without waiting
        assert response.status_code == 202, response.text
        body = response.json()
        execution_id = body["execution_id"]
        assert response.headers["Location"] == f"/executions/{execution_id}"
        assert body["status"] in {"RUNNING", "COMPLETED"}
        assert body["workflow_version"] == 1
        assert body["temporal_workflow_id"] == f"dynamic-execution-{execution_id}"
        assert [s["activity_type"] for s in body["definition_snapshot"]["steps"]] == [
            "dynamic.research_company",
            "dynamic.analyze_research",
            "dynamic.generate_report",
        ]

        done = await wait_for_status(http, execution_id, TERMINAL)
        assert done["status"] == "COMPLETED"
        assert done["temporal_closed_at"] is not None

        result = await http.get(f"/executions/{execution_id}/result")
        assert result.status_code == 200
        data = result.json()
        assert data["finished"] is True and data["error"] is None
        assert [s["step_id"] for s in data["result"]["steps"]] == [
            "research",
            "analyze",
            "report",
        ]
        assert data["result"]["output"]["title"] == "Company Analysis Report: Acme Corp"

        # A new version of the workflow does not change the recorded snapshot.
        await create_pipeline(http, name="lifecycle")
        again = (await http.get(f"/executions/{execution_id}")).json()
        assert again["workflow_version"] == 1
        assert again["definition_snapshot"] == body["definition_snapshot"]


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"company_name": ""},
        {"company_name": "x" * 201},
        {"company_name": "A", "x": 1},
    ],
    ids=["missing", "empty", "too-long", "extra-field"],
)
async def test_incompatible_input_is_rejected_before_recording(http_api, db, payload):
    async with http_api() as http:
        workflow = await create_pipeline(http)
        response = await execute(http, workflow["id"], payload=payload)
        assert response.status_code == 422
        error = response.json()["error"]
        assert error["code"] == "invalid_execution_input"
        assert "ResearchCompanyInput" in error["message"]
        assert await db_rows(db) == []


async def test_unknown_workflow_returns_404(http_api, db):
    async with http_api() as http:
        response = await execute(http, uuid.uuid4())
        assert response.status_code == 404
        assert (await http.get(f"/executions/{uuid.uuid4()}")).status_code == 404
        assert (await http.get(f"/executions/{uuid.uuid4()}/result")).status_code == 404


async def test_workflow_failure_is_reported(http_api, db):
    async with http_api() as http:
        workflow = await create_pipeline(http)
        response = await execute(http, workflow["id"], company="simulate-failure")
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]

        # 3 attempts with 1s + 2s backoff, then the workflow fails.
        done = await wait_for_status(http, execution_id, TERMINAL, within=30)
        assert done["status"] == "FAILED"

        result = await http.get(f"/executions/{execution_id}/result")
        assert result.status_code == 200
        data = result.json()
        assert data["finished"] is True and data["result"] is None
        assert data["error"]["type"] == "StepFailedError"
        assert "Simulated upstream research outage" in data["error"]["message"]
        assert data["error"]["details"]["failed_step"] == "research"


# ------------------------------------------------------------ idempotency


async def test_duplicate_requests_return_the_same_execution(http_api, db, local_env):
    async with http_api() as http:
        workflow = await create_pipeline(http)
        first = await execute(http, workflow["id"], key="order-42")
        second = await execute(http, workflow["id"], key="order-42")

        assert first.status_code == second.status_code == 202
        assert first.json()["execution_id"] == second.json()["execution_id"]
        assert "Idempotent-Replayed" not in first.headers
        assert second.headers["Idempotent-Replayed"] == "true"
        assert len(await db_rows(db)) == 1

        temporal_id = first.json()["temporal_workflow_id"]
        runs = [
            w
            async for w in local_env.client.list_workflows(
                f'WorkflowId = "{temporal_id}"'
            )
        ]
        assert len(runs) <= 1  # visibility may lag, but never more than one run


async def test_concurrent_duplicate_requests_create_one_execution(http_api, db):
    async with http_api() as http:
        workflow = await create_pipeline(http)
        responses = await asyncio.gather(
            *(execute(http, workflow["id"], key="burst") for _ in range(5))
        )
        assert {r.status_code for r in responses} == {202}
        assert len({r.json()["execution_id"] for r in responses}) == 1
        assert len(await db_rows(db)) == 1


async def test_reusing_a_key_with_different_input_conflicts(http_api, db):
    async with http_api() as http:
        workflow = await create_pipeline(http)
        await execute(http, workflow["id"], company="Acme Corp", key="k1")
        response = await execute(http, workflow["id"], company="Globex", key="k1")
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "idempotency_key_reused"


async def test_requests_without_a_key_are_distinct(http_api, db):
    async with http_api() as http:
        workflow = await create_pipeline(http)
        first = await execute(http, workflow["id"])
        second = await execute(http, workflow["id"])
        assert first.json()["execution_id"] != second.json()["execution_id"]


# --------------------------------------------- startup failures/reconciliation


async def test_definite_start_failure_then_retry_with_same_key(http_api, db, local_env):
    failing = StartFailsClient(local_env.client, CONNECT_REFUSED)
    async with http_api(client=failing) as http:
        workflow = await create_pipeline(http)
        response = await execute(http, workflow["id"], key="retry-me")
        assert response.status_code == 503
        error = response.json()["error"]
        assert error["code"] == "temporal_start_failed"
        execution_id = error["details"]["execution_id"]
        assert response.headers["Retry-After"]

        status = (await http.get(f"/executions/{execution_id}")).json()
        assert status["status"] == "START_FAILED"
        result = (await http.get(f"/executions/{execution_id}/result")).json()
        assert result["finished"] is True
        assert result["error"]["type"] == "StartFailed"

    async with http_api() as http:  # Temporal reachable again
        retry = await execute(http, workflow["id"], key="retry-me")
        assert retry.status_code == 202
        assert retry.json()["execution_id"] == execution_id
        done = await wait_for_status(http, execution_id, TERMINAL)
        assert done["status"] == "COMPLETED"
    assert [row.start_state for row in await db_rows(db)] == ["started"]


async def test_lost_start_response_is_reconciled_without_duplicate(
    http_api, db, local_env
):
    lossy = StartFailsClient(local_env.client, DEADLINE, start_first=True)
    async with http_api(client=lossy) as http:
        workflow = await create_pipeline(http)
        response = await execute(http, workflow["id"], key="lossy")
        assert response.status_code == 202
        body = response.json()
        # The follow-up describe found the workflow, so no PENDING_START.
        assert body["status"] in {"RUNNING", "COMPLETED"}
        assert lossy.start_calls == 1
        rows = await db_rows(db, body["execution_id"])
        assert rows[0].start_state == "started"


async def test_ambiguous_start_that_never_arrived_is_completed_on_read(
    http_api, db, local_env
):
    dropped = StartFailsClient(local_env.client, DEADLINE)
    async with http_api(client=dropped) as http:
        workflow = await create_pipeline(http)
        response = await execute(http, workflow["id"], key="dropped")
        assert response.status_code == 202
        assert response.json()["status"] == "PENDING_START"
        execution_id = response.json()["execution_id"]
    assert (await db_rows(db, execution_id))[0].start_state == "pending"

    async with http_api() as http:
        done = await wait_for_status(http, execution_id, TERMINAL)
        assert done["status"] == "COMPLETED"
    assert (await db_rows(db, execution_id))[0].start_state == "started"


async def test_reconciliation_sweep_starts_pending_executions(http_api, db, local_env):
    dropped = StartFailsClient(local_env.client, DEADLINE)
    async with http_api(client=dropped) as http:
        workflow = await create_pipeline(http)
        for key in ("a", "b"):
            assert (await execute(http, workflow["id"], key=key)).status_code == 202

    async with create_session_factory(db)() as session:
        service = ExecutionService(
            session,
            local_env.client,
            task_queue=API_TASK_QUEUE,
            rpc_timeout_seconds=3,
        )
        counts = await service.reconcile_pending()
    assert counts == {"checked": 2, "started": 2, "failed": 0, "pending": 0}


async def test_temporal_outage_returns_503_for_status(http_api, db):
    async with http_api() as http:
        workflow = await create_pipeline(http)
        execution_id = (await execute(http, workflow["id"])).json()["execution_id"]
        await wait_for_status(http, execution_id, TERMINAL)

    unreachable = await Client.connect("127.0.0.1:1", lazy=True)
    async with http_api(client=unreachable) as http:
        response = await http.get(f"/executions/{execution_id}")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "temporal_unavailable"
        assert (await http.get(f"/executions/{execution_id}/result")).status_code == 503

        listing = await http.get("/executions")
        assert listing.status_code == 200
        assert [i["status"] for i in listing.json()["items"]] == ["UNKNOWN"]

        start = await execute(http, workflow["id"])
        assert start.status_code == 503
        assert start.json()["error"]["code"] == "temporal_start_failed"


# ------------------------------------------------------- status and results


async def test_result_does_not_block_for_unfinished_execution(api, db, local_env):
    release = asyncio.Event()

    @activity.defn(name="dynamic.research_company")
    async def slow_research(payload: dict) -> dict:
        while not release.is_set():
            activity.heartbeat()
            await asyncio.sleep(0.05)
        return await research_company_step(payload)

    activities = [
        a for a in worker_activities() if a.__name__ != "research_company_step"
    ]
    async with Worker(
        local_env.client,
        task_queue="slow-queue",
        workflows=[DynamicWorkflow],
        activities=[*activities, slow_research],
    ):
        async with api(client=local_env.client, task_queue="slow-queue") as http:
            workflow = await create_pipeline(http)
            execution_id = (await execute(http, workflow["id"])).json()["execution_id"]

            started = time.monotonic()
            pending = await http.get(f"/executions/{execution_id}/result")
            assert time.monotonic() - started < 1.5
            assert pending.status_code == 202
            assert pending.headers["Retry-After"] == "2"
            assert pending.json() == {
                "execution_id": execution_id,
                "status": "RUNNING",
                "finished": False,
                "result": None,
                "error": None,
            }

            release.set()
            await wait_for_status(http, execution_id, TERMINAL)
            final = await http.get(f"/executions/{execution_id}/result")
            assert final.status_code == 200
            assert final.json()["result"]["output"]["company_name"] == "Acme Corp"


async def test_list_executions_filters_by_workflow(http_api, db):
    async with http_api() as http:
        first = await create_pipeline(http)
        second = await create_pipeline(http)
        for _ in range(2):
            await execute(http, first["id"])
        await execute(http, second["id"])

        everything = (await http.get("/executions")).json()
        assert everything["total"] == 3
        filtered = (
            await http.get("/executions", params={"workflow_id": first["id"]})
        ).json()
        assert filtered["total"] == 2
        assert {i["workflow_id"] for i in filtered["items"]} == {first["id"]}
        assert all(i["status"] in {"RUNNING", "COMPLETED"} for i in filtered["items"])
