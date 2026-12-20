"""Module 2.3 control, recovery and budget integration tests."""

import asyncio
import json
import uuid
from pathlib import Path

import httpx
import pytest
from sqlalchemy import delete, select
from temporalio.client import WorkflowFailureError
from temporalio.worker import Replayer

from app.api.deps import get_temporal_client
from app.api.main import create_app
from app.db.budgets import BudgetExceeded, reconcile, reserve
from app.db.models import (
    ApprovalAuditEvent,
    ApprovalRecord,
    BudgetReservation,
    ExecutionBudget,
)
from app.db.session import create_session_factory
from app.integrations import factory
from app.integrations.errors import LLM_UNAVAILABLE, IntegrationError
from app.integrations.llm import MockLLMProvider
from app.integrations.notify import MOCK_EMAIL
from app.registry.graph import CompileContext, GraphDefinition, compile_graph
from app.settings import AppSettings
from app.temporal.worker import build_worker
from app.workflows.approval import content_hash, validate_content
from app.workflows.graph_workflow import GraphWorkflow
from tests.conftest import TEST_DATABASE_URL

EXAMPLE = (
    Path(__file__).resolve().parents[1] / "examples" / "approval_email_workflow.json"
)
TOKENS = {
    identity: identity.ljust(40, "_") for identity in ("owner", "reviewer", "outsider")
}
INPUT = {
    "notes": "The shipment will arrive on Tuesday.",
    "subject": "Shipment notice",
    "recipient": "ops@example.com",
}


def auth(identity):
    return {"Authorization": f"Bearer {TOKENS[identity]}"}


def example():
    return json.loads(EXAMPLE.read_text())


def test_approval_config_and_strict_content():
    data = example()
    graph = compile_graph(
        GraphDefinition.model_validate(data["definition"]),
        workflow_id="test",
        name=data["name"],
        version=1,
        ctx=CompileContext(),
    )
    assert graph.snapshot_version == 5
    fields = graph.nodes[1].approval["fields"]
    content = {"to": INPUT["recipient"], "subject": INPUT["subject"], "body": "Draft"}
    validate_content(content, fields)
    assert content_hash(content) == content_hash(dict(reversed(list(content.items()))))
    with pytest.raises(ValueError, match="Invalid approval field"):
        validate_content({**content, "body": 123}, fields)


async def get_pending(http, execution_id, count=1):
    async with asyncio.timeout(12):
        while True:
            response = await http.get("/approvals", headers=auth("reviewer"))
            assert response.status_code == 200, response.text
            found = [a for a in response.json() if a["execution_id"] == execution_id]
            if len(found) == count:
                return found
            await asyncio.sleep(0.05)


@pytest.fixture
def control_app(local_env, activity_db):
    queue = f"control-{uuid.uuid4()}"
    settings = AppSettings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        temporal_task_queue=queue,
        temporal_rpc_timeout_seconds=4,
        execution_control_development=True,
        execution_control_tokens=TOKENS,
    )
    app = create_app(settings)
    app.dependency_overrides[get_temporal_client] = lambda: local_env.client
    return app, queue


async def start(http, payload, budget=None):
    response = await http.post("/workflows", json=payload, headers=auth("owner"))
    assert response.status_code == 201, response.text
    response = await http.post(
        f"/workflows/{response.json()['id']}/execute",
        json={"input": INPUT, "budget": budget},
        headers=auth("owner"),
    )
    assert response.status_code == 202, response.text
    return response.json()


async def test_approval_restart_parallel_edit_auth_and_replay(
    control_app, local_env, activity_db
):
    app, queue = control_app
    client = local_env.client
    payload = example()
    payload["definition"]["max_concurrency"] = 1
    review = payload["definition"]["nodes"][1]
    payload["definition"]["nodes"].insert(2, {**review, "id": "other-review"})
    payload["definition"]["nodes"].append(
        {
            "id": "independent",
            "activity": "llm.summarize",
            "input": {"text": "$input.notes"},
        }
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as http,
    ):
        async with build_worker(client, queue):
            run = await start(http, payload)
            execution_id = run["execution_id"]
            approvals = {
                a["node_id"]: a for a in await get_pending(http, execution_id, 2)
            }
            handle = client.get_workflow_handle(run["temporal_workflow_id"])
            async with asyncio.timeout(8):
                while True:
                    graph = await handle.query(GraphWorkflow.graph)
                    states = {
                        node["node_id"]: node["status"] for node in graph["nodes"]
                    }
                    if states["independent"] == "COMPLETED":
                        break
                    await asyncio.sleep(0.05)
            assert states["send"] == "PENDING"
            assert not MOCK_EMAIL.deliveries

        async with build_worker(client, queue):
            prior = approvals["review"]
            base = f"/executions/{execution_id}"
            path = f"{base}/approvals/review/decision"
            decision = {
                "request_id": "decision-one",
                "content_version": prior["content_version"],
                "decision": "approved",
            }
            assert (await http.get(base)).status_code == 401
            assert (await http.get(base, headers=auth("outsider"))).status_code == 404
            assert (
                await http.post(f"{base}/cancel", headers=auth("reviewer"))
            ).status_code == 404
            assert (
                await http.post(path, json=decision, headers=auth("outsider"))
            ).status_code == 404
            edited = {**prior["content"], "body": "Reviewed text"}
            assert (
                await http.post(
                    path,
                    json={
                        **decision,
                        "edited_output": {**edited, "to": "wrong@example.com"},
                    },
                    headers=auth("reviewer"),
                )
            ).status_code == 422
            assert (
                await http.post(
                    path,
                    json={**decision, "edited_output": {**edited, "body": 5}},
                    headers=auth("reviewer"),
                )
            ).status_code == 422
            decision["edited_output"] = edited
            result = await http.post(path, json=decision, headers=auth("reviewer"))
            assert result.status_code == 200, result.text
            assert result.json()["approved_content_version"] == content_hash(edited)
            assert (
                await http.post(path, json=decision, headers=auth("reviewer"))
            ).json() == result.json()
            assert (
                await http.post(
                    path,
                    json={**decision, "decision": "rejected", "edited_output": None},
                    headers=auth("reviewer"),
                )
            ).status_code == 409
            other = await http.post(
                f"{base}/approvals/other-review/decision",
                json={
                    "request_id": "decision-two",
                    "content_version": approvals["other-review"]["content_version"],
                    "decision": "rejected",
                },
                headers=auth("reviewer"),
            )
            assert other.status_code == 200, other.text
            outcome = await handle.result()
            assert outcome["outputs"]["review"]["body"] == "Reviewed text"
            assert len(MOCK_EMAIL.deliveries) == 1
            async with create_session_factory(activity_db).begin() as session:
                await session.execute(
                    delete(ApprovalRecord).where(ApprovalRecord.node_id == "review")
                )
            repaired = await http.get(f"{base}/approvals/review", headers=auth("owner"))
            assert repaired.json() == result.json()
            closed_repeat = await http.post(
                path, json=decision, headers=auth("reviewer")
            )
            assert closed_repeat.json() == result.json()
            await Replayer(workflows=[GraphWorkflow]).replay_workflow(
                await handle.fetch_history()
            )


@pytest.mark.parametrize("event", ["expire", "cancel", "signal", "lifetime"])
async def test_resolution_and_compensation(control_app, local_env, activity_db, event):
    app, queue = control_app
    client = local_env.client
    payload = example()
    nodes = payload["definition"]["nodes"]
    nodes.insert(
        1,
        {
            "id": "save",
            "activity": "records.save_report",
            "depends_on": ["draft"],
            "input": {"title": "$input.subject", "body": "$steps.draft.summary"},
            "compensation": {"activity": "records.delete_report"},
        },
    )
    nodes[2]["depends_on"] = ["save"]
    nodes[2]["human_approval"]["deadline_seconds"] = 2 if event == "expire" else 60
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as http,
        build_worker(client, queue),
    ):
        run = await start(
            http, payload, {"lifetime_seconds": 3} if event == "lifetime" else None
        )
        execution_id = run["execution_id"]
        (approval,) = await get_pending(http, execution_id)
        handle = client.get_workflow_handle(run["temporal_workflow_id"])
        if event == "cancel":
            response = await http.post(
                f"/executions/{execution_id}/cancel", headers=auth("owner")
            )
            assert response.status_code == 202, response.text
        if event == "signal":
            await handle.signal(GraphWorkflow.request_execution_cancel)
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), 12)
        if event == "expire":
            response = await http.post(
                f"/executions/{execution_id}/approvals/review/decision",
                json={
                    "request_id": "late",
                    "decision": "approved",
                    "content_version": approval["content_version"],
                },
                headers=auth("reviewer"),
            )
            assert response.status_code == 409, response.text
        status = "expired" if event == "expire" else "cancelled"
        async with create_session_factory(activity_db).begin() as session:
            assert (await session.scalar(select(ApprovalRecord.status))) == status
            assert len((await session.scalars(select(ApprovalAuditEvent))).all()) == 2
        assert not MOCK_EMAIL.deliveries
        compensation = await handle.query(GraphWorkflow.compensation)
        assert compensation["steps"][0]["step_id"] == "save"
        assert compensation["steps"][0]["status"] == "COMPENSATED"


async def test_atomic_budget_reservations_and_exhaustion(
    control_app, local_env, activity_db
):
    app, queue = control_app
    sessions = create_session_factory(activity_db)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as http,
        build_worker(local_env.client, queue),
    ):
        run = await start(http, example(), {"llm_tokens": 0, "tool_calls": 1})
        handle = local_env.client.get_workflow_handle(run["temporal_workflow_id"])
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), 10)
        execution_id = uuid.UUID(run["execution_id"])

        async def claim(key):
            try:
                async with sessions.begin() as session:
                    await reserve(session, execution_id, key, {"tool_calls": 1})
            except BudgetExceeded:
                return False
            return True

        first, second = await asyncio.gather(claim("first"), claim("second"))
        assert first != second
        winner, loser = ("first", "second") if first else ("second", "first")
        assert await claim(winner)
        async with sessions.begin() as session:
            assert not await reconcile(session, execution_id, winner, {"tool_calls": 0})
        assert await claim(loser)
        async with sessions() as session:
            budget = await session.get(ExecutionBudget, execution_id)
            assert budget.charged["tool_calls"] == 1
            reservations = (await session.scalars(select(BudgetReservation))).all()
            assert len(reservations) == 2


async def test_retry_retains_ambiguous_llm_charge(
    control_app, local_env, activity_db, monkeypatch
):
    app, queue = control_app
    calls = 0

    class FlakyProvider(MockLLMProvider):
        async def generate(self, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise IntegrationError(
                    LLM_UNAVAILABLE, "outcome unknown", retryable=True
                )
            return await super().generate(**kwargs)

    monkeypatch.setattr(factory, "MockLLMProvider", FlakyProvider)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http,
        build_worker(local_env.client, queue),
    ):
        run = await start(http, example(), {"llm_tokens": 20_000})
        execution_id = run["execution_id"]
        await get_pending(http, execution_id)
        assert calls == 2
        async with create_session_factory(activity_db)() as session:
            reservations = (await session.scalars(select(BudgetReservation))).all()
            assert len(reservations) == 2
            ambiguous = next(row for row in reservations if row.actual is None)
            budget = await session.get(ExecutionBudget, uuid.UUID(execution_id))
            assert budget.charged["llm_tokens"] == ambiguous.reserved["llm_tokens"] > 0
        await http.post(f"/executions/{execution_id}/cancel", headers=auth("owner"))
        handle = local_env.client.get_workflow_handle(run["temporal_workflow_id"])
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), 10)


async def test_approval_wait_does_not_consume_active_budget(control_app, local_env):
    app, queue = control_app
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http,
        build_worker(local_env.client, queue),
    ):
        run = await start(http, example(), {"active_seconds": 2})
        execution_id = run["execution_id"]
        (approval,) = await get_pending(http, execution_id)
        await asyncio.sleep(2.1)
        response = await http.post(
            f"/executions/{execution_id}/approvals/review/decision",
            headers=auth("reviewer"),
            json={
                "request_id": "after-wait",
                "decision": "approved",
                "content_version": approval["content_version"],
            },
        )
        assert response.status_code == 200, response.text
        handle = local_env.client.get_workflow_handle(run["temporal_workflow_id"])
        result = await asyncio.wait_for(handle.result(), 10)
        assert result["output"]["provider"] == "mock"


async def test_control_fails_closed_without_development_identity():
    app = create_app(AppSettings(_env_file=None, execution_control_development=False))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http,
    ):
        response = await http.get("/approvals", headers=auth("owner"))
        assert response.status_code == 403


async def test_cancel_root_cleans_up_child_approval(control_app, local_env):
    app, queue = control_app
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http,
        build_worker(local_env.client, queue),
    ):
        child = example()
        response = await http.post("/workflows", json=child, headers=auth("owner"))
        assert response.status_code == 201, response.text
        parent = {
            "name": "parent-approval",
            "definition": {
                "inputs": child["definition"]["inputs"],
                "nodes": [
                    {
                        "id": "child",
                        "workflow": {"name": child["name"], "version": 1},
                        "input": {key: f"$input.{key}" for key in INPUT},
                    }
                ],
            },
        }
        run = await start(http, parent)
        execution_id = run["execution_id"]
        (approval,) = await get_pending(http, execution_id)
        assert approval["branch"] == "child"
        detail = await http.get(
            f"/executions/{execution_id}/approvals/review?branch=child",
            headers=auth("reviewer"),
        )
        assert detail.json() == approval
        assert (
            await http.post(f"/executions/{execution_id}/cancel", headers=auth("owner"))
        ).status_code == 202
        parent_handle = local_env.client.get_workflow_handle(
            run["temporal_workflow_id"]
        )
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(parent_handle.result(), 10)
        child_handle = local_env.client.get_workflow_handle(
            f"{run['temporal_workflow_id']}/child"
        )
        records = await child_handle.query(GraphWorkflow.approvals)
        assert records[0]["status"] == "cancelled"
        assert not MOCK_EMAIL.deliveries


async def test_operator_close_reconciles_pending_approval(
    control_app, local_env, activity_db
):
    app, queue = control_app
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http,
        build_worker(local_env.client, queue),
    ):
        run = await start(http, example())
        execution_id = run["execution_id"]
        await get_pending(http, execution_id)
        handle = local_env.client.get_workflow_handle(run["temporal_workflow_id"])
        await handle.terminate(reason="Test-only Temporal operator action")
        pending = await http.get("/approvals", headers=auth("reviewer"))
        assert pending.json() == []
        async with create_session_factory(activity_db)() as session:
            record = await session.scalar(select(ApprovalRecord))
            assert record.status == "cancelled"
            assert record.data["closure_status"] == "TERMINATED"
