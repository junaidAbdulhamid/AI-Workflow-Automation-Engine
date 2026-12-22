"""Configuration transitions of active executions through real Temporal.

The execution is held open by a human-approval node on an independent branch
(compliance -> signoff), so it is still running when version 2 is applied.
Mock search only; no paid providers.
"""

import asyncio
import json

import httpx
import pytest
from sqlalchemy import select

from app.db.models import OutputLineage, SelectedOutput
from app.temporal.worker import build_worker
from app.workflows.graph_types import GraphWorkflowResult
from app.workflows.graph_workflow import GraphWorkflow
from tests.test_execution_control import auth, control_app, get_pending  # noqa: F401
from tests.test_state_integrity import EXAMPLE


def held_open_definition() -> dict:
    payload = json.loads(EXAMPLE.read_text())
    payload["name"] = "transition-branches"
    payload["definition"]["nodes"] += [
        {
            "id": "signoff",
            "depends_on": ["compliance"],
            "human_approval": {
                "reviewers": ["reviewer"],
                "deadline_seconds": 3600,
                "allow_edit": False,
                "on_rejection": "skip",
                "on_expiration": "fail",
                "fields": {"query": {"type": "string", "max_length": 200}},
            },
            "input": {"query": "$steps.compliance.query"},
        },
        {
            "id": "publish",
            "activity": "tools.web_search",
            "depends_on": ["report", "signoff"],
            "input": {"query": "$steps.report.query"},
        },
    ]
    return payload


async def wait_states(handle, wanted: dict[str, str], timeout=15):
    async with asyncio.timeout(timeout):
        while True:
            graph = await handle.query(GraphWorkflow.graph)
            states = {n["node_id"]: n["status"] for n in graph["nodes"]}
            if all(states.get(k) == v for k, v in wanted.items()):
                return graph
            await asyncio.sleep(0.05)


async def wait_generation(handle, generation, timeout=15):
    """Publication completes the operation; adoption by the execution follows."""
    async with asyncio.timeout(timeout):
        while True:
            graph = await handle.query(GraphWorkflow.graph)
            if (
                graph["generation"] == generation
                and not graph["transition_in_progress"]
            ):
                return graph
            await asyncio.sleep(0.05)


async def wait_operation(http, operation_id, timeout=30):
    async with asyncio.timeout(timeout):
        while True:
            body = (await http.get(f"/recovery/{operation_id}")).json()
            if body["state"] in ("COMPLETED", "FAILED", "CANCELLED"):
                return body
            await asyncio.sleep(0.1)


async def test_active_execution_transitions_selectively_and_resumes(
    control_app,  # noqa: F811
    local_env,
):
    app, queue = control_app
    async with (
        app.router.lifespan_context(app),
        build_worker(local_env.client, queue),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers=auth("owner"),
        ) as http,
    ):
        created = await http.post("/workflows", json=held_open_definition())
        assert created.status_code == 201, created.text
        v1 = created.json()["id"]
        started = await http.post(f"/workflows/{v1}/execute", json={"input": {}})
        assert started.status_code == 202, started.text
        run = started.json()
        execution_id = run["execution_id"]
        handle = local_env.client.get_workflow_handle(
            run["temporal_workflow_id"], result_type=GraphWorkflowResult
        )
        await wait_states(
            handle,
            {
                "retrieval": "COMPLETED",
                "compliance": "COMPLETED",
                "report": "COMPLETED",
                "signoff": "WAITING_APPROVAL",
            },
        )

        # Saving version 2 does not touch the running execution.
        saved = await http.post(
            f"/workflows/{v1}/versions",
            json={"configuration": {"search": {"year": "2026"}}},
        )
        assert saved.status_code == 201, saved.text
        v2 = saved.json()["id"]
        graph = await handle.query(GraphWorkflow.graph)
        assert graph["generation"] == 0 and not graph["transitions"]

        preview = (
            await http.get(f"/executions/{execution_id}/recovery-preview/{v2}")
        ).json()
        decisions = {k: v["decision"] for k, v in preview["nodes"].items()}
        assert decisions["retrieval"] == "RECOMPUTE"
        assert decisions["compliance"] == "REUSE"
        assert decisions["report"] == "WAIT_FOR_UPSTREAM"

        url = f"/executions/{execution_id}/recovery"
        body = {
            "target_version": v2,
            "expected_generation": 0,
            "plan_id": preview["plan_id"],
            "idempotency_key": "transition-one",
        }
        stale = await http.post(url, json={**body, "plan_id": "0" * 64})
        assert stale.status_code == 409, stale.text
        assert "plan changed" in stale.json()["error"]["message"]
        outsider = await http.post(url, json=body, headers=auth("outsider"))
        assert outsider.status_code == 404

        first = await http.post(url, json=body)
        assert first.status_code == 202, first.text
        operation_id = first.json()["operation_id"]
        again = await http.post(url, json=body)  # duplicate request
        assert again.status_code == 200, again.text
        assert again.json()["operation_id"] == operation_id
        reused_key = await http.post(url, json={**body, "expected_generation": 1})
        assert reused_key.status_code in (409, 422)
        concurrent = await http.post(
            url, json={**body, "idempotency_key": "transition-two"}
        )
        assert concurrent.status_code == 409, concurrent.text

        done = await wait_operation(http, operation_id)
        assert done["state"] == "COMPLETED", done
        assert done["target_generation"] == 1
        assert done["decisions"]["compliance"] == "REUSE"
        assert done["decisions"]["retrieval"] == "RECOMPUTE"
        assert done["decisions"]["report"] == "RECOMPUTE"  # query changed
        assert done["decisions"]["signoff"] == "DEFERRED"
        assert done["decisions"]["publish"] == "DEFERRED"
        kinds = [(e["kind"], e["node_id"]) for e in done["timeline"]]
        for expected in [
            ("requested", None),
            ("plan_generated", None),
            ("invalidated", "retrieval"),
            ("reused", "compliance"),
            ("scheduled", "retrieval"),
            ("completed", "retrieval"),
            ("scheduled", "report"),
            ("verifying", None),
        ]:
            assert expected in kinds, (expected, kinds)
        change = next(
            e
            for e in done["timeline"]
            if e["kind"] == "completed" and e["node_id"] == "retrieval"
        )
        assert change["detail"]["output_changed"] is True
        history = (await http.get(url)).json()
        assert [h["operation_id"] for h in history].count(operation_id) == 1
        decision = (
            await http.get(f"/recovery/{operation_id}/decisions/compliance")
        ).json()
        assert decision["planned"]["decision"] == "REUSE"
        assert decision["applied"] == "REUSE"

        # The execution adopts generation 1 and still waits for its approval.
        graph = await wait_generation(handle, 1)
        assert {n["node_id"]: n["status"] for n in graph["nodes"]}["signoff"] == (
            "WAITING_APPROVAL"
        )
        approval = (await get_pending(http, execution_id))[0]
        decided = await http.post(
            f"/executions/{execution_id}/approvals/signoff/decision",
            json={
                "request_id": "signoff-one",
                "content_version": approval["content_version"],
                "decision": "approved",
            },
            headers=auth("reviewer"),
        )
        assert decided.status_code == 200, decided.text

        result = await asyncio.wait_for(handle.result(), 20)
        assert result.generation == 1
        assert result.outputs["retrieval"]["query"] == "2026"
        assert result.outputs["report"]["query"] == "2026"
        # A node that had not run yet ran on version 2 with the new upstream.
        assert result.outputs["publish"]["query"] == "2026"
        states = {n.node_id: n for n in result.nodes}
        assert states["retrieval"].generation == 1
        assert states["compliance"].generation == 0  # reused, original provenance

    async with app.state.session_factory() as session:
        rows = (
            await session.scalars(
                select(OutputLineage).where(OutputLineage.execution_id == execution_id)
            )
        ).all()
        by_node: dict[str, list] = {}
        for row in rows:
            by_node.setdefault(row.node_id, []).append(
                (row.generation, str(row.version_id))
            )
        # The original retrieval result is kept for audit, not overwritten.
        assert sorted(by_node["retrieval"]) == [(0, v1), (1, v2)]
        assert by_node["compliance"] == [(0, v1)]
        assert by_node["publish"] == [(1, v2)]
        selected = {
            row.node_id: row.lineage_id
            for row in await session.scalars(
                select(SelectedOutput).where(
                    SelectedOutput.execution_id == execution_id
                )
            )
        }
        lineage = {row.id: row for row in rows}
        assert lineage[selected["retrieval"]].generation == 1
        assert lineage[selected["compliance"]].generation == 0
        assert lineage[selected["publish"]].generation == 1


async def test_transition_rejected_for_completed_execution(
    control_app,  # noqa: F811
    local_env,
):
    app, queue = control_app
    payload = json.loads(EXAMPLE.read_text())
    payload["name"] = "transition-closed"
    async with (
        app.router.lifespan_context(app),
        build_worker(local_env.client, queue),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers=auth("owner"),
        ) as http,
    ):
        v1 = (await http.post("/workflows", json=payload)).json()["id"]
        run = (await http.post(f"/workflows/{v1}/execute", json={"input": {}})).json()
        await asyncio.wait_for(
            local_env.client.get_workflow_handle(run["temporal_workflow_id"]).result(),
            20,
        )
        v2 = (
            await http.post(
                f"/workflows/{v1}/versions",
                json={"configuration": {"search": {"year": "2026"}}},
            )
        ).json()["id"]
        base = f"/executions/{run['execution_id']}"
        plan = (await http.get(f"{base}/recovery-preview/{v2}")).json()
        response = await http.post(
            f"{base}/recovery",
            json={
                "target_version": v2,
                "expected_generation": 0,
                "plan_id": plan["plan_id"],
                "idempotency_key": "closed",
            },
        )
        assert response.status_code == 409, response.text
        history = (await http.get(f"{base}/recovery")).json()
        assert history[0]["state"] == "FAILED"
        assert history[0]["error"]["type"] == "ExecutionNotActive"
        # The failed request does not block a later attempt for that generation.
        selected = await http.get(f"{base}/lineage/retrieval")
        assert [r["generation"] for r in selected.json()] == [0]


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        # Still true under version 2: the conditional node is recomputed.
        ({"ref": "$steps.retrieval.query", "op": "ne", "value": "never"}, "COMPLETED"),
        # Flips to false under version 2: the branch would be skipped, which
        # recovery refuses (RecoveryBranchChanged) instead of rerouting.
        ({"ref": "$steps.retrieval.query", "op": "eq", "value": "2025"}, "FAILED"),
    ],
)
async def test_conditional_nodes_are_reevaluated_during_recovery(
    control_app,  # noqa: F811
    local_env,
    condition,
    expected,
):
    app, queue = control_app
    payload = held_open_definition()
    payload["name"] = f"transition-conditional-{expected.lower()}"
    report = next(n for n in payload["definition"]["nodes"] if n["id"] == "report")
    report["when"] = condition
    async with (
        app.router.lifespan_context(app),
        build_worker(local_env.client, queue),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers=auth("owner"),
        ) as http,
    ):
        created = await http.post("/workflows", json=payload)
        assert created.status_code == 201, created.text
        v1 = created.json()["id"]
        run = (await http.post(f"/workflows/{v1}/execute", json={"input": {}})).json()
        execution_id = run["execution_id"]
        handle = local_env.client.get_workflow_handle(
            run["temporal_workflow_id"], result_type=GraphWorkflowResult
        )
        await wait_states(
            handle, {"report": "COMPLETED", "signoff": "WAITING_APPROVAL"}
        )
        v2 = (
            await http.post(
                f"/workflows/{v1}/versions",
                json={"configuration": {"search": {"year": "2026"}}},
            )
        ).json()["id"]
        plan = (
            await http.get(f"/executions/{execution_id}/recovery-preview/{v2}")
        ).json()
        response = await http.post(
            f"/executions/{execution_id}/recovery",
            json={
                "target_version": v2,
                "expected_generation": 0,
                "plan_id": plan["plan_id"],
                "idempotency_key": "conditional",
            },
        )
        assert response.status_code == 202, response.text
        done = await wait_operation(http, response.json()["operation_id"])
        assert done["state"] == expected, done
        if expected == "FAILED":
            assert done["error"]["type"] == "RecoveryBranchChanged", done["error"]
            assert any(e["kind"] == "failed" for e in done["timeline"])
        await wait_generation(handle, 1 if expected == "COMPLETED" else 0)
        approval = (await get_pending(http, execution_id))[0]
        await http.post(
            f"/executions/{execution_id}/approvals/signoff/decision",
            json={
                "request_id": "signoff",
                "content_version": approval["content_version"],
                "decision": "approved",
            },
            headers=auth("reviewer"),
        )
        result = await asyncio.wait_for(handle.result(), 20)
        year = "2026" if expected == "COMPLETED" else "2025"
        # Failed recovery: the execution resumes on version 1, unchanged.
        assert result.outputs["publish"]["query"] == year
