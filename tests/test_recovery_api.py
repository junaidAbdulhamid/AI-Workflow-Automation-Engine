import asyncio
import json

import httpx

from app.temporal.worker import build_worker
from tests.test_execution_control import auth, control_app  # noqa: F401
from tests.test_state_integrity import EXAMPLE


async def test_branched_plan_from_worker_outputs(control_app, local_env):  # noqa: F811
    app, queue = control_app
    payload = json.loads(EXAMPLE.read_text())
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
        first = created.json()["id"]
        started = await http.post(f"/workflows/{first}/execute", json={"input": {}})
        assert started.status_code == 202, started.text
        run = started.json()
        await asyncio.wait_for(
            local_env.client.get_workflow_handle(run["temporal_workflow_id"]).result(),
            20,
        )
        base = "/executions/" + run["execution_id"]
        details = (await http.get(base + "/lineage/report")).json()
        assert set(details[0]["upstream_executions"]) == {"retrieval", "compliance"}
        payload["definition"]["configuration"]["search"]["year"] = "2026"
        target = (await http.post("/workflows", json=payload)).json()["id"]
        url = base + "/recovery-preview/" + target
        response = await http.get(url)
        assert response.status_code == 200, response.text
        nodes = response.json()["nodes"]
        assert {k: v["decision"] for k, v in nodes.items()} == {
            "retrieval": "RECOMPUTE",
            "report": "WAIT_FOR_UPSTREAM",
            "compliance": "REUSE",
        }
        assert (await http.get(url, headers=auth("outsider"))).status_code == 404


async def test_configuration_versions_are_immutable(control_app, activity_db):  # noqa: F811
    import pytest
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    app, _ = control_app
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers=auth("owner"),
        ) as http,
    ):
        first = (
            await http.post("/workflows", json=json.loads(EXAMPLE.read_text()))
        ).json()["id"]
        base = f"/workflows/{first}/versions"
        results = await asyncio.gather(
            *(
                http.post(base, json={"configuration": {"search": {"year": year}}})
                for year in ["2026", "2027"]
            )
        )
        assert all(r.status_code == 201 for r in results)
        assert [r["version"] for r in (await http.get(base)).json()] == [3, 2, 1]
        assert (await http.post(base, json={"configuration": {}})).status_code == 422
        assert (await http.get(base, headers=auth("outsider"))).status_code == 404
        with pytest.raises(DBAPIError, match="immutable"):
            async with activity_db.begin() as conn:
                await conn.execute(
                    text("UPDATE workflows SET version=7 WHERE id=:id"), {"id": first}
                )


async def test_pinned_retry_and_lost_completion_ack(control_app, local_env):  # noqa: F811
    from temporalio import activity
    from temporalio.exceptions import ApplicationError
    from temporalio.worker import ActivityInboundInterceptor, Interceptor, Worker

    from app.activities.lineage import LineageInterceptor
    from app.integrations.errors import TRANSIENT_SERVICE_ERROR
    from app.workflows.graph_workflow import GraphWorkflow
    from app.workflows.version_headers import PIN_HEADER

    app, queue = control_app
    started, saved = asyncio.Event(), asyncio.Event()
    calls = []
    pins = []

    class LostAck(ActivityInboundInterceptor):
        async def execute_activity(self, input):
            pins.append(input.headers[PIN_HEADER].data.decode())
            result = await super().execute_activity(input)
            if activity.info().attempt == 2:
                raise ApplicationError("lost completion", type=TRANSIENT_SERVICE_ERROR)
            return result

    class LoseSecondCompletion(Interceptor):
        def intercept_activity(self, next):
            return LostAck(next)

    @activity.defn(name="tools.web_search.v1")
    async def probe(payload: dict) -> dict:
        calls.append(payload["query"])
        if activity.info().attempt == 1:
            started.set()
            await saved.wait()
            raise ApplicationError("temporary", type=TRANSIENT_SERVICE_ERROR)
        return {"query": payload["query"], "provider": "mock", "results": []}

    async with (
        app.router.lifespan_context(app),
        Worker(
            local_env.client,
            task_queue=queue,
            workflows=[GraphWorkflow],
            activities=[probe],
            interceptors=[LoseSecondCompletion(), LineageInterceptor()],
        ),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers=auth("owner"),
        ) as http,
    ):
        payload = json.loads(EXAMPLE.read_text())
        payload["definition"]["nodes"] = payload["definition"]["nodes"][:1]
        first = (await http.post("/workflows", json=payload)).json()["id"]
        run = (
            await http.post(f"/workflows/{first}/execute", json={"input": {}})
        ).json()
        try:
            await asyncio.wait_for(started.wait(), 10)
            second = await http.post(
                f"/workflows/{first}/versions",
                json={"configuration": {"search": {"year": "2026"}}},
            )
            assert second.status_code == 201
        finally:
            saved.set()
        await asyncio.wait_for(
            local_env.client.get_workflow_handle(run["temporal_workflow_id"]).result(),
            30,
        )
        assert pins == [first] * 3
        assert calls == ["2025", "2025"]
        rows = (
            await http.get("/executions/" + run["execution_id"] + "/lineage/retrieval")
        ).json()
        assert len(rows) == 1 and rows[0]["attempt"] == 2
