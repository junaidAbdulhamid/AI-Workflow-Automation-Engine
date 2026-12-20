"""Frontend contracts, including owner scoping and shared SSE snapshots."""

import asyncio

import httpx

from app.api.main import create_app
from app.services.execution_stream import SnapshotStreams
from app.settings import AppSettings
from tests.conftest import TEST_DATABASE_URL


async def test_snapshot_feed_shares_reader_and_releases_last_subscriber():
    streams = SnapshotStreams()
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        return {"execution": {"status": "RUNNING"}}

    key = ("owner", "execution")
    first = streams.subscribe(key, load)
    second = streams.subscribe(key, load)
    try:
        await anext(first)
        await anext(second)
        first_event, second_event = await asyncio.gather(anext(first), anext(second))
        assert first_event == second_event
        assert "event: snapshot" in first_event
        assert calls == 1
        await first.aclose()
        assert key in streams.feeds
    finally:
        await first.aclose()
        await second.aclose()
    assert key not in streams.feeds


async def test_console_workflow_layout_and_owner_scope(db):
    tokens = {name: name.ljust(40, "_") for name in ("owner", "other")}
    app = create_app(
        AppSettings(
            _env_file=None,
            database_url=TEST_DATABASE_URL,
            execution_control_development=True,
            execution_control_tokens=tokens,
            workflow_allowed_capabilities="llm:invoke",
        )
    )
    owner = {"Authorization": f"Bearer {tokens['owner']}"}
    other = {"Authorization": f"Bearer {tokens['other']}"}
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client,
    ):
        workflow = {
            "name": "frontend-private",
            "definition": {
                "nodes": [
                    {
                        "id": "draft",
                        "activity": "llm.summarize",
                        "input": {"text": "Example"},
                    }
                ]
            },
            "layout": {"positions": {"draft": {"x": 80, "y": 50}}},
        }
        created = await client.post("/workflows", headers=owner, json=workflow)
        assert created.status_code == 201, created.text
        record = created.json()
        assert record["layout"]["positions"] == workflow["layout"]["positions"]
        assert "layout" not in record["definition"]
        assert (
            await client.get(f"/workflows/{record['id']}", headers=other)
        ).status_code == 404
        assert (await client.get("/workflows?search=frontend", headers=other)).json()[
            "items"
        ] == []
        assert (await client.get("/workflows?search=frontend", headers=owner)).json()[
            "total"
        ] == 1
        assert (await client.get("/identity", headers=owner)).json() == {
            "identity": "owner"
        }
        assert (await client.get("/activities")).status_code == 401
        activities = (await client.get("/activities", headers=owner)).json()["items"]
        assert activities
        assert all(set(item["permissions"]) <= {"llm:invoke"} for item in activities)
        assert (await client.get("/executions/usage", headers=owner)).status_code == 200
        fake = "/executions/10000000-0000-0000-0000-000000000001"
        assert (await client.get(fake + "/events", headers=other)).status_code == 404
        assert (
            await client.get(fake + "/inspection", headers=other)
        ).status_code == 404


async def test_console_execution_inspection_uses_temporal_history(
    local_env, activity_db
):
    import uuid

    from starlette.requests import Request

    from app.api.deps import get_temporal_client
    from app.api.routes.executions import execution_events
    from app.temporal.worker import build_worker

    token = "owner".ljust(40, "_")
    queue = f"console-history-{uuid.uuid4()}"
    settings = AppSettings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        temporal_task_queue=queue,
        execution_control_development=True,
        execution_control_tokens={"owner": token, "other": "other".ljust(40, "_")},
    )
    app = create_app(settings)
    app.dependency_overrides[get_temporal_client] = lambda: local_env.client
    auth = {"Authorization": f"Bearer {token}"}
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client,
        build_worker(local_env.client, queue),
    ):
        workflow = await client.post(
            "/workflows",
            headers=auth,
            json={
                "name": "console-history",
                "definition": {
                    "nodes": [
                        {
                            "id": "draft",
                            "activity": "llm.summarize",
                            "input": {"text": "A short inspection example"},
                        }
                    ]
                },
            },
        )
        assert workflow.status_code == 201, workflow.text
        started = await client.post(
            f"/workflows/{workflow.json()['id']}/execute",
            headers=auth,
            json={"input": {}, "budget": {"llm_tokens": 20000}},
        )
        assert started.status_code == 202, started.text
        execution = started.json()
        handle = local_env.client.get_workflow_handle(execution["temporal_workflow_id"])
        await asyncio.wait_for(handle.result(), timeout=15)
        path = f"/executions/{execution['execution_id']}"
        inspection = await client.get(path + "/inspection", headers=auth)
        assert inspection.status_code == 200, inspection.text
        activities = inspection.json()["activities"]
        assert activities[0]["input"] == {"text": "A short inspection example"}
        assert activities[0]["output"]["summary"]
        assert activities[0]["attempt"] == 1
        assert activities[0]["latency_ms"] >= 0
        assert (
            await client.get(
                path + "/inspection",
                headers={"Authorization": "Bearer " + "other".ljust(40, "_")},
            )
        ).status_code == 404
        assert (await client.get("/executions/usage", headers=auth)).json()[
            "budgeted_executions"
        ] == 1
        async with app.state.session_factory() as session:
            response = await execution_events(
                uuid.UUID(execution["execution_id"]),
                Request({"type": "http", "app": app}),
                session,
                local_env.client,
                settings,
                "owner",
            )
            events = response.body_iterator
            try:
                assert "retry" in await anext(events)
                snapshot = await asyncio.wait_for(anext(events), timeout=10)
                assert "event: snapshot" in snapshot
                assert '"status":"COMPLETED"' in snapshot
            finally:
                await events.aclose()
