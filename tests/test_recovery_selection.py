from uuid import UUID

import httpx
import pytest

from app.db.recovery_selection import RecoverySelectionConflict, publish_generation
from app.temporal.worker import build_worker
from tests.test_execution_control import auth, control_app  # noqa: F401


async def test_selection_publication_fences_stale_writes(control_app, local_env):  # noqa: F811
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
        saved = await http.post(
            "/workflows",
            json={
                "name": "generation-fence-test",
                "definition": {
                    "nodes": [
                        {
                            "id": "lookup",
                            "activity": "tools.web_search",
                            "input": {"query": "fixture"},
                        }
                    ]
                },
            },
        )
        assert saved.status_code == 201
        started = await http.post(
            f"/workflows/{saved.json()['id']}/execute", json={"input": {}}
        )
        assert started.status_code == 202
        execution = started.json()
        await local_env.client.get_workflow_handle(
            execution["temporal_workflow_id"]
        ).result()
        execution_id = UUID(execution["execution_id"])
        lineage = await http.get(f"/executions/{execution_id}/lineage/lookup")
        outputs = {"lookup": UUID(lineage.json()[0]["reference"])}
        for _ in range(2):
            async with app.state.session_factory.begin() as session:
                assert (
                    await publish_generation(
                        session,
                        execution_id=execution_id,
                        expected_generation=0,
                        outputs=outputs,
                    )
                    == 1
                )
        async with app.state.session_factory.begin() as session:
            with pytest.raises(RecoverySelectionConflict, match="generation changed"):
                await publish_generation(
                    session,
                    execution_id=execution_id,
                    expected_generation=0,
                    outputs={},
                )


async def test_recovery_workflow_runs_registered_node_and_publishes(
    control_app,  # noqa: F811
    local_env,
):
    import json

    from app.services.recovery_profile import runtime_profile
    from app.workflows.recovery_generation import RecoveryGenerationWorkflow
    from tests.test_state_integrity import EXAMPLE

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
        payload = json.loads(EXAMPLE.read_text())
        definition = payload["definition"]
        definition["nodes"] = definition["nodes"][:1]
        version = (await http.post("/workflows", json=payload)).json()["id"]
        run = (
            await http.post(f"/workflows/{version}/execute", json={"input": {}})
        ).json()
        root = run["temporal_workflow_id"]
        await local_env.client.get_workflow_handle(root).result()
        target = (
            await http.post(
                f"/workflows/{version}/versions",
                json={
                    "configuration": {"search": {"year": "2026"}},
                },
            )
        ).json()["id"]
        next_definition = {**definition, "configuration": {"search": {"year": "2026"}}}
        result = await local_env.client.execute_workflow(
            RecoveryGenerationWorkflow.run,
            {
                "execution_id": run["execution_id"],
                "source_version": version,
                "target_version": target,
                "expected_generation": 0,
                "source_definition": definition,
                "target_definition": next_definition,
                "previous": {},
                "profiles": {"retrieval": runtime_profile("tools.web_search")},
                "parallelism": 1,
            },
            id=f"{root}/recovery-test",
            task_queue=queue,
        )
        assert result["generation"] == 1
        assert result["decisions"] == {"retrieval": "RECOMPUTE"}
        assert set(result["outputs"]) == {"retrieval"}
        lineage = await http.get(f"/executions/{run['execution_id']}/lineage/retrieval")
        assert [(r["generation"], r["version_id"]) for r in lineage.json()] == [
            (0, version),
            (1, target),
        ]
