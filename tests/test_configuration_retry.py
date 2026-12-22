import asyncio

from sqlalchemy.ext.asyncio import async_sessionmaker
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.integrations.errors import TRANSIENT_SERVICE_ERROR
from app.registry.graph import GraphDefinition
from app.services.workflow_service import compile_graph_definition, create_workflow
from tests.test_graph_workflow import apply_fast, replacing, run_graph, search


async def test_retry_across_saved_version(local_env, db):
    factory = async_sessionmaker(db, expire_on_commit=False)

    async def save(query):
        async with factory() as session:
            definition = GraphDefinition.model_validate(
                {"nodes": [search("lookup", query)]}
            )
            row = await create_workflow(
                session, name="drift-probe", definition=definition
            )
            snapshot = await compile_graph_definition(
                session,
                definition,
                workflow_id=str(row.id),
                version=row.version,
                name=row.name,
                owner=row.owner,
            )
            return apply_fast(snapshot)

    first, changed = asyncio.Event(), asyncio.Event()
    seen = []

    @activity.defn(name="tools.web_search.v1")
    async def observe(payload: dict) -> dict:
        seen.append((activity.info().attempt, payload["query"]))
        if activity.info().attempt == 1:
            first.set()
            await changed.wait()
            raise ApplicationError("retry", type=TRANSIENT_SERVICE_ERROR)
        return {"query": payload["query"], "provider": "mock", "results": []}

    v1 = await save("2025")
    run = asyncio.create_task(run_graph(local_env, v1, activities=replacing(observe)))
    try:
        await asyncio.wait_for(first.wait(), 20)
        v2 = await save("2026")
        assert v1.workflow_id != v2.workflow_id
    finally:
        changed.set()
        await run
    assert seen == [(1, "2025"), (2, "2025")]
