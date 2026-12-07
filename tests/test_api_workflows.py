"""API tests: workflow definitions (PostgreSQL, no Temporal calls)."""

from __future__ import annotations

import uuid

import pytest

from .conftest import RESEARCH_PIPELINE, create_pipeline


async def test_create_and_get_workflow(api):
    async with api() as http:
        created = await create_pipeline(http, name="company-research")
        assert created["version"] == 1
        assert created["definition"] == RESEARCH_PIPELINE

        response = await http.get(f"/workflows/{created['id']}")
        assert response.status_code == 200
        assert response.json() == created


async def test_reposting_a_name_creates_a_new_immutable_version(api):
    async with api() as http:
        v1 = await create_pipeline(http, name="company-research")
        v2 = await create_pipeline(http, name="company-research")
        assert (v1["version"], v2["version"]) == (1, 2)
        assert v1["id"] != v2["id"]
        # v1 is untouched
        assert (await http.get(f"/workflows/{v1['id']}")).json() == v1


async def test_list_workflows_filters_and_paginates(api):
    async with api() as http:
        for _ in range(3):
            await create_pipeline(http, name="alpha")
        await create_pipeline(http, name="beta")

        everything = (await http.get("/workflows")).json()
        assert everything["total"] == 4

        alpha = (
            await http.get("/workflows", params={"name": "alpha", "limit": 2})
        ).json()
        assert alpha["total"] == 3
        assert [w["version"] for w in alpha["items"]] == [3, 2]
        page2 = (
            await http.get(
                "/workflows", params={"name": "alpha", "limit": 2, "offset": 2}
            )
        ).json()
        assert [w["version"] for w in page2["items"]] == [1]


@pytest.mark.parametrize(
    ("steps", "issue_code"),
    [
        ([{"id": "a", "activity": "run_shell"}], "unknown_activity"),
        (
            [
                {"id": "a", "activity": "research_company"},
                {"id": "a", "activity": "analyze_research"},
            ],
            "duplicate_step_id",
        ),
        (
            [
                {"id": "a", "activity": "research_company"},
                {"id": "b", "activity": "generate_report"},
            ],
            "incompatible_steps",
        ),
    ],
)
async def test_invalid_definitions_are_rejected_with_details(api, steps, issue_code):
    async with api() as http:
        response = await http.post(
            "/workflows", json={"name": "bad", "definition": {"steps": steps}}
        )
        assert response.status_code == 422
        error = response.json()["error"]
        assert error["code"] == "invalid_workflow_definition"
        assert [d["code"] for d in error["details"]] == [issue_code]
        assert (await http.get("/workflows")).json()["total"] == 0


@pytest.mark.parametrize(
    "body",
    [
        {
            "name": "x",
            "definition": {
                "steps": [
                    {"id": f"s{i}", "activity": "research_company"} for i in range(11)
                ]
            },
        },
        {"name": "x", "definition": {"steps": []}},
        {"name": "", "definition": RESEARCH_PIPELINE},
        {"name": "x", "definition": RESEARCH_PIPELINE, "owner": "me"},
        {"name": "x"},
    ],
    ids=[
        "too-many-steps",
        "no-steps",
        "empty-name",
        "extra-field",
        "missing-definition",
    ],
)
async def test_malformed_requests_use_the_error_envelope(api, body):
    async with api() as http:
        response = await http.post("/workflows", json=body)
        assert response.status_code == 422
        error = response.json()["error"]
        assert error["code"] == "request_validation_failed"
        assert error["details"]


async def test_unknown_and_malformed_workflow_ids(api):
    async with api() as http:
        missing = await http.get(f"/workflows/{uuid.uuid4()}")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "not_found"
        assert (await http.get("/workflows/not-a-uuid")).status_code == 422


async def test_non_local_clients_are_rejected(api):
    async with api(client_host="203.0.113.7") as http:
        response = await http.get("/workflows")
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "forbidden"


async def test_oversized_bodies_are_rejected(api):
    async with api() as http:
        response = await http.post(
            "/workflows",
            content=b"{" + b" " * 70_000 + b"}",
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 413
        assert response.json()["error"]["code"] == "payload_too_large"
