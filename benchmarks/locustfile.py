"""Loopback FastAPI acceptance workload using the three synthetic activities."""

import os
from urllib.parse import urlsplit
from uuid import uuid4

from locust import HttpUser, between, task
from locust.exception import StopUser


class EngineUser(HttpUser):
    wait_time = between(0.1, 0.5)

    def on_start(self):
        parsed = urlsplit(self.host)
        token = os.environ.get("EVAL_ENGINE_TOKEN")
        if (
            parsed.scheme != "http"
            or parsed.hostname not in ("localhost", "127.0.0.1", "::1")
            or not token
        ):
            raise StopUser("Use a loopback API and set EVAL_ENGINE_TOKEN")
        self.client.headers["Authorization"] = f"Bearer {token}"
        result = self.client.post(
            "/workflows",
            json={
                "name": f"locust-synthetic-{uuid4().hex}",
                "definition": {
                    "steps": [
                        {"id": "research", "activity": "research_company"},
                        {"id": "analyze", "activity": "analyze_research"},
                        {"id": "report", "activity": "generate_report"},
                    ]
                },
            },
            name="POST /workflows (setup)",
        )
        if result.status_code != 201:
            raise StopUser("Unable to provision synthetic workflow")
        self.workflow_id = result.json()["id"]

    @task(4)
    def accept(self):
        with self.client.post(
            f"/workflows/{self.workflow_id}/execute",
            headers={"Idempotency-Key": str(uuid4())},
            json={
                "input": {"company_name": "Acme Corp"},
                "budget": {"lifetime_seconds": 45},
            },
            name="POST /workflows/:id/execute",
            catch_response=True,
        ) as result:
            if result.status_code != 202:
                result.failure(f"Expected 202, received {result.status_code}")

    @task(1)
    def history(self):
        self.client.get(
            f"/executions?workflow_id={self.workflow_id}&limit=5",
            name="GET /executions?workflow_id=:id",
        )
