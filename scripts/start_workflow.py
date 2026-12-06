"""Start a ResearchWorkflow from the command line.

Usage:
    python -m scripts.start_workflow "Acme Corp" [--wait] [--workflow-id ID]
"""

from __future__ import annotations

import argparse
import asyncio
import re
import sys
import uuid
from pathlib import Path
from urllib.parse import quote

# Allow `python scripts/start_workflow.py` as well as `python -m scripts...`.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from temporalio.client import WorkflowFailureError  # noqa: E402
from temporalio.exceptions import WorkflowAlreadyStartedError  # noqa: E402
from temporalio.service import RPCError  # noqa: E402

from app.activities.research import validate_company_name  # noqa: E402
from app.config import TemporalSettings  # noqa: E402
from app.models import ResearchInput  # noqa: E402
from app.temporal.client import get_client  # noqa: E402
from app.workflows.research_workflow import ResearchWorkflow  # noqa: E402

MAX_SLUG_LENGTH = 50


def make_workflow_id(company: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", company.lower())[:MAX_SLUG_LENGTH].strip("-")
    return f"research-{slug or 'company'}-{uuid.uuid4().hex[:8]}"


def describe_failure(err: BaseException) -> str:
    """Join the failure cause chain, e.g. 'Activity task failed: <root cause>'."""
    messages = []
    current: BaseException | None = err
    while current is not None:
        message = getattr(current, "message", None) or str(current)
        if message and message not in messages:
            messages.append(message)
        current = current.cause if hasattr(current, "cause") else current.__cause__
    return ": ".join(messages)


def workflow_url(settings: TemporalSettings, workflow_id: str) -> str:
    return (
        f"{settings.ui_url}/namespaces/{quote(settings.namespace, safe='')}"
        f"/workflows/{quote(workflow_id, safe='')}"
    )


def fail(message: str) -> int:
    print(f"Error: {message}", file=sys.stderr)
    return 1


async def main() -> int:
    parser = argparse.ArgumentParser(description="Start a ResearchWorkflow.")
    parser.add_argument("company", help="Company name to research")
    parser.add_argument(
        "--wait", action="store_true", help="Wait for and print the result"
    )
    parser.add_argument(
        "--workflow-id", help="Explicit workflow ID (default: generated)"
    )
    args = parser.parse_args()

    try:
        company = validate_company_name(args.company)
    except ValueError as err:
        parser.error(str(err))  # exits with status 2

    settings = TemporalSettings.from_env()
    try:
        client = await get_client(settings)
    except RuntimeError as err:
        return fail(
            f"could not connect to Temporal at {settings.address}. Is the server "
            f"running? (temporal server start-dev --db-filename temporal-dev.db)\n"
            f"  {err}"
        )

    workflow_id = args.workflow_id or make_workflow_id(company)
    try:
        handle = await client.start_workflow(
            ResearchWorkflow.run,
            ResearchInput(company_name=company),
            id=workflow_id,
            task_queue=settings.task_queue,
        )
    except WorkflowAlreadyStartedError:
        return fail(
            f"a workflow with ID {workflow_id!r} is already running or its ID is "
            f"reserved. Choose another --workflow-id or omit it."
        )
    except RPCError as err:
        return fail(f"Temporal rejected the request: {err.message}")

    print(f"Started workflow  id={handle.id}  run_id={handle.result_run_id}")
    print(f"Web UI: {workflow_url(settings, handle.id)}")

    if not args.wait:
        return 0

    print("Waiting for result...", flush=True)
    try:
        report = await handle.result()
    except WorkflowFailureError as err:
        return fail(f"workflow failed: {describe_failure(err.cause)}")
    print()
    print(report.title)
    print("=" * len(report.title))
    print(report.body)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
