"""Map service-layer objects to API response models."""

from __future__ import annotations

from dataclasses import asdict
from urllib.parse import quote

from app.api.schemas import (
    ExecutionErrorOut,
    ExecutionLinks,
    ExecutionOut,
    ExecutionResultData,
    ExecutionResultOut,
    StepResultOut,
)
from app.services.execution_service import ExecutionOutcome, ExecutionView
from app.settings import AppSettings
from app.workflows.graph_types import COMPLETED, GraphWorkflowResult, is_graph_snapshot


def execution_out(view: ExecutionView, settings: AppSettings) -> ExecutionOut:
    r = view.record
    ui = (
        f"{settings.temporal_ui_url}/namespaces/"
        f"{quote(settings.temporal_namespace, safe='')}/workflows/"
        f"{quote(r.temporal_workflow_id, safe='')}"
    )
    return ExecutionOut(
        execution_id=r.id,
        workflow_id=r.workflow_id,
        workflow_name=r.definition_snapshot["workflow_name"],
        workflow_version=r.workflow_version,
        status=view.status,
        temporal_workflow_id=r.temporal_workflow_id,
        temporal_run_id=r.temporal_run_id,
        input=r.input,
        definition_snapshot=r.definition_snapshot,
        start_error=r.start_error,
        created_at=r.created_at,
        updated_at=r.updated_at,
        temporal_started_at=view.temporal_started_at,
        temporal_closed_at=view.temporal_closed_at,
        links=ExecutionLinks(
            self=f"/executions/{r.id}",
            result=f"/executions/{r.id}/result",
            temporal_ui=ui,
        ),
        kind="graph" if is_graph_snapshot(r.definition_snapshot) else "steps",
    )


def execution_result_out(outcome: ExecutionOutcome) -> ExecutionResultOut:
    result = None
    if isinstance(outcome.result, GraphWorkflowResult):
        graph = outcome.result
        # ``steps``: completed nodes in completion order, so step-oriented
        # clients still get every output.
        finished = sorted(
            (n for n in graph.nodes if n.status == COMPLETED),
            key=lambda n: n.finished_seq or 0,
        )
        result = ExecutionResultData(
            steps=[
                StepResultOut(
                    step_id=n.node_id,
                    activity=n.activity or n.kind,
                    output=graph.outputs[n.node_id],
                )
                for n in finished
            ],
            output=graph.output,
            nodes=[asdict(n) for n in graph.nodes],
        )
    elif outcome.result is not None:
        result = ExecutionResultData(
            steps=[
                StepResultOut(step_id=s.step_id, activity=s.activity, output=s.output)
                for s in outcome.result.steps
            ],
            output=outcome.result.output,
        )
    return ExecutionResultOut(
        execution_id=outcome.view.record.id,
        status=outcome.view.status,
        finished=outcome.finished,
        result=result,
        error=ExecutionErrorOut(**outcome.error) if outcome.error else None,
    )
