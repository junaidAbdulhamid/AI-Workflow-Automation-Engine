"""Carry an immutable version pin without changing activity argument schemas."""

import json
from contextvars import ContextVar

from temporalio.api.common.v1 import Payload
from temporalio.worker import WorkflowInboundInterceptor, WorkflowOutboundInterceptor

PIN_HEADER = "engine-configuration-version"

CONSUMED_HEADER = "engine-consumed-outputs"
consumed_hashes: ContextVar[dict[str, str] | None] = ContextVar(
    "consumed_hashes", default=None
)
# After a configuration transition, nodes launched by the execution are pinned
# to (target version, generation) instead of the version the run started with.
GENERATION_HEADER = "engine-execution-generation"
pinned_version: ContextVar[tuple[str, int] | None] = ContextVar(
    "pinned_version", default=None
)


class VersionOutbound(WorkflowOutboundInterceptor):
    version: str | None = None
    node_ids: frozenset[str] = frozenset()

    def start_activity(self, input):
        pin = pinned_version.get()
        version = pin[0] if pin is not None else self.version
        if version and input.activity_id in self.node_ids:
            input.headers = {
                **input.headers,
                PIN_HEADER: Payload(data=version.encode()),
            }
            if pin is not None:
                input.headers = {
                    **input.headers,
                    GENERATION_HEADER: Payload(data=str(pin[1]).encode()),
                }
            if consumed_hashes.get() is not None:
                input.headers = {
                    **input.headers,
                    CONSUMED_HEADER: Payload(
                        data=json.dumps(consumed_hashes.get(), sort_keys=True).encode()
                    ),
                }
        return super().start_activity(input)


class VersionInbound(WorkflowInboundInterceptor):
    def init(self, outbound):
        self.outbound = VersionOutbound(outbound)
        super().init(self.outbound)

    async def execute_workflow(self, input):
        request = input.args[0] if input.args else None
        definition = getattr(request, "definition", None)
        if definition and getattr(request, "capture_lineage", False):
            self.outbound.version = definition.workflow_id
            nodes = getattr(definition, "nodes", getattr(definition, "steps", []))
            self.outbound.node_ids = frozenset(node.id for node in nodes)
        return await super().execute_workflow(input)
