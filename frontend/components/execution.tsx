"use client";

import { useEffect, useState } from "react";
import { useMutation, useQuery } from "@tanstack/react-query";
import {
  Background,
  Controls,
  Handle,
  Position,
  ReactFlow,
  type Node,
  type NodeProps,
} from "@xyflow/react";
import { Activity, RefreshCw, Square, Wifi, WifiOff } from "lucide-react";
import { api, terminal } from "../lib/api";
import type {
  Execution,
  ExecutionSnapshot,
  GraphNode,
  Inspection,
  NodeSnapshot,
  ObjectData,
} from "../lib/contracts";
import { deserialize } from "../lib/graph";
import {
  Busy,
  dateText,
  Empty,
  ErrorNote,
  Heading,
  JsonView,
  Status,
} from "./ui";

type Result = {
  finished: boolean;
  result?: {
    steps: { step_id: string; output: ObjectData }[];
    output: ObjectData;
  };
  error?: {
    details?: { completed_outputs?: Record<string, ObjectData> };
    message?: string;
  };
};
type ActivityDetail = Inspection["activities"][number] & {
  input?: ObjectData;
  output?: ObjectData;
  error?: string;
};
type RunNode = Node<{ title: string; state: string; activity: string }, "run">;

function ExecutionNode({ data, selected }: NodeProps<RunNode>) {
  return (
    <div className={`flow-node run-node ${selected ? "selected" : ""}`}>
      <Handle position={Position.Left} type="target" />
      <span>
        <Activity size={16} />
      </span>
      <div>
        <strong>{data.title}</strong>
        <small>{data.activity}</small>
        <Status value={data.state} />
      </div>
      <Handle position={Position.Right} type="source" />
    </div>
  );
}
const nodeTypes = { run: ExecutionNode };

export function acceptEvent(previous: string, next: string) {
  const [previousEpoch, previousNumber] = previous.split(":");
  const [epoch, sequence] = next.split(":");
  return (
    !!epoch &&
    Number.isSafeInteger(Number(sequence)) &&
    Number(sequence) > 0 &&
    (previousEpoch !== epoch || Number(sequence) > Number(previousNumber))
  );
}

export function ExecutionDetail({ id }: { id: string }) {
  const [mode, setMode] = useState<"polling" | "live" | "reconnecting">(
    "polling",
  );
  const [stream, setStream] = useState<ExecutionSnapshot>();
  const [selected, setSelected] = useState<string>();
  const [inspect, setInspect] = useState(false);
  const [confirmCancel, setConfirmCancel] = useState(false);
  const execution = useQuery({
    queryKey: ["execution", id],
    queryFn: () => api<Execution>(`/executions/${id}`),
    refetchInterval: (query) =>
      mode !== "live" && !terminal(query.state.data?.status ?? "")
        ? 5000
        : false,
  });
  const current = stream?.execution ?? execution.data;
  const active = !!current && !terminal(current.status);
  const isGraph = current?.kind === "graph";
  const nodeSnapshot = useQuery({
    queryKey: ["nodes", id],
    queryFn: () => api<NodeSnapshot>(`/executions/${id}/nodes`),
    enabled: isGraph && mode !== "live",
    refetchInterval: mode === "live" || !active ? false : 5000,
  });
  const result = useQuery({
    queryKey: ["result", id],
    queryFn: () => api<Result>(`/executions/${id}/result`),
    enabled: !!current && !active,
  });
  const inspection = useQuery({
    queryKey: ["inspection", id],
    queryFn: () => api<Inspection>(`/executions/${id}/inspection`),
    enabled: inspect,
  });
  const cancel = useMutation({
    mutationFn: () => api<void>(`/executions/${id}/cancel`, "POST"),
    onSuccess: () => {
      setConfirmCancel(false);
      setStream(undefined);
      setMode("reconnecting");
      void execution.refetch();
    },
  });

  useEffect(() => {
    if (!active || !execution.data) return;
    const source = new EventSource(`/api/engine/executions/${id}/events`);
    let latest = "";
    source.addEventListener("snapshot", (event: MessageEvent<string>) => {
      if (!acceptEvent(latest, event.lastEventId)) return;
      try {
        const snapshot = JSON.parse(event.data) as ExecutionSnapshot;
        if (snapshot.execution.execution_id !== id) return;
        latest = event.lastEventId;
        setStream(snapshot);
        setMode("live");
      } catch {
        setMode("reconnecting");
      }
    });
    const reconnect = () => {
      setMode("reconnecting");
      setStream(undefined);
    };
    source.addEventListener("unavailable", reconnect);
    source.onerror = reconnect;
    return () => source.close();
  }, [id, active, !!execution.data]);

  if (execution.error && !current) return <ErrorNote error={execution.error} />;
  if (!current) return <Busy />;
  const states = stream?.nodes ?? nodeSnapshot.data;
  const snapshot = current.definition_snapshot;
  const definition = snapshot.nodes
    ? {
        nodes: snapshot.nodes.map((node): GraphNode => ({
          id: node.id,
          depends_on: node.depends_on,
          input: node.input_mapping,
          when: node.when,
          activity:
            node.step?.activity ??
            (node.child ? `Child: ${node.child.workflow_name}` : node.kind),
        })),
      }
    : {
        steps:
          snapshot.steps?.map((step) => ({
            ...step,
            input: step.input_mapping,
          })) ?? [],
      };
  const graph = deserialize(current.workflow_name, definition);
  const completed = result.data?.result?.steps;
  const nodes: RunNode[] = graph.nodes.map((node) => {
    const attempts = inspection.data?.activities.find(
      (entry) => entry.activity_id === node.id,
    );
    const state = states?.nodes?.find((item) => item.node_id === node.id);
    const status =
      attempts?.status === "RETRYING" && (!state || state.status === "RUNNING")
        ? "RETRYING"
        : (state?.status ??
          (completed?.some((item) => item.step_id === node.id)
            ? "COMPLETED"
            : "UNAVAILABLE"));
    return {
      ...node,
      type: "run",
      data: {
        title: node.id,
        activity: node.data.config?.activity ?? "",
        state: status,
      },
    };
  });
  const inspected = inspection.data?.activities.find(
    (entry) => entry.activity_id === selected,
  ) as ActivityDetail | undefined;
  const selectedState = states?.nodes?.find(
    (item) => item.node_id === selected,
  );
  const selectedConfig = graph.nodes.find((item) => item.id === selected)?.data
    .config;
  const output =
    inspected?.output ??
    completed?.find((item) => item.step_id === selected)?.output ??
    (selected
      ? result.data?.error?.details?.completed_outputs?.[selected]
      : undefined);
  const budget = inspection.data?.budget;
  return (
    <>
      <Heading
        label={`EXECUTIONS / ${id.slice(0, 8)}`}
        title={current.workflow_name}
        description={`Workflow v${current.workflow_version} · ${dateText(current.created_at)}`}
      >
        <Status value={current.status} />
        {active && (
          <button
            className="button secondary"
            onClick={() => setConfirmCancel(true)}
          >
            <Square size={15} /> Cancel execution
          </button>
        )}
      </Heading>
      {confirmCancel && (
        <div className="notice flex flex-wrap items-center gap-3">
          <span>
            Request cancellation and allow registered cleanup to finish?
          </span>
          <button
            className="button danger"
            disabled={cancel.isPending}
            onClick={() => cancel.mutate()}
          >
            Confirm cancellation
          </button>
          <button
            className="button secondary"
            onClick={() => setConfirmCancel(false)}
          >
            Keep running
          </button>
        </div>
      )}
      <ErrorNote
        error={cancel.error ?? execution.error ?? nodeSnapshot.error}
      />
      {cancel.isSuccess && (
        <p className="notice">
          Cancellation requested. The run may still be cleaning up.
        </p>
      )}
      <div className="run-toolbar">
        <div className="connection">
          {active &&
            (mode === "live" ? <Wifi size={16} /> : <WifiOff size={16} />)}
          {active
            ? mode === "live"
              ? "Live updates"
              : mode === "reconnecting"
                ? "Reconnecting · polling"
                : "Polling execution"
            : "Execution closed"}
        </div>
        <button
          className="button secondary"
          onClick={() => {
            setInspect(true);
            if (inspect) void inspection.refetch();
          }}
        >
          <RefreshCw size={15} />{" "}
          {inspect ? "Refresh activity history" : "Load activity history"}
        </button>
      </div>
      <div className="run-grid">
        <div className="canvas run-canvas">
          {nodes.length ? (
            <ReactFlow
              nodes={nodes}
              edges={graph.edges}
              nodeTypes={nodeTypes}
              fitView
              fitViewOptions={{ maxZoom: 1 }}
              nodesDraggable={false}
              nodesConnectable={false}
              onNodeClick={(_, node) => setSelected(node.id)}
            >
              <Background gap={19} size={1.2} color="#b8c9cb" />
              <Controls showInteractive={false} />
            </ReactFlow>
          ) : (
            <Empty title="No graph available" />
          )}
        </div>
        <section className="panel pad run-inspector">
          <h2>{selected ?? "Execution details"}</h2>
          {inspect && inspection.isFetching && (
            <p className="muted">Loading activity history…</p>
          )}
          <ErrorNote error={inspection.error ?? result.error} />
          {selected ? (
            <>
              {selectedState && <Status value={selectedState.status} />}
              {inspected && (
                <dl className="facts">
                  <dt>Attempt</dt>
                  <dd>{inspected.attempt ?? "—"}</dd>
                  <dt>Latency</dt>
                  <dd>
                    {inspected.latency_ms === undefined
                      ? "—"
                      : `${inspected.latency_ms} ms`}
                  </dd>
                  <dt>Activity status</dt>
                  <dd>{inspected.status ?? "Scheduled"}</dd>
                </dl>
              )}
              <h3>Input mappings</h3>
              <JsonView value={selectedConfig?.input} />
              <h3>Recorded input</h3>
              <JsonView value={inspected?.input} />
              <h3>Output</h3>
              <JsonView value={output} />
              {(inspected?.error ||
                selectedState?.error ||
                selectedState?.skip_reason) && (
                <>
                  <h3>Reason</h3>
                  <JsonView
                    value={
                      inspected?.error ??
                      selectedState?.error ??
                      selectedState?.skip_reason
                    }
                  />
                </>
              )}
            </>
          ) : (
            <>
              <h3>Execution input</h3>
              <JsonView value={current.input} />
              {!active && (
                <>
                  <h3>Result</h3>
                  <JsonView
                    value={result.data?.result?.output ?? result.data?.error}
                  />
                </>
              )}
            </>
          )}
          {states?.compensation && (
            <>
              <h3>Compensation</h3>
              <JsonView value={states.compensation} />
            </>
          )}
          {budget && (
            <>
              <h3>Budget ledger</h3>
              <dl className="facts">
                {Object.entries(budget.charged).map(([name, value]) => (
                  <div className="contents" key={name}>
                    <dt>{name.replaceAll("_", " ")}</dt>
                    <dd>{value.toLocaleString()}</dd>
                  </div>
                ))}
                <dt>Recorded active time</dt>
                <dd>{budget.active_ms} ms</dd>
              </dl>
            </>
          )}
          {inspection.data?.truncated && (
            <p className="muted">
              Showing the first 1,500 Temporal history events.
            </p>
          )}
        </section>
      </div>
    </>
  );
}
