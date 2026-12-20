"use client";

import { useEffect, useState } from "react";
import { useRouter } from "next/navigation";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  applyEdgeChanges,
  applyNodeChanges,
  Background,
  Controls,
  Handle,
  MiniMap,
  Position,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
  type NodeProps,
} from "@xyflow/react";
import {
  Box,
  Check,
  ChevronLeft,
  Copy,
  GitBranch,
  Plus,
  Redo2,
  Search,
  ShieldCheck,
  Trash2,
  Undo2,
  Workflow as FlowIcon,
} from "lucide-react";
import Link from "next/link";
import { api } from "../lib/api";
import type {
  Activity,
  ApprovalSpec,
  Definition,
  GraphNode,
  ObjectData,
  Schema,
  Workflow,
} from "../lib/contracts";
import { useEditor } from "../lib/editor";
import {
  deserialize,
  edgeId,
  newNodeId,
  serialize,
  type CanvasNode,
  type Draft,
} from "../lib/graph";
import templates from "../lib/templates";
import { Busy, ErrorNote, Heading, JsonEditor } from "./ui";

const approvalDefaults: ApprovalSpec = {
  reviewers: [],
  deadline_seconds: 3600,
  allow_edit: false,
  on_rejection: "fail",
  on_expiration: "fail",
  fields: { body: { type: "string" } },
};

function WorkflowNode({ id, data, selected }: NodeProps<CanvasNode>) {
  const config = data.config;
  const Icon = config?.human_approval
    ? ShieldCheck
    : config?.workflow
      ? FlowIcon
      : config
        ? Box
        : GitBranch;
  return (
    <div className={`flow-node ${selected ? "selected" : ""}`}>
      <Handle type="target" position={Position.Left} />
      <span>
        <Icon size={17} />
      </span>
      <div>
        <strong>{id}</strong>
        <small>
          {config?.activity ??
            config?.workflow?.name ??
            (config?.human_approval ? "Human approval" : "Condition")}
        </small>
      </div>
      <Handle type="source" position={Position.Right} />
    </div>
  );
}

const nodeTypes = { workflow: WorkflowNode };

export function ActivityFields({
  schema,
  value,
  onChange,
}: {
  schema?: Schema;
  value: ObjectData;
  onChange: (value: ObjectData) => void;
}) {
  return (
    <div className="field-stack">
      {Object.entries(schema?.properties ?? {}).map(([name, raw]) => {
        const field = raw.anyOf?.find((part) => part.type !== "null") ?? raw;
        const current = value[name];
        const required = schema?.required?.includes(name);
        const text =
          typeof current === "string"
            ? current
            : current === undefined
              ? ""
              : JSON.stringify(current);
        return (
          <label className="field" key={name}>
            {raw.title ?? name}
            {required && " *"}
            <input
              aria-label={name}
              title={raw.description}
              placeholder={
                raw.default === undefined
                  ? `Literal or $input.${name}`
                  : String(raw.default)
              }
              value={text}
              onChange={(event) => {
                const input = event.target.value;
                const next = { ...value };
                if (!input) delete next[name];
                else if (input.startsWith("$") || field.type === "string")
                  next[name] = input;
                else {
                  try {
                    next[name] = JSON.parse(input);
                  } catch {
                    next[name] = input;
                  }
                }
                onChange(next);
              }}
            />
          </label>
        );
      })}
    </div>
  );
}

function Library({
  activities,
  add,
}: {
  activities: Activity[];
  add: (name: string) => void;
}) {
  const [search, setSearch] = useState("");
  const items = activities.filter(
    (item) =>
      item.role === "step" &&
      item.latest &&
      `${item.name} ${item.description} ${item.category}`
        .toLowerCase()
        .includes(search.toLowerCase()),
  );
  return (
    <aside className="builder-library">
      <div className="panel-heading">Node library</div>
      <label className="search">
        <Search size={15} />
        <input
          placeholder="Find an activity…"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
      </label>
      <div className="library-group">Workflow control</div>
      {[
        ["condition", "Condition", GitBranch],
        ["approval", "Human approval", ShieldCheck],
        ["child", "Child workflow", FlowIcon],
      ].map(([key, title, Icon]) => {
        const Symbol = Icon as typeof Box;
        return (
          <button
            key={String(key)}
            draggable
            onDragStart={(e) =>
              e.dataTransfer.setData("workflow/node", String(key))
            }
            onClick={() => add(String(key))}
          >
            <Symbol size={16} />
            {String(title)}
            <Plus size={14} />
          </button>
        );
      })}
      <div className="library-group">Activities</div>
      {items.map((item) => (
        <button
          key={item.name}
          title={item.description}
          draggable
          onDragStart={(e) =>
            e.dataTransfer.setData("workflow/node", item.name)
          }
          onClick={() => add(item.name)}
        >
          <Box size={15} />
          {item.name}
          <Plus size={14} />
        </button>
      ))}
    </aside>
  );
}

function Inspector({
  node,
  activity,
  workflows,
  change,
}: {
  node: CanvasNode;
  activity?: Activity;
  workflows: Workflow[];
  change: (data: CanvasNode["data"]) => void;
}) {
  const config = node.data.config;
  if (!config)
    return (
      <JsonEditor
        label="Branch predicate"
        value={node.data.condition}
        onCommit={(condition) => change({ ...node.data, condition })}
      />
    );
  const update = (next: Partial<GraphNode>) =>
    change({ ...node.data, config: { ...config, ...next } });
  return (
    <div className="field-stack">
      <label className="field">
        Dependencies
        <select
          value={config.join ?? "all"}
          onChange={(e) => update({ join: e.target.value as "all" | "any" })}
        >
          <option value="all">Require all</option>
          <option value="any">Any successful dependency</option>
        </select>
      </label>
      {config.activity && activity && (
        <>
          <p className="muted">{activity.description}</p>
          <ActivityFields
            schema={activity.input_schema}
            value={config.input ?? {}}
            onChange={(input) => update({ input })}
          />
          <details>
            <summary>Output fields</summary>
            <ul className="schema-list">
              {Object.entries(activity.output_schema.properties ?? {}).map(
                ([name, field]) => (
                  <li key={name}>
                    <code>
                      $steps.{node.id}.{name}
                    </code>
                    <small>{field.type ?? "value"}</small>
                  </li>
                ),
              )}
            </ul>
          </details>
        </>
      )}
      {config.workflow && (
        <>
          <label className="field">
            Published child
            <select
              value={
                workflows.find(
                  (w) =>
                    w.name === config.workflow?.name &&
                    w.version === config.workflow?.version,
                )?.id ?? ""
              }
              onChange={(e) => {
                const child = workflows.find(
                  (item) => item.id === e.target.value,
                );
                if (child)
                  update({
                    workflow: {
                      ...config.workflow,
                      name: child.name,
                      version: child.version,
                    },
                  });
              }}
            >
              <option value="">
                {config.workflow.name
                  ? `${config.workflow.name} v${config.workflow.version}`
                  : "Select a child workflow"}
              </option>
              {workflows.map((item) => (
                <option key={item.id} value={item.id}>
                  {item.name} v{item.version}
                </option>
              ))}
            </select>
          </label>
          <JsonEditor
            label="Child settings"
            value={config.workflow}
            onCommit={(workflow) =>
              update({ workflow: workflow as GraphNode["workflow"] })
            }
          />
        </>
      )}
      {config.human_approval && (
        <JsonEditor
          label="Approval policy and editable fields"
          value={config.human_approval}
          onCommit={(value) =>
            update({ human_approval: value as unknown as ApprovalSpec })
          }
        />
      )}
      <details open={!activity}>
        <summary>Input mappings</summary>
        <JsonEditor
          label="Mapping object"
          value={config.input}
          onCommit={(input) => update({ input })}
        />
      </details>
      <details>
        <summary>Condition and compensation</summary>
        <JsonEditor
          label="Run when"
          value={config.when}
          onCommit={(when) =>
            update({ when: Object.keys(when).length ? when : undefined })
          }
        />
        <JsonEditor
          label="Compensation"
          value={config.compensation}
          onCommit={(value) =>
            update({
              compensation: Object.keys(value).length
                ? (value as GraphNode["compensation"])
                : undefined,
            })
          }
        />
      </details>
    </div>
  );
}

function Board({
  workflows,
  activities,
  initial,
}: {
  workflows: Workflow[];
  activities: Activity[];
  initial: Draft;
}) {
  const router = useRouter();
  const cache = useQueryClient();
  const flow = useReactFlow();
  const { draft, reset, change, checkpoint, undo, redo, past, future } =
    useEditor();
  const [selected, select] = useState<string>();
  const [edgeSelection, selectEdge] = useState<string>();
  const [error, setError] = useState<unknown>();
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    reset(initial);
  }, [initial, reset]);
  const node = draft.nodes.find((item) => item.id === selected);
  const edge = draft.edges.find((item) => item.id === edgeSelection);
  function add(
    name: string,
    position = {
      x: 75 + (draft.nodes.length % 3) * 230,
      y: 90 + Math.floor(draft.nodes.length / 3) * 110,
    },
  ) {
    if (draft.legacy) return;
    const item = activities.find(
      (activity) => activity.name === name && activity.latest,
    );
    const id = newNodeId(name.split(".").at(-1) ?? name, draft.nodes);
    const config: GraphNode | undefined =
      name === "condition"
        ? undefined
        : name === "child"
          ? { id, workflow: { name: "", version: 1 }, input: {} }
          : name === "approval"
            ? {
                id,
                human_approval: structuredClone(approvalDefaults),
                input: {},
              }
            : { id, activity: name, version: item?.version, input: {} };
    const next: CanvasNode = {
      id,
      type: "workflow",
      position,
      data: config
        ? { config }
        : { condition: { ref: "$input.enabled", op: "eq", value: true } },
    };
    change({ ...draft, nodes: [...draft.nodes, next] });
    select(id);
    selectEdge(undefined);
  }
  function remove() {
    if (draft.legacy) return;
    if (edge)
      change({
        ...draft,
        edges: draft.edges.filter((item) => item.id !== edge.id),
      });
    if (node)
      change({
        ...draft,
        nodes: draft.nodes.filter((item) => item.id !== node.id),
        edges: draft.edges.filter(
          (item) => item.source !== node.id && item.target !== node.id,
        ),
      });
    select(undefined);
    selectEdge(undefined);
  }
  async function submit(save: boolean) {
    setBusy(true);
    setError(undefined);
    setNotice("");
    try {
      if (!draft.name.trim()) throw new Error("Enter a workflow name");
      if (document.querySelector('.builder-grid [aria-invalid="true"]'))
        throw new Error("Fix the highlighted JSON before continuing");
      const { definition, layout } = serialize(draft);
      await api("/workflows/validate", "POST", {
        name: draft.name,
        definition,
      });
      if (!save) {
        setNotice("Validation passed");
        return;
      }
      const result = await api<Workflow>("/workflows", "POST", {
        name: draft.name,
        definition,
        layout,
        shared: draft.shared,
      });
      void cache.invalidateQueries({ queryKey: ["workflows"] });
      void cache.invalidateQueries({ queryKey: ["workflow-library"] });
      void cache.invalidateQueries({ queryKey: ["workflow-total"] });
      router.push(`/workflows/${result.id}`);
    } catch (failure) {
      setError(failure);
    } finally {
      setBusy(false);
    }
  }
  return (
    <>
      <Link className="back-link" href="/workflows">
        <ChevronLeft size={16} /> Workflows
      </Link>
      <Heading
        label="WORKFLOW DESIGN"
        title="Workflow builder"
        description="Compose activities, dependencies, and approval gates."
      >
        <button
          className="button secondary"
          disabled={busy}
          onClick={() => submit(false)}
        >
          <Check size={16} /> Validate
        </button>
        <button
          className="button primary"
          disabled={busy}
          onClick={() => submit(true)}
        >
          Publish version
        </button>
      </Heading>
      <div className="builder-toolbar">
        <label>
          Workflow name{" "}
          <input
            aria-label="Workflow name"
            value={draft.name}
            onChange={(e) => change({ ...draft, name: e.target.value })}
          />
        </label>
        <div className="actions">
          <button
            title="Undo"
            aria-label="Undo"
            disabled={!past.length}
            onClick={undo}
          >
            <Undo2 size={17} />
          </button>
          <button
            title="Redo"
            aria-label="Redo"
            disabled={!future.length}
            onClick={redo}
          >
            <Redo2 size={17} />
          </button>
          <button
            title="Duplicate node"
            aria-label="Duplicate node"
            disabled={!node || !!draft.legacy}
            onClick={() => {
              if (!node) return;
              const id = newNodeId(node.id, draft.nodes);
              change({
                ...draft,
                nodes: [
                  ...draft.nodes,
                  {
                    ...structuredClone(node),
                    id,
                    selected: false,
                    position: {
                      x: node.position.x + 35,
                      y: node.position.y + 80,
                    },
                  },
                ],
              });
              select(id);
            }}
          >
            <Copy size={16} />
          </button>
          <button
            title="Delete selection"
            aria-label="Delete selection"
            disabled={(!node && !edge) || !!draft.legacy}
            onClick={remove}
          >
            <Trash2 size={16} />
          </button>
        </div>
      </div>
      <ErrorNote error={error} />
      {notice && (
        <p className="notice" role="status">
          {notice}
        </p>
      )}
      {draft.legacy && (
        <p className="notice">
          This sequential workflow keeps its original execution semantics. Edit
          its definition in Workflow settings.
        </p>
      )}
      <div className="builder-grid">
        <Library activities={activities} add={add} />
        <div
          className="canvas"
          onDragOver={(e) => {
            e.preventDefault();
            e.dataTransfer.dropEffect = "copy";
          }}
          onDrop={(e) => {
            e.preventDefault();
            const name = e.dataTransfer.getData("workflow/node");
            if (name)
              add(
                name,
                flow.screenToFlowPosition({ x: e.clientX, y: e.clientY }),
              );
          }}
        >
          <ReactFlow
            nodes={draft.nodes}
            edges={draft.edges.map((item) => ({
              ...item,
              label:
                item.data?.condition ||
                draft.nodes.find((node) => node.id === item.target)?.data.config
                  ?.when
                  ? "Condition"
                  : undefined,
            }))}
            nodeTypes={nodeTypes}
            fitView
            fitViewOptions={{ maxZoom: 1 }}
            nodesConnectable={!draft.legacy}
            deleteKeyCode={null}
            onNodeDragStart={checkpoint}
            onNodesChange={(changes) =>
              change(
                {
                  ...useEditor.getState().draft,
                  nodes: applyNodeChanges(
                    changes,
                    useEditor.getState().draft.nodes,
                  ),
                },
                false,
              )
            }
            onEdgesChange={(changes) =>
              change(
                {
                  ...useEditor.getState().draft,
                  edges: applyEdgeChanges(
                    changes,
                    useEditor.getState().draft.edges,
                  ),
                },
                false,
              )
            }
            onConnect={({ source, target }) => {
              if (
                source !== target &&
                !draft.edges.some(
                  (item) => item.source === source && item.target === target,
                )
              )
                change({
                  ...draft,
                  edges: [
                    ...draft.edges,
                    { id: edgeId(source, target), source, target },
                  ],
                });
            }}
            onNodeClick={(_, item) => {
              select(item.id);
              selectEdge(undefined);
            }}
            onEdgeClick={(_, item) => {
              selectEdge(item.id);
              select(undefined);
            }}
            onPaneClick={() => {
              select(undefined);
              selectEdge(undefined);
            }}
          >
            <Background gap={19} size={1.2} color="#b8c9cb" />
            <Controls showInteractive={false} />
            <MiniMap pannable zoomable nodeColor="#b3cfca" />
          </ReactFlow>
          {!draft.nodes.length && (
            <div className="canvas-hint">
              <FlowIcon size={26} />
              <strong>Build your workflow</strong>
              <span>Add an activity from the node library.</span>
            </div>
          )}
        </div>
        <aside className="builder-inspector">
          <div className="panel-heading">
            {node?.id ?? (edge ? "Connection" : "Workflow settings")}
          </div>
          {node && !draft.legacy ? (
            <Inspector
              key={node.id}
              node={node}
              activity={activities.find(
                (item) =>
                  item.name === node.data.config?.activity &&
                  item.version === (node.data.config?.version ?? item.version),
              )}
              workflows={workflows}
              change={(data) =>
                change({
                  ...draft,
                  nodes: draft.nodes.map((item) =>
                    item.id === node.id ? { ...item, data } : item,
                  ),
                })
              }
            />
          ) : edge && !draft.legacy ? (
            <JsonEditor
              key={edge.id}
              label="Connection predicate"
              value={edge.data?.condition}
              onCommit={(condition) =>
                change({
                  ...draft,
                  edges: draft.edges.map((item) =>
                    item.id === edge.id
                      ? {
                          ...item,
                          data: {
                            condition: Object.keys(condition).length
                              ? condition
                              : undefined,
                          },
                        }
                      : item,
                  ),
                })
              }
            />
          ) : (
            <div className="field-stack">
              <label className="checkbox">
                <input
                  type="checkbox"
                  checked={draft.shared}
                  onChange={(e) =>
                    change({ ...draft, shared: e.target.checked })
                  }
                />{" "}
                Share as a child workflow
              </label>
              {draft.legacy ? (
                <JsonEditor
                  label="Sequential definition"
                  value={draft.legacy}
                  onCommit={(value) => {
                    if (Array.isArray(value.steps))
                      change(
                        deserialize(
                          draft.name,
                          value as Definition,
                          {
                            positions: Object.fromEntries(
                              draft.nodes.map((item) => [
                                item.id,
                                item.position,
                              ]),
                            ),
                          },
                          draft.shared,
                        ),
                      );
                  }}
                />
              ) : (
                <>
                  <label className="field">
                    Output node
                    <select
                      value={draft.options.output ?? ""}
                      onChange={(e) =>
                        change({
                          ...draft,
                          options: {
                            ...draft.options,
                            output: e.target.value || undefined,
                          },
                        })
                      }
                    >
                      <option value="">All terminal outputs</option>
                      {draft.nodes
                        .filter((item) => item.data.config)
                        .map((item) => (
                          <option key={item.id}>{item.id}</option>
                        ))}
                    </select>
                  </label>
                  <JsonEditor
                    label="Workflow inputs"
                    value={draft.options.inputs}
                    onCommit={(inputs) =>
                      change({
                        ...draft,
                        options: {
                          ...draft.options,
                          inputs: Object.keys(inputs).length
                            ? (inputs as Record<string, ObjectData>)
                            : undefined,
                        },
                      })
                    }
                  />
                  <label className="field">
                    Max concurrency
                    <input
                      type="number"
                      min={1}
                      max={10}
                      value={draft.options.max_concurrency ?? 4}
                      onChange={(e) =>
                        change({
                          ...draft,
                          options: {
                            ...draft.options,
                            max_concurrency: Number(e.target.value),
                          },
                        })
                      }
                    />
                  </label>
                </>
              )}
            </div>
          )}
        </aside>
      </div>
    </>
  );
}

export function Builder({
  id,
  template,
  duplicate,
  childVersion,
}: {
  id?: string;
  template?: string;
  duplicate?: boolean;
  childVersion?: number;
}) {
  const activities = useQuery({
    queryKey: ["activities"],
    queryFn: () => api<{ items: Activity[] }>("/activities"),
  });
  const workflows = useQuery({
    queryKey: ["workflow-library"],
    queryFn: () => api<{ items: Workflow[] }>("/workflows?limit=100"),
  });
  const record = useQuery({
    queryKey: ["workflow", id],
    queryFn: () => api<Workflow>(`/workflows/${id}`),
    enabled: !!id,
  });
  const [initial, setInitial] = useState<Draft>();
  useEffect(() => {
    const seed = templates.find((item) => item.id === template);
    if (record.data)
      setInitial(
        deserialize(
          duplicate
            ? `${record.data.name.slice(0, 90)}-copy`
            : record.data.name,
          record.data.definition,
          record.data.layout,
          duplicate ? false : record.data.shared,
        ),
      );
    else if (!id && seed) {
      const definition = structuredClone(seed.definition);
      if (childVersion)
        for (const node of definition.nodes ?? [])
          if (node.workflow) node.workflow.version = childVersion;
      setInitial(deserialize(seed.name, definition));
    } else if (!id) setInitial(deserialize("", { nodes: [] }));
  }, [record.data, id, template, duplicate, childVersion]);
  if (record.error || activities.error)
    return <ErrorNote error={record.error ?? activities.error} />;
  if (!initial || activities.isPending) return <Busy />;
  return (
    <ReactFlowProvider>
      <Board
        initial={initial}
        activities={activities.data?.items ?? []}
        workflows={workflows.data?.items ?? []}
      />
    </ReactFlowProvider>
  );
}
