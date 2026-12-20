import type { Edge, Node } from "@xyflow/react";
import type { Condition, Definition, GraphNode, Layout } from "./contracts";

export type CanvasNode = Node<
  { config?: GraphNode; condition?: Condition; title?: string },
  "workflow"
>;
export type CanvasEdge = Edge<{ condition?: Condition }>;
export type Draft = {
  name: string;
  shared: boolean;
  options: Omit<Definition, "nodes" | "steps">;
  nodes: CanvasNode[];
  edges: CanvasEdge[];
  legacy?: Definition;
};

export const edgeId = (source: string, target: string) => `${source}:${target}`;

export function deserialize(
  name: string,
  definition: Definition,
  layout?: Layout | null,
  shared = false,
): Draft {
  const { nodes, steps, ...options } = definition;
  const entries = nodes ?? steps ?? [];
  const positions = new Map<string, number>();
  const lanes = new Map<number, number>();
  const depth = (id: string, seen = new Set<string>()): number => {
    if (seen.has(id)) return 0;
    if (positions.has(id)) return positions.get(id)!;
    const index = entries.findIndex((node) => node.id === id);
    const parents = nodes
      ? (entries[index]?.depends_on ?? [])
      : index > 0
        ? [entries[index - 1].id]
        : [];
    const next = new Set([...seen, id]);
    const value = parents.length
      ? 1 + Math.max(...parents.map((parent) => depth(parent, next)))
      : 0;
    positions.set(id, value);
    return value;
  };
  const base: Draft = {
    name,
    shared,
    options,
    legacy: nodes ? undefined : definition,
    nodes: entries.map((config) => {
      const column = depth(config.id);
      const row = lanes.get(column) ?? 0;
      lanes.set(column, row + 1);
      return {
        id: config.id,
        type: "workflow",
        position: layout?.positions[config.id] ?? {
          x: 70 + column * 260,
          y: 75 + row * 112,
        },
        data: { config },
      };
    }),
    edges: entries.flatMap((node, index) =>
      (nodes
        ? (node.depends_on ?? [])
        : index > 0
          ? [entries[index - 1].id]
          : []
      ).map((source) => ({
        id: edgeId(source, node.id),
        source,
        target: node.id,
      })),
    ),
  };
  if (!nodes || !layout?.edges) return base;
  const restored: Draft = {
    ...base,
    nodes: [
      ...base.nodes.map((node) => {
        const original = layout.node_guards?.[node.id];
        return {
          ...node,
          data: {
            config: { ...node.data.config!, when: original ?? undefined },
          },
        };
      }),
      ...Object.entries(layout.conditions ?? {}).map(
        ([id, condition]): CanvasNode => ({
          id,
          type: "workflow",
          position: layout.positions[id] ?? { x: 0, y: 0 },
          data: { condition },
        }),
      ),
    ],
    edges: layout.edges.map(({ source, target, condition }) => ({
      id: edgeId(source, target),
      source,
      target,
      data: condition ? { condition } : undefined,
    })),
  };
  if (
    new Set(restored.nodes.map((node) => node.id)).size !==
    restored.nodes.length
  )
    return base;
  try {
    const lowered = serialize(restored).definition.nodes!;
    const executable = (node: GraphNode) => ({
      parents: [...(node.depends_on ?? [])].sort(),
      when: node.when ?? null,
    });
    if (
      nodes.every(
        (node, index) =>
          stable(executable(node)) === stable(executable(lowered[index])),
      )
    )
      return restored;
  } catch {
    /* Invalid layout must never change an executable definition. */
  }
  return base;
}

function stable(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stable).join(",")}]`;
  if (value && typeof value === "object")
    return `{${Object.entries(value)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([k, v]) => `${JSON.stringify(k)}:${stable(v)}`)
      .join(",")}}`;
  return JSON.stringify(value);
}

export function serialize(draft: Draft): {
  definition: Definition;
  layout: Layout;
} {
  const positions = Object.fromEntries(
    draft.nodes.map(({ id, position }) => [id, position]),
  );
  if (draft.legacy) return { definition: draft.legacy, layout: { positions } };
  const known = new Map(draft.nodes.map((node) => [node.id, node]));
  const nodes = draft.nodes
    .filter((node) => node.data.config)
    .map((node) => {
      const config = { ...node.data.config!, id: node.id };
      const incoming = draft.edges.filter((edge) => edge.target === node.id);
      const parents: string[] = [];
      const guards: Condition[] = config.when ? [config.when] : [];
      for (const edge of incoming) {
        const source = known.get(edge.source);
        if (!source) throw new Error(`Missing dependency for ${node.id}`);
        if (edge.data?.condition) guards.push(edge.data.condition);
        if (source.data.config) {
          parents.push(edge.source);
          continue;
        }
        const antecedents = draft.edges.filter(
          (item) => item.target === source.id,
        );
        if (
          !source.data.condition ||
          !antecedents.length ||
          antecedents.some(
            (item) =>
              !known.get(item.source)?.data.config || item.data?.condition,
          )
        ) {
          throw new Error(
            `Condition ${source.id} needs ordinary upstream nodes and a predicate`,
          );
        }
        if (config.join === "any")
          throw new Error(
            "Connect conditions to nodes with an all-dependencies join",
          );
        parents.push(...antecedents.map((item) => item.source));
        guards.push(source.data.condition);
      }
      if (
        config.join === "any" &&
        incoming.some((edge) => edge.data?.condition)
      ) {
        throw new Error(
          "Conditional connections require an all-dependencies join. Use a node predicate for any-dependency joins.",
        );
      }
      if (new Set(parents).size !== parents.length)
        throw new Error(`Duplicate dependency for ${node.id}`);
      if (parents.length) config.depends_on = parents;
      else delete config.depends_on;
      if (guards.length)
        config.when = guards.length === 1 ? guards[0] : { all: guards };
      else delete config.when;
      return config;
    });
  if (
    draft.nodes.some(
      (node) =>
        !node.data.config &&
        !draft.edges.some((edge) => edge.source === node.id),
    )
  ) {
    throw new Error("Connect every condition node to a downstream activity");
  }
  return {
    definition: { ...draft.options, nodes },
    layout: {
      positions,
      conditions: Object.fromEntries(
        draft.nodes
          .filter((node) => node.data.condition)
          .map((node) => [node.id, node.data.condition!]),
      ),
      node_guards: Object.fromEntries(
        draft.nodes
          .filter((node) => node.data.config)
          .map((node) => [node.id, node.data.config?.when ?? null]),
      ),
      edges: draft.edges.map(({ source, target, data }) => ({
        source,
        target,
        condition: data?.condition,
      })),
    },
  };
}

export function newNodeId(label: string, nodes: CanvasNode[]) {
  const base =
    label
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-|-$/g, "")
      .replace(/^[^a-z]*/, "")
      .slice(0, 50) || "node";
  let id = base;
  let index = 2;
  while (nodes.some((node) => node.id === id)) id = `${base}-${index++}`;
  return id;
}
