import { describe, expect, it } from "vitest";
import { deserialize, serialize } from "../lib/graph";
import { acceptEvent } from "../components/execution";
import templates from "../lib/templates";

describe("workflow graph", () => {
  it.each(templates)(
    "preserves executable configuration for $id",
    (template) => {
      const draft = deserialize(template.name, template.definition);
      expect(serialize(draft).definition).toEqual(template.definition);
    },
  );

  it("round trips a condition node and edge without mixing editor metadata into the executable DAG", () => {
    const draft = deserialize("conditional", {
      nodes: [
        {
          id: "first",
          activity: "rag.query",
          input: { question: "$input.question" },
        },
        {
          id: "summarize",
          activity: "llm.summarize",
          input: { text: "$steps.first.answer" },
        },
      ],
    });
    const predicate = { ref: "$steps.first.abstained", op: "eq", value: false };
    draft.nodes.push({
      id: "guard",
      type: "workflow",
      position: { x: 19, y: 22 },
      data: { condition: predicate },
    });
    draft.edges = [
      { id: "a", source: "first", target: "guard" },
      { id: "b", source: "guard", target: "summarize" },
    ];
    const document = serialize(draft);
    expect(document.definition.nodes?.map((node) => node.id)).toEqual([
      "first",
      "summarize",
    ]);
    expect(document.definition.nodes?.[1]).toMatchObject({
      when: predicate,
      depends_on: ["first"],
    });
    const restored = deserialize(
      draft.name,
      document.definition,
      document.layout,
    );
    expect(
      restored.nodes.find((node) => node.id === "guard")?.position,
    ).toEqual({ x: 19, y: 22 });
    expect(serialize(restored)).toEqual(document);
  });

  it("rejects lossy conditional connections across an any-dependency join", () => {
    const draft = deserialize("parallel", {
      nodes: [
        { id: "a", activity: "rag.query" },
        { id: "b", activity: "rag.query" },
        { id: "c", activity: "rag.query", depends_on: ["a", "b"], join: "any" },
      ],
    });
    draft.edges[0].data = {
      condition: { ref: "$input.enabled", op: "exists" },
    };
    expect(() => serialize(draft)).toThrow("all-dependencies join");
  });

  it("accepts new generations and discards duplicate or out-of-order snapshots", () => {
    expect(acceptEvent("one:4", "one:3")).toBe(false);
    expect(acceptEvent("one:4", "one:4")).toBe(false);
    expect(acceptEvent("one:4", "one:5")).toBe(true);
    expect(acceptEvent("one:4", "two:1")).toBe(true);
    expect(acceptEvent("", "malformed")).toBe(false);
  });
});
