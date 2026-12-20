import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";

const data = JSON.parse(
  await readFile(
    new URL("../../examples/parallel_company_research.json", import.meta.url),
  ),
);
const workflowId = "10000000-0000-0000-0000-000000000001";
const executionId = "20000000-0000-0000-0000-000000000001";
const token = "development-token-for-playwright-only";
const workflow = {
  id: workflowId,
  name: "parallel-company-research",
  version: 1,
  definition: data.definition,
  owner: "owner",
  shared: false,
  updated_at: new Date().toISOString(),
};
let executionStatus = "RUNNING";
let streams = 0;
let approval = {
  execution_id: executionId,
  status: "pending",
  node_id: "review",
  branch: "",
  owner: "owner",
  reviewers: ["owner"],
  deadline: Date.now() / 1000 + 3600,
  content: { body: "Draft for review" },
  content_version: "a".repeat(64),
  allow_edit: true,
  editable_fields: ["body"],
};
const list = (items) => ({ items, total: items.length, offset: 0, limit: 20 });
const execution = () => ({
  execution_id: executionId,
  workflow_id: workflowId,
  workflow_name: workflow.name,
  workflow_version: 1,
  kind: "graph",
  status: executionStatus,
  created_at: workflow.updated_at,
  input: {},
  definition_snapshot: {
    nodes: [
      { id: "first", kind: "activity", step: { activity: "rag.query" } },
      { id: "second", kind: "activity", step: { activity: "rag.query" } },
      { id: "review", kind: "human_approval", depends_on: ["first", "second"] },
    ],
  },
});
const nodes = () => ({
  source: "query",
  nodes: [
    { node_id: "first", status: "COMPLETED" },
    { node_id: "second", status: streams > 1 ? "RETRYING" : "RUNNING" },
    { node_id: "review", status: "WAITING_APPROVAL" },
  ],
});
const server = createServer(async (req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  const json = (body, status = 200) => {
    res.writeHead(status, { "Content-Type": "application/json" });
    res.end(JSON.stringify(body));
  };
  if (path === "/health") return json({ ok: true });
  if (req.headers.authorization !== `Bearer ${token}`)
    return json({ message: "Denied" }, 401);
  const post = req.method === "POST";
  let body;
  if (post) {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    body = chunks.length ? JSON.parse(Buffer.concat(chunks)) : {};
  }
  if (path === "/identity") return json({ identity: "owner" });
  if (path === "/activities")
    return json({
      items: [
        {
          name: "llm.summarize",
          version: 1,
          role: "step",
          category: "llm",
          latest: true,
          description: "Summarize text",
          input_schema: {
            properties: { text: { type: "string", title: "Text" } },
            required: ["text"],
          },
          output_schema: { properties: { summary: { type: "string" } } },
        },
      ],
    });
  if (path === "/workflows/validate")
    return !body.definition.nodes?.length
      ? json(
          {
            error: {
              message: "Workflow definition invalid",
              details: [{ loc: "nodes", message: "Add one or more nodes" }],
            },
          },
          422,
        )
      : json({ valid: true });
  if (path === "/workflows" && post) {
    Object.assign(workflow, body, { id: randomUUID() });
    return json(workflow, 201);
  }
  if (path === "/workflows") return json(list([workflow]));
  if (path.startsWith("/workflows/")) return json(workflow);
  if (path === "/executions/usage")
    return json({ budgeted_executions: 0, charged: {} });
  if (path === "/executions") return json(list([execution()]));
  if (path === `/executions/${executionId}/events`) {
    streams++;
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write(
      `retry: 50\n\nid: test:${streams}\nevent: snapshot\ndata: ${JSON.stringify({ execution: execution(), nodes: nodes() })}\n\n`,
    );
    if (streams === 1)
      setTimeout(() => {
        res.end();
      }, 1300);
    res.on("close", () => res.end());
    return;
  }
  if (path === `/executions/${executionId}/cancel`) {
    executionStatus = "CANCELED";
    res.writeHead(202);
    return res.end();
  }
  if (path.endsWith("/nodes")) return json(nodes());
  if (path.endsWith("/result"))
    return json({ finished: true, result: { steps: [], output: {} } });
  if (path.endsWith("/inspection"))
    return json({
      activities: [
        {
          activity_id: "first",
          attempt: 2,
          latency_ms: 100,
          input: { question: "Sample question" },
          output: { answer: "Recorded result" },
        },
      ],
      budget: null,
    });
  if (path === `/executions/${executionId}`) return json(execution());
  if (path === "/approvals")
    return json(approval.status === "pending" ? [approval] : []);
  if (path.endsWith("/decision")) {
    if (body.content_version !== approval.content_version)
      return json({ error: { message: "Approval changed" } }, 409);
    if (body.request_id && approval.status === "pending")
      approval = { ...approval, status: body.decision };
    return json(approval);
  }
  if (path.endsWith("/approvals/review")) return json(approval);
  return json({ message: "Unknown endpoint" }, 404);
});
server.listen(8100, "127.0.0.1");
