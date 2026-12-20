"use client";

import {
  QueryClient,
  QueryClientProvider,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import {
  Activity as ActivityIcon,
  ArrowRight,
  ArrowUpRight,
  Boxes,
  CircleHelp,
  Command,
  GitBranch,
  LayoutDashboard,
  ListChecks,
  LogOut,
  Plus,
  RefreshCw,
  Search,
  Settings,
  ShieldCheck,
  Workflow as FlowIcon,
  X,
} from "lucide-react";
import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useState, type FormEvent, type ReactNode } from "react";
import {
  Bar,
  BarChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { api, call, terminal } from "../lib/api";
import type { Approval, Execution, List, Workflow } from "../lib/contracts";
import templates from "../lib/templates";
import nested from "../../examples/nested_financial_research.json";
import { Builder } from "./builder";
import { ExecutionDetail } from "./execution";
import {
  Busy,
  dateText,
  Empty,
  ErrorNote,
  Heading,
  JsonView,
  parseObject,
  Status,
} from "./ui";

const navigation = [
  ["/", "Overview", LayoutDashboard],
  ["/workflows", "Workflows", FlowIcon],
  ["/executions", "Executions", ActivityIcon],
  ["/approvals", "Approvals", ShieldCheck],
  ["/templates", "Templates", Boxes],
  ["/settings", "Settings", Settings],
] as const;

export function Console({
  route,
  query,
}: {
  route: string[];
  query: Record<string, string | string[] | undefined>;
}) {
  const [client] = useState(
    () =>
      new QueryClient({
        defaultOptions: { queries: { retry: false, staleTime: 5000 } },
      }),
  );
  return (
    <QueryClientProvider client={client}>
      <Workspace route={route} query={query} />
    </QueryClientProvider>
  );
}

function Workspace({
  route,
  query,
}: {
  route: string[];
  query: Record<string, string | string[] | undefined>;
}) {
  const pathname = usePathname();
  const cache = useQueryClient();
  const session = useQuery({
    queryKey: ["session"],
    queryFn: () => call<{ identity: string }>("/api/session"),
  });
  const mutation = useMutation({
    mutationFn: () => call("/api/session", "DELETE"),
    onSuccess: () => {
      cache.removeQueries({
        predicate: (query) => query.queryKey[0] !== "session",
      });
      cache.setQueryData(["session"], null);
      void session.refetch();
    },
  });
  const current =
    navigation.find(([path]) => path === `/${route[0] ?? ""}`)?.[1] ??
    "Overview";
  const owner = session.data?.identity;
  let page: ReactNode;
  if (current === "Templates") page = <Templates owner={owner} />;
  else if (current === "Settings")
    page = (
      <>
        <Heading
          label="WORKSPACE"
          title="Settings"
          description="Manage access to your local workflow engine."
        />
        <SignIn identity={owner} />
      </>
    );
  else if (session.isPending) page = <Busy />;
  else if (!owner)
    page = (
      <>
        <Heading
          label="WORKSPACE / OPERATIONS"
          title={current === "Overview" ? "Overview" : current}
          description="Monitor workflows, review decisions, and manage executions."
        />
        <SignIn />
      </>
    );
  else if (current === "Workflows" && route[1] === "new")
    page = (
      <Builder
        template={String(query.template ?? "")}
        childVersion={Number(query.childVersion) || undefined}
      />
    );
  else if (current === "Workflows" && route[1] && route[2] === "edit")
    page = <Builder id={route[1]} duplicate={query.duplicate === "true"} />;
  else if (current === "Workflows" && route[1])
    page = <WorkflowDetail id={route[1]} />;
  else if (current === "Workflows") page = <Workflows />;
  else if (current === "Executions" && route[1])
    page = <ExecutionDetail id={route[1]} />;
  else if (current === "Executions") page = <Executions />;
  else if (current === "Approvals") page = <Approvals />;
  else page = <Overview />;
  return (
    <div className="shell">
      <aside className="sidebar">
        <Link className="brand" href="/">
          <span className="brand-icon">
            <Command size={22} />
          </span>
          <span>
            Workflow<span className="brand-sub">Engine</span>
          </span>
        </Link>
        <div className="workspace-label">WORKSPACE</div>
        <nav>
          {navigation.map(([href, label, Icon]) => {
            const active =
              href === "/" ? pathname === "/" : pathname.startsWith(href);
            return (
              <Link
                key={href}
                href={href}
                aria-label={label}
                aria-current={active ? "page" : undefined}
                className={active ? "nav-active" : ""}
              >
                <Icon size={17} />
                <span>{label}</span>
                {active && <i />}
              </Link>
            );
          })}
        </nav>
        <div className="sidebar-bottom">
          <Link href="/settings">
            <CircleHelp size={16} /> Local access
          </Link>
          <div className="profile">
            <span className="avatar">
              {owner?.slice(0, 2).toUpperCase() ?? "WE"}
            </span>
            <div>
              <strong>{owner ?? "Local workspace"}</strong>
              <small>{owner ? "Development session" : "Signed out"}</small>
            </div>
            {owner && (
              <button
                aria-label="Sign out"
                title="Sign out"
                onClick={() => mutation.mutate()}
              >
                <LogOut size={16} />
              </button>
            )}
          </div>
        </div>
      </aside>
      <div className="workspace">
        <div className="topbar">
          <div>
            Workspace <span>/</span> <strong>{current}</strong>
          </div>
          <div className="environment">
            <i /> Local environment
          </div>
        </div>
        <main className="page" key={owner ?? "anonymous"}>
          {page}
        </main>
      </div>
    </div>
  );
}

function SignIn({ identity }: { identity?: string }) {
  const [token, setToken] = useState("");
  const client = useQueryClient();
  const signIn = useMutation({
    mutationFn: () =>
      call<{ identity: string }>("/api/session", "POST", { token }),
    onSuccess: (data) => {
      setToken("");
      client.removeQueries({
        predicate: (query) => query.queryKey[0] !== "session",
      });
      client.setQueryData(["session"], data);
    },
  });
  if (identity)
    return (
      <div className="panel settings-panel">
        <ShieldCheck size={23} />
        <h2>Connected as {identity}</h2>
        <p>
          Access follows the development identity configured by your FastAPI
          server.
        </p>
      </div>
    );
  return (
    <div className="signin-grid">
      <section className="panel sign-in">
        <div className="feature-icon">
          <ShieldCheck size={23} />
        </div>
        <h2>Connect to your engine</h2>
        <p>
          Enter a development bearer token from your local FastAPI
          configuration.
        </p>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            signIn.mutate();
          }}
        >
          <label className="field">
            Development token
            <input
              type="password"
              name="token"
              autoComplete="off"
              placeholder="Paste your access token"
              value={token}
              onChange={(e) => setToken(e.target.value)}
              required
            />
          </label>
          <ErrorNote error={signIn.error} />
          <button className="button primary" disabled={signIn.isPending}>
            {signIn.isPending ? "Connecting…" : "Connect workspace"}
            <ArrowRight size={16} />
          </button>
        </form>
      </section>
      <section className="panel access-panel">
        <div className="eyebrow">GET STARTED</div>
        <h2>Browse workflow templates</h2>
        <p>
          Start with a research workflow, conditional RAG, or an approval-gated
          email.
        </p>
        <Link className="button secondary" href="/templates">
          Explore templates <ArrowUpRight size={16} />
        </Link>
      </section>
    </div>
  );
}

function Overview() {
  const runs = useQuery({
    queryKey: ["overview-runs"],
    queryFn: () => api<List<Execution>>("/executions?limit=20"),
    refetchInterval: 12000,
  });
  const workflows = useQuery({
    queryKey: ["workflow-total"],
    queryFn: () => api<List<Workflow>>("/workflows?limit=1"),
  });
  const approvals = useQuery({
    queryKey: ["approval-overview"],
    queryFn: () => api<Approval[]>("/approvals?limit=50"),
    refetchInterval: 15000,
  });
  const usage = useQuery({
    queryKey: ["usage"],
    queryFn: () =>
      api<{
        budgeted_executions: number;
        charged: Record<string, number | null>;
      }>("/executions/usage"),
    refetchInterval: 15000,
  });
  const recent = runs.data?.items ?? [];
  const counts: Record<string, number> = {};
  for (const run of recent) counts[run.status] = (counts[run.status] ?? 0) + 1;
  return (
    <>
      <Heading
        label="WORKSPACE / OPERATIONS"
        title="Overview"
        description="Track workflow activity and follow runs that need your attention."
      >
        <Link className="button primary" href="/workflows/new">
          <Plus size={17} /> New workflow
        </Link>
      </Heading>
      <ErrorNote error={runs.error ?? workflows.error ?? approvals.error} />
      <div className="metrics">
        <Metric
          label="Workflow versions"
          value={workflows.data?.total}
          icon={<FlowIcon size={18} />}
        />
        <Metric
          label="Executions"
          value={runs.data?.total}
          icon={<ActivityIcon size={18} />}
        />
        <Metric
          label="Active in recent runs"
          value={
            runs.data
              ? recent.filter((run) =>
                  ["RUNNING", "PENDING_START"].includes(run.status),
                ).length
              : undefined
          }
          icon={<GitBranch size={18} />}
        />
        <Metric
          label="Pending approvals (latest 50)"
          value={approvals.data?.length}
          icon={<ShieldCheck size={18} />}
        />
      </div>
      <div className="overview-grid">
        <section className="panel">
          <div className="section-head">
            <div>
              <h2>Recent executions</h2>
              <p>Latest runs visible to your account.</p>
            </div>
            <Link href="/executions">
              View history <ArrowUpRight size={15} />
            </Link>
          </div>
          {runs.isPending ? (
            <Busy />
          ) : (
            <ExecutionTable items={recent.slice(0, 7)} />
          )}
        </section>
        <section className="panel">
          <div className="section-head">
            <div>
              <h2>Run status</h2>
              <p>
                {runs.isPending
                  ? "Loading execution states"
                  : `Latest ${recent.length} executions`}
              </p>
            </div>
          </div>
          {recent.length ? (
            <div className="chart">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart
                  data={Object.entries(counts).map(([status, count]) => ({
                    status: status.toLowerCase().replaceAll("_", " "),
                    count,
                  }))}
                >
                  <XAxis
                    dataKey="status"
                    tickLine={false}
                    axisLine={false}
                    fontSize={11}
                  />
                  <YAxis
                    allowDecimals={false}
                    width={26}
                    tickLine={false}
                    axisLine={false}
                  />
                  <Tooltip />
                  <Bar dataKey="count" fill="#147e70" radius={[5, 5, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          ) : (
            <Empty title="No execution data" />
          )}
        </section>
      </div>
      <section className="panel">
        <div className="section-head">
          <div>
            <h2>Resource usage</h2>
            <p>Recorded charges from budgeted executions.</p>
          </div>
        </div>
        <ErrorNote error={usage.error} />
        {usage.isPending ? (
          <Busy />
        ) : usage.data?.budgeted_executions ? (
          <div className="usage">
            <Metric
              label="LLM tokens charged"
              value={usage.data.charged.llm_tokens ?? undefined}
              icon={<ActivityIcon size={16} />}
            />
            <Metric
              label="Estimated cost (USD micros)"
              value={usage.data.charged.estimated_cost_micros ?? undefined}
              icon={<ActivityIcon size={16} />}
            />
            <Metric
              label="Tool calls charged"
              value={usage.data.charged.tool_calls ?? undefined}
              icon={<GitBranch size={16} />}
            />
          </div>
        ) : (
          <Empty title="No budgeted execution usage" />
        )}
      </section>
      <section className="panel">
        <div className="section-head">
          <div>
            <h2>Pending approvals</h2>
            <p>Decisions assigned to your account.</p>
          </div>
          <Link href="/approvals">
            Open inbox <ArrowUpRight size={15} />
          </Link>
        </div>
        {approvals.isPending ? (
          <Busy />
        ) : approvals.data?.length ? (
          approvals.data.slice(0, 3).map((item) => (
            <Link
              className="approval-preview"
              key={approvalKey(item)}
              href="/approvals"
            >
              <ShieldCheck size={17} />
              <strong>{item.node_id}</strong>
              <span>Due {dateText(item.deadline)}</span>
              <ArrowRight size={16} />
            </Link>
          ))
        ) : (
          <Empty title="Inbox is clear" />
        )}
      </section>
    </>
  );
}

function Metric({
  label,
  value,
  icon,
}: {
  label: string;
  value?: number;
  icon: ReactNode;
}) {
  return (
    <div className="metric">
      <div>
        {label}
        <span>{icon}</span>
      </div>
      <strong>{value ?? "—"}</strong>
    </div>
  );
}

function Pager({
  offset,
  total,
  page,
  set,
}: {
  offset: number;
  total: number;
  page: number;
  set: (offset: number) => void;
}) {
  if (total <= page && !offset) return null;
  return (
    <div className="pager">
      <button
        className="button secondary"
        disabled={!offset}
        onClick={() => set(Math.max(offset - page, 0))}
      >
        Previous
      </button>
      <span>
        {offset + 1}–{Math.min(offset + page, total)} of {total}
      </span>
      <button
        className="button secondary"
        disabled={offset + page >= total}
        onClick={() => set(offset + page)}
      >
        Next
      </button>
    </div>
  );
}

function Workflows() {
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const items = useQuery({
    queryKey: ["workflows", search, offset],
    queryFn: () =>
      api<List<Workflow>>(
        `/workflows?limit=20&offset=${offset}&search=${encodeURIComponent(search)}`,
      ),
  });
  return (
    <>
      <Heading
        label="WORKSPACE"
        title="Workflows"
        description="Browse and publish versioned workflow definitions."
      >
        <Link className="button primary" href="/workflows/new">
          <Plus size={17} /> New workflow
        </Link>
      </Heading>
      <div className="list-tools">
        <label className="search">
          <Search size={16} />
          <input
            placeholder="Search workflows…"
            value={search}
            onChange={(e) => {
              setSearch(e.target.value);
              setOffset(0);
            }}
          />
        </label>
        <Link className="button secondary" href="/templates">
          Browse templates
        </Link>
      </div>
      <ErrorNote error={items.error} />
      <section className="panel">
        {items.isPending ? (
          <Busy />
        ) : !items.data?.items.length ? (
          <Empty
            title={search ? "No matching workflows" : "No workflows yet"}
            icon="boxes"
          />
        ) : (
          <>
            <div className="table-scroll">
              <table>
                <thead>
                  <tr>
                    <th>Workflow</th>
                    <th>Version</th>
                    <th>Owner</th>
                    <th>Updated</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {items.data.items.map((item) => (
                    <tr key={item.id}>
                      <td>
                        <Link href={`/workflows/${item.id}`}>{item.name}</Link>
                      </td>
                      <td>v{item.version}</td>
                      <td>{item.owner}</td>
                      <td>{dateText(item.updated_at)}</td>
                      <td>
                        <Link
                          aria-label={`Open ${item.name}`}
                          href={`/workflows/${item.id}`}
                        >
                          <ArrowUpRight size={16} />
                        </Link>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <Pager
              offset={offset}
              total={items.data.total}
              page={20}
              set={setOffset}
            />
          </>
        )}
      </section>
    </>
  );
}

function WorkflowDetail({ id }: { id: string }) {
  const router = useRouter();
  const workflow = useQuery({
    queryKey: ["workflow", id],
    queryFn: () => api<Workflow>(`/workflows/${id}`),
  });
  const [input, setInput] = useState<string>();
  const [budget, setBudget] = useState("{}");
  const [request, setRequest] = useState<{ key: string; body: string }>();
  const run = useMutation({
    mutationFn: (text: string) => {
      const body = { input: parseObject(text), budget: parseObject(budget) };
      const signature = JSON.stringify(body);
      const key =
        request?.body === signature ? request.key : crypto.randomUUID();
      setRequest({ key, body: signature });
      return api<Execution>(`/workflows/${id}/execute`, "POST", body, {
        "Idempotency-Key": key,
      });
    },
    onSuccess: (result) => router.push(`/executions/${result.execution_id}`),
  });
  if (workflow.error) return <ErrorNote error={workflow.error} />;
  if (!workflow.data) return <Busy />;
  const record = workflow.data;
  const initial = Object.fromEntries(
    Object.entries(record.definition.inputs ?? {})
      .filter(([, field]) => field.required !== false)
      .map(([key, field]) => [
        key,
        field.type === "boolean"
          ? false
          : field.type === "number" || field.type === "integer"
            ? 0
            : field.type === "string_list"
              ? []
              : "",
      ]),
  );
  const value = input ?? JSON.stringify(initial, null, 2);
  return (
    <>
      <Heading
        label={`WORKFLOWS / VERSION ${record.version}`}
        title={record.name}
        description="Inspect this version or start a new execution."
      >
        <Link
          className="button secondary"
          href={`/workflows/${id}/edit?duplicate=true`}
        >
          Duplicate
        </Link>
        <Link className="button primary" href={`/workflows/${id}/edit`}>
          Edit workflow
        </Link>
      </Heading>
      <div className="detail-grid">
        <section className="panel pad">
          <h2>Run workflow</h2>
          <form
            onSubmit={(e) => {
              e.preventDefault();
              run.mutate(value);
            }}
          >
            <label className="field">
              Execution input
              <textarea
                value={value}
                onChange={(e) => setInput(e.target.value)}
              />
            </label>
            <details>
              <summary>Execution budget</summary>
              <label className="field">
                Budget limits
                <textarea
                  value={budget}
                  onChange={(e) => setBudget(e.target.value)}
                  placeholder='{"active_seconds": 30}'
                />
              </label>
            </details>
            <ErrorNote error={run.error} />
            <button className="button primary" disabled={run.isPending}>
              Start execution <ArrowRight size={16} />
            </button>
          </form>
        </section>
        <section className="panel pad">
          <h2>Executable definition</h2>
          <JsonView value={record.definition} />
        </section>
      </div>
    </>
  );
}

function ExecutionTable({ items }: { items: Execution[] }) {
  if (!items.length) return <Empty title="No executions to display" />;
  return (
    <div className="table-scroll">
      <table>
        <thead>
          <tr>
            <th>Workflow</th>
            <th>Status</th>
            <th>Created</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {items.map((item) => (
            <tr key={item.execution_id}>
              <td>
                <Link href={`/executions/${item.execution_id}`}>
                  {item.workflow_name}
                </Link>
                <small>
                  v{item.workflow_version} · {item.execution_id.slice(0, 8)}
                </small>
              </td>
              <td>
                <Status value={item.status} />
              </td>
              <td>{dateText(item.created_at)}</td>
              <td>
                <Link
                  aria-label="Open execution"
                  href={`/executions/${item.execution_id}`}
                >
                  <ArrowUpRight size={16} />
                </Link>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Executions() {
  const [filter, setFilter] = useState("all");
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const runs = useQuery({
    queryKey: ["executions", offset],
    queryFn: () =>
      api<List<Execution>>(`/executions?limit=25&offset=${offset}`),
    refetchInterval: 10000,
  });
  const items = (runs.data?.items ?? []).filter(
    (run) =>
      (filter === "all" ||
        (filter === "active"
          ? !terminal(run.status)
          : run.status === filter)) &&
      `${run.workflow_name} ${run.execution_id}`
        .toLowerCase()
        .includes(search.toLowerCase()),
  );
  return (
    <>
      <Heading
        label="WORKSPACE"
        title="Executions"
        description="Inspect active runs and browse execution history."
      />
      <div className="list-tools">
        <label className="search">
          <Search size={16} />
          <input
            placeholder="Filter this page…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </label>
        <select
          aria-label="Execution status"
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        >
          {[
            ["all", "All statuses"],
            ["active", "Active"],
            ["COMPLETED", "Completed"],
            ["FAILED", "Failed"],
            ["CANCELED", "Cancelled"],
          ].map(([key, title]) => (
            <option key={key} value={key}>
              {title}
            </option>
          ))}
        </select>
        <button className="button secondary" onClick={() => runs.refetch()}>
          <RefreshCw size={15} /> Refresh
        </button>
      </div>
      <ErrorNote error={runs.error} />
      <section className="panel">
        {runs.isPending ? <Busy /> : <ExecutionTable items={items} />}
        <Pager
          offset={offset}
          total={runs.data?.total ?? 0}
          page={25}
          set={setOffset}
        />
      </section>
    </>
  );
}

function Templates({ owner }: { owner?: string }) {
  const router = useRouter();
  const child = useMutation({
    mutationFn: () => api<Workflow>("/workflows", "POST", nested.children[0]),
    onSuccess: (workflow) =>
      router.push(
        `/workflows/new?template=nested&childVersion=${workflow.version}`,
      ),
  });
  return (
    <>
      <Heading
        label="WORKSPACE"
        title="Templates"
        description="Start from a workflow you can configure and validate before publishing."
      />
      <ErrorNote error={child.error} />
      <div className="template-grid">
        {templates.map((template) => (
          <section className="panel template" key={template.id}>
            <div className="feature-icon">
              {template.id === "approval" ? (
                <ShieldCheck size={21} />
              ) : (
                <FlowIcon size={21} />
              )}
            </div>
            <h2>{template.title}</h2>
            <p>{template.description}</p>
            {template.prerequisites && <small>{template.prerequisites}</small>}
            {owner ? (
              template.id === "nested" ? (
                <button
                  className="button secondary"
                  disabled={child.isPending}
                  onClick={() => child.mutate()}
                >
                  Publish example child and open <ArrowRight size={15} />
                </button>
              ) : (
                <Link
                  className="button secondary"
                  href={`/workflows/new?template=${template.id}`}
                >
                  Use template <ArrowRight size={15} />
                </Link>
              )
            ) : (
              <Link className="button secondary" href="/settings">
                Connect to use <ArrowRight size={15} />
              </Link>
            )}
          </section>
        ))}
      </div>
    </>
  );
}

const approvalKey = (a: Approval) =>
  `${a.execution_id}:${a.branch}:${a.node_id}`;
function Approvals() {
  const [selected, setSelected] = useState<Approval>();
  const [offset, setOffset] = useState(0);
  const inbox = useQuery({
    queryKey: ["approvals", offset],
    queryFn: () => api<Approval[]>(`/approvals?limit=20&offset=${offset}`),
    refetchInterval: 7000,
  });
  return (
    <>
      <Heading
        label="WORKSPACE / REVIEW"
        title="Approvals"
        description="Review generated content before a workflow continues."
      />
      <ErrorNote error={inbox.error} />
      <div className="detail-grid">
        <section className="panel">
          <div className="section-head">
            <div>
              <h2>Pending requests</h2>
              <p>Approvals assigned to you</p>
            </div>
            <button
              className="button secondary"
              onClick={() => inbox.refetch()}
            >
              <RefreshCw size={15} /> Refresh
            </button>
          </div>
          {inbox.isPending ? (
            <Busy />
          ) : !inbox.data?.length ? (
            <Empty title="No pending approvals" />
          ) : (
            inbox.data.map((item) => (
              <button
                className={`approval-row ${selected && approvalKey(item) === approvalKey(selected) ? "selected" : ""}`}
                key={approvalKey(item)}
                onClick={() => setSelected(item)}
              >
                <span className="feature-icon">
                  <ListChecks size={17} />
                </span>
                <span>
                  <strong>{item.node_id}</strong>
                  <small>
                    {item.branch || "Root workflow"} ·{" "}
                    {item.execution_id.slice(0, 8)}
                  </small>
                </span>
                <span>Due {dateText(item.deadline)}</span>
              </button>
            ))
          )}
          {(offset > 0 || inbox.data?.length === 20) && (
            <div className="pager">
              <button
                className="button secondary"
                disabled={!offset}
                onClick={() => setOffset(offset - 20)}
              >
                Previous
              </button>
              <button
                className="button secondary"
                disabled={inbox.data?.length !== 20}
                onClick={() => setOffset(offset + 20)}
              >
                Next
              </button>
            </div>
          )}
        </section>
        {selected ? (
          <ApprovalDetail
            key={approvalKey(selected)}
            approval={selected}
            onClose={() => setSelected(undefined)}
            onResolved={() => inbox.refetch()}
          />
        ) : (
          <section className="panel">
            <Empty title="Select an approval">
              Review content, make edits where permitted, and submit a decision.
            </Empty>
          </section>
        )}
      </div>
    </>
  );
}

function ApprovalDetail({
  approval,
  onClose,
  onResolved,
}: {
  approval: Approval;
  onClose: () => void;
  onResolved: () => void;
}) {
  const path = `/executions/${approval.execution_id}/approvals/${approval.node_id}`;
  const query = approval.branch
    ? `?branch=${encodeURIComponent(approval.branch)}`
    : "";
  const state = useQuery({
    queryKey: ["approval", approvalKey(approval)],
    queryFn: () => api<Approval>(path + query),
    initialData: approval,
    refetchInterval: 7000,
  });
  const [text, setText] = useState<string>();
  const [confirmed, setConfirmed] = useState<Approval>();
  const [attempt, setAttempt] = useState<{ key: string; body: string }>();
  const decision = useMutation({
    mutationFn: (status: "approved" | "rejected") => {
      const body = {
        decision: status,
        content_version: state.data.content_version,
        ...(status === "approved" && text !== undefined
          ? { edited_output: parseObject(text) }
          : {}),
      };
      const signature = JSON.stringify(body);
      const key =
        attempt?.body === signature ? attempt.key : crypto.randomUUID();
      setAttempt({ key, body: signature });
      return api<Approval>(path + "/decision" + query, "POST", {
        ...body,
        request_id: key,
      });
    },
    onSuccess: (result) => {
      setConfirmed(result);
      void onResolved();
    },
    onError: () => {
      void state.refetch();
      void onResolved();
    },
  });
  const current = confirmed ?? state.data;
  return (
    <section className="panel pad approval-detail">
      <div className="section-head plain">
        <div>
          <h2>{current.node_id}</h2>
          {current.workflow_name && (
            <p>
              {current.workflow_name} · v{current.workflow_version}
            </p>
          )}
          <p>
            Due {dateText(current.deadline)} · Requested by {current.owner}
          </p>
        </div>
        <button aria-label="Close approval" onClick={onClose}>
          <X size={18} />
        </button>
      </div>
      <Status value={current.status} />
      <ErrorNote error={state.error ?? decision.error} />
      <h3>Content for review</h3>
      {current.allow_edit && current.status === "pending" ? (
        <>
          <small>
            Editable fields:{" "}
            {current.editable_fields?.join(", ") || "all declared fields"}
          </small>
          <textarea
            aria-label="Edited approval content"
            value={text ?? JSON.stringify(current.content, null, 2)}
            onChange={(e) => setText(e.target.value)}
          />
        </>
      ) : (
        <JsonView value={current.content} />
      )}
      <p className="muted">
        Content version <code>{current.content_version.slice(0, 14)}</code>
      </p>
      {current.status === "pending" && (
        <div className="actions">
          <button
            className="button secondary"
            disabled={decision.isPending || !!state.error}
            onClick={() => decision.mutate("rejected")}
          >
            Reject
          </button>
          <button
            className="button primary"
            disabled={decision.isPending || !!state.error}
            onClick={() => decision.mutate("approved")}
          >
            <ShieldCheck size={16} /> Approve
          </button>
        </div>
      )}
    </section>
  );
}
