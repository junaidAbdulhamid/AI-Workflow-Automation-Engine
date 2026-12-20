export type ObjectData = Record<string, unknown>;
export type Condition = ObjectData;
export type ApprovalSpec = {
  reviewers: string[];
  deadline_seconds: number;
  allow_edit: boolean;
  editable_fields?: string[] | null;
  on_rejection: "fail" | "skip";
  on_expiration: "fail" | "skip";
  fields: Record<string, ObjectData>;
};
export type GraphNode = {
  id: string;
  activity?: string;
  version?: number;
  workflow?: {
    name: string;
    version: number;
    execution_timeout_seconds?: number;
    parent_close_policy?: string;
  };
  human_approval?: ApprovalSpec;
  depends_on?: string[];
  join?: "all" | "any";
  when?: Condition;
  input?: ObjectData;
  compensation?: { activity: string; version?: number };
};
export type Definition = {
  nodes?: GraphNode[];
  steps?: GraphNode[];
  inputs?: Record<string, ObjectData> | null;
  output?: string | null;
  max_concurrency?: number;
  failure_policy?: string;
  capabilities?: string[] | null;
};
export type Layout = {
  positions: Record<string, { x: number; y: number }>;
  conditions?: Record<string, Condition>;
  edges?:
    { source: string; target: string; condition?: Condition | null }[] | null;
  node_guards?: Record<string, Condition | null>;
};
export type Workflow = {
  id: string;
  name: string;
  version: number;
  definition: Definition;
  layout?: Layout | null;
  shared: boolean;
  owner: string;
  updated_at: string;
};
export type Schema = {
  type?: string;
  title?: string;
  description?: string;
  default?: unknown;
  enum?: string[];
  properties?: Record<string, Schema>;
  required?: string[];
  anyOf?: Schema[];
  items?: Schema;
};
export type Activity = {
  name: string;
  activity_type: string;
  version: number;
  latest: boolean;
  category: string;
  description: string;
  permissions: string[];
  input_schema: Schema;
  output_schema: Schema;
  role: string;
  mock_only: boolean;
};
export type List<T> = {
  items: T[];
  total: number;
  limit: number;
  offset: number;
};
export type SnapshotNode = {
  id: string;
  kind: string;
  depends_on?: string[];
  input_mapping?: ObjectData;
  when?: Condition;
  step?: { activity: string; activity_version?: number } | null;
  child?: { workflow_name: string; workflow_version: number } | null;
};
export type Execution = {
  execution_id: string;
  workflow_id: string;
  workflow_name: string;
  workflow_version: number;
  status: string;
  kind: string;
  input: ObjectData;
  created_at: string;
  temporal_started_at?: string;
  temporal_closed_at?: string;
  temporal_workflow_id: string;
  definition_snapshot: {
    nodes?: SnapshotNode[];
    steps?: { id: string; activity: string; input_mapping?: ObjectData }[];
  };
};
export type NodeState = {
  node_id: string;
  status: string;
  error?: ObjectData;
  skip_reason?: string;
};
export type NodeSnapshot = {
  nodes: NodeState[] | null;
  source: string;
  compensation?: ObjectData;
};
export type ExecutionSnapshot = {
  execution: Execution;
  nodes: NodeSnapshot | null;
};
export type Inspection = {
  activities: {
    activity_id: string;
    activity_type: string;
    status?: string;
    attempt?: number;
    latency_ms?: number;
  }[];
  budget: {
    limits: ObjectData;
    charged: Record<string, number>;
    active_ms: number;
  } | null;
  truncated: boolean;
};
export type Approval = {
  workflow_name?: string;
  workflow_version?: number;
  execution_id: string;
  node_id: string;
  branch: string;
  owner: string;
  reviewers: string[];
  status: string;
  content_version: string;
  content: ObjectData;
  opened_at: number;
  deadline: number;
  fields: Record<string, ObjectData>;
  allow_edit: boolean;
  editable_fields: string[] | null;
};
