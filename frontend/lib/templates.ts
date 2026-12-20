import type { Definition } from "./contracts";
import research from "../../examples/ai_research_workflow.json";
import rag from "../../examples/conditional_rag_fallback.json";
import parallel from "../../examples/parallel_company_research.json";
import approval from "../../examples/approval_email_workflow.json";
import nested from "../../examples/nested_financial_research.json";

export type Template = {
  id: string;
  title: string;
  description: string;
  name: string;
  definition: Definition;
  prerequisites?: string;
};
const parallelDefinition = structuredClone(parallel.definition) as Definition;
const parallelReport = parallelDefinition.nodes?.find(
  (node) => node.id === "report",
);
if (parallelReport) {
  parallelDefinition.nodes?.push({
    id: "risk_agent",
    activity: "agent.research",
    input: {
      topic: "$input.company",
      questions: [
        "What operational or market risks should the report address?",
      ],
      use_web: false,
      use_rag: true,
      min_sources: 2,
    },
  });
  parallelReport.depends_on?.push("risk_agent");
  parallelReport.input = {
    ...parallelReport.input,
    analysis: "$steps.risk_agent.analysis",
  };
}
const templates: Template[] = [
  {
    id: "research",
    title: "Company research report",
    description:
      "Gather evidence and turn it into a structured company report.",
    name: research.name,
    definition: research.definition as Definition,
  },
  {
    id: "rag",
    title: "RAG with conditional fallback",
    description:
      "Use knowledge-base evidence first and search the web when the answer is incomplete.",
    name: rag.name,
    definition: rag.definition as Definition,
  },
  {
    id: "parallel",
    title: "Parallel research agents",
    description:
      "Run independent research branches and combine their findings.",
    name: parallel.name,
    definition: parallelDefinition,
  },
  {
    id: "approval",
    title: "Human-approved outreach",
    description:
      "Draft a customer email, collect a decision, and deliver through the mock provider.",
    name: approval.name,
    definition: approval.definition as Definition,
  },
  {
    id: "nested",
    title: "Nested financial research",
    description: "Reuse a pinned workflow version as a child execution.",
    name: nested.name,
    definition: nested.definition as Definition,
    prerequisites:
      "Save the child workflow referenced in the node, then select its published version.",
  },
];
export default templates;
