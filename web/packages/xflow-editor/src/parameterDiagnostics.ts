import type { NodeFormHost } from "./panels/inspector";
import type { NodeTypesResponse, ParamIssue, WorkflowDef } from "@xflow/core";
import type { WorkflowDiagnostic } from "./panels/diagnostics";
import { externalIssuesByNode, nodeHasTemplate, portsForNode } from "./node-form";
import { formSchemaForNode, nodeKey, nodeName } from "./panels/workflowOps";

/**
 * Per-node issue counts of the node forms, for the save button and enforce
 * blocking. `diagnostics` holds the very rows those counts are taken from
 * (WB-13), so the drawer and the button can never disagree about the set.
 */
export interface FormIssueSummary {
  errors: number;
  warnings: number;
  nodes: string[];
  diagnostics: WorkflowDiagnostic[];
  /** Per node, the missing required fields a pristine node does not count yet. */
  pending: { node: string; count: number }[];
}

/** Check types a pristine node keeps quiet until the user touches it (D-4). */
export const REQUIRED_CHECKS: readonly string[] = ["required"];
export const NO_PRISTINE_NODES: ReadonlySet<string> = new Set();

/**
 * One pass over every node's compiled form (Doc C §1 rule 3, WB-13): the
 * counts and the diagnostics rows are produced together, never by filtering a
 * separately computed set. `pristine` demotes a node's missing required fields
 * to the 待填 count instead of errors; passing an empty set is the settled pass
 * the save / publish path uses.
 */
export function summarizeFormIssues(
  workflow: WorkflowDef,
  nodeTypes: NodeTypesResponse | undefined,
  formHost: NodeFormHost,
  pristine: ReadonlySet<string>
): FormIssueSummary {
  const diagnostics: WorkflowDiagnostic[] = [];
  const summary: FormIssueSummary = { errors: 0, warnings: 0, nodes: [], diagnostics, pending: [] };
  if (!nodeTypes) return summary;
  const credentials = Object.keys(workflow.credentials ?? {});
  (workflow.nodes ?? []).forEach((node, index) => {
    const schema = formSchemaForNode(nodeTypes, node);
    if (!schema) return;
    const issues = formHost.compiler.issues(
      schema,
      node,
      { hasTemplate: nodeHasTemplate(workflow, node), parameters: node.parameters, schemasLoaded: true },
      { ports: portsForNode(schema, node), credentials }
    );
    if (issues.length === 0) return;
    const name = nodeName(node, index);
    const isPristine = pristine.has(nodeKey(node, index));
    let errors = 0;
    // One count per field: an expression wrapper can report the same missing
    // value through more than one frame.
    const pendingPaths = new Set<string>();
    for (const issue of issues) {
      if (isPristine && issue.severity === "error" && issue.check === "required") {
        pendingPaths.add(issue.path ?? "");
        continue;
      }
      const status = issue.severity === "warning" ? "warn" : "error";
      if (status === "error") errors += 1;
      else summary.warnings += 1;
      diagnostics.push({
        status,
        area: "parameters",
        message: issue.message,
        nodeName: name,
        ...(issue.path ? { path: issue.path } : {}),
        source: "local"
      });
    }
    if (pendingPaths.size > 0) summary.pending.push({ node: name, count: pendingPaths.size });
    if (errors > 0) {
      summary.errors += errors;
      summary.nodes.push(name);
    }
  });
  return summary;
}

/**
 * param_issues (Doc C §1 rule 3) as diagnostics rows: one per issue, on the
 * parent node, with the same pointer externalIssuesByNode places it on — so
 * the panel can offer 定位字段 next to every locatable finding.
 */
function paramIssueDiagnostics(issues: readonly ParamIssue[] | undefined): WorkflowDiagnostic[] {
  const rows: WorkflowDiagnostic[] = [];
  for (const [node, byPath] of externalIssuesByNode(issues)) {
    for (const [path, list] of Object.entries(byPath)) {
      for (const issue of list) {
        rows.push({
          status: issue.severity === "warning" ? "warn" : "error",
          area: "parameters",
          message: issue.message,
          nodeName: node,
          path
        });
      }
    }
  }
  return rows;
}

/** Every identity a diagnostics row may name a node by → the editor's own nodeName. */
function nodeIdentityIndex(workflow: WorkflowDef): Map<string, string> {
  const identities = new Map<string, string>();
  (workflow.nodes ?? []).forEach((node, index) => {
    const name = nodeName(node, index);
    identities.set(name, name);
    if (node.id) identities.set(node.id, name);
    if (node.name) identities.set(node.name, name);
  });
  return identities;
}

/** A parameter finding's identity: same node, same JSON Pointer, same severity. */
function parameterDiagnosticKey(row: WorkflowDiagnostic, identities: ReadonlyMap<string, string>): string {
  const node = row.nodeName ? identities.get(row.nodeName) ?? row.nodeName : "";
  return `${node}\u0000${row.path ?? ""}\u0000${row.status}`;
}

/**
 * WB-13: the live node forms and the backend's `param_issues` both report into
 * the 参数 area. A server row that repeats a local finding (same node, pointer
 * and severity) is dropped: the local row describes the draft on screen, while
 * `param_issues` describes the last save attempt and is cleared by the next
 * one. Server-only rows stay and are marked as such in the drawer.
 */
export function mergeParameterDiagnostics(
  local: readonly WorkflowDiagnostic[],
  issues: readonly ParamIssue[] | undefined,
  workflow: WorkflowDef
): WorkflowDiagnostic[] {
  const rows = [...local];
  if (!issues?.length) return rows;
  const identities = nodeIdentityIndex(workflow);
  const seen = new Set(local.map((row) => parameterDiagnosticKey(row, identities)));
  for (const row of paramIssueDiagnostics(issues)) {
    const key = parameterDiagnosticKey(row, identities);
    if (seen.has(key)) continue;
    seen.add(key);
    rows.push({ ...row, source: "server" });
  }
  return rows;
}
