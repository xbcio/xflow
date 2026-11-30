import { type DanglingEdge, danglingPorts } from "./node-form";
import {
  type NodeTypesResponse,
  type WorkflowDef,
  type WorkflowNode,
  declaredOutputPorts,
  isSupplyNode
} from "@xflow/core";
import type { WorkflowDiagnostic } from "./panels/diagnostics";
import {
  connectionTypeFor,
  nodeName,
  supportedOutputPorts,
  targetsFor,
  workflowNodeByName
} from "./panels/workflowOps";
import { nodeLibraryDescriptors } from "./panels/nodeDescriptors";

/** Ports the canvas adds to a node on its own; they stay valid next to the schema's ports. */
export function canvasOutputPorts(node: WorkflowNode): string[] {
  const declared = declaredOutputPorts(node);
  return [...(declared.hasMain ? ["main"] : []), ...declared.ports];
}

/**
 * The input ports an authored node declares, or undefined when it declares
 * none. Mirrors `declaredInputPorts` in `engine/graph/input_ports.go`: only a
 * declaration constrains an edge target, and an empty name means the implicit
 * main port. A node with no declaration accepts any incoming label at
 * compile time — which is how trigger→`xflow.start` entry edges and cyclic
 * back-edges into start compile — so the diagnostics must not reuse
 * `supportedInputPorts`, whose [] for entry nodes describes what the editor
 * OFFERS for new connections, not what the compiler accepts.
 */
function declaredInputPortNames(node: WorkflowNode | undefined): string[] | undefined {
  if (!node?.inputs?.length) return undefined;
  const names: string[] = [];
  for (const input of node.inputs) {
    const name = typeof input.name === "string" && input.name.trim() ? input.name : "main";
    if (!names.includes(name)) names.push(name);
  }
  return names;
}

export function validateWorkflow(
  workflow: WorkflowDef,
  operationError?: string,
  nodeTypes?: NodeTypesResponse
): WorkflowDiagnostic[] {
  // Doc C §4.3: edges left behind by a removed dynamic port are reported, never deleted.
  const dangling = new Set(danglingPorts(workflow, nodeTypes, canvasOutputPorts).map((edge: DanglingEdge) => `${edge.source}\u0000${edge.port}`));
  const registeredTypes = new Set((nodeTypes?.node_types ?? []).map((schema) => schema.node_type));
  const nodes = workflow.nodes ?? [];
  const names = nodes.map((node, index) => nodeName(node, index));
  const knownNames = new Set(names);
  const duplicateNames = names.filter((name, index) => names.indexOf(name) !== index);
  const diagnostics: WorkflowDiagnostic[] = [];

  diagnostics.push({
    status: workflow.name && workflow.name.trim() ? "pass" : "error",
    area: "DSL",
    message: workflow.name && workflow.name.trim() ? "spec/name/version 已通过基础校验" : "工作流名称不能为空"
  });
  diagnostics.push({
    status: nodes.length > 0 ? "pass" : "error",
    area: "nodes",
    message: nodes.length > 0 ? `${nodes.length} 个节点可用于编排` : "至少需要 1 个节点"
  });

  if (duplicateNames.length > 0) {
    diagnostics.push({
      status: "error",
      area: "nodes",
      message: `节点名称重复: ${Array.from(new Set(duplicateNames)).join(", ")}`,
      nodeName: duplicateNames[0]
    });
  }
  // A type outside the library may still be real (registered only on a
  // runner, Doc C §2.1): the node stays editable as a no-schema node, so this
  // is a warning, not an error.
  const libraryTypes = new Set(nodeLibraryDescriptors(nodeTypes).map((descriptor) => descriptor.type));
  const unsupportedTypes = nodes
    .map((node, index) => ({ node, index }))
    .filter(({ node }) => node.type && !libraryTypes.has(node.type) && !registeredTypes.has(node.type))
    .map(({ node, index }) => ({ name: nodeName(node, index), type: node.type }));
  if (unsupportedTypes.length > 0) {
    diagnostics.push({
      status: "warn",
      area: "nodes",
      message: `${nodeTypes ? "节点类型未在 server 注册" : "节点类型不在离线节点库中"}，参数按 JSON 编辑: ${unsupportedTypes.map(({ name, type }) => `${name}:${type}`).join(", ")}`,
      nodeName: unsupportedTypes[0].name
    });
  }
  if (workflow.runner_selector?.mode === "required" && Object.keys(workflow.runner_selector.match_labels ?? {}).length === 0) {
    diagnostics.push({
      status: "error",
      area: "runner",
      message: "Runner required 模式必须配置 matchLabels"
    });
  }
  const nodeRequiredSelectors = nodes
    .filter((node) => node.runner_selector?.mode === "required")
    .map((node, index) => nodeName(node, index));
  if (nodeRequiredSelectors.length > 0) {
    diagnostics.push({
      status: "error",
      area: "runner",
      message: `节点级 runnerSelector 不支持 required 模式: ${nodeRequiredSelectors.join(", ")}`,
      nodeName: nodeRequiredSelectors[0]
    });
  }

  const diagnosticsBeforeEdges = diagnostics.length;
  let dataEdgeCount = 0;
  let dependencyEdgeCount = 0;
  for (const [sourceName, ports] of Object.entries(workflow.connections ?? {})) {
    const sourceNode = workflowNodeByName(workflow, sourceName);
    if (!knownNames.has(sourceName)) {
      diagnostics.push({ status: "error", area: "edges", message: `连接源不存在: ${sourceName}` });
    }
    for (const [portName, portConnections] of Object.entries(ports)) {
      const type = connectionTypeFor(portConnections);
      const targets = targetsFor(portConnections);
      if (type === "invalid") {
        diagnostics.push({ status: "error", area: "edges", message: `${sourceName}.${portName} 使用了未知连接类型`, nodeName: sourceName });
        continue;
      }

      if (type === "dependency") {
        dependencyEdgeCount += targets.length;
        if (sourceNode && !isSupplyNode(sourceNode)) {
          diagnostics.push({ status: "error", area: "edges", message: `${sourceName}.${portName} 的 dependency 源必须是 supply 节点`, nodeName: sourceName });
        }
        for (const target of targets) {
          const targetName = target.node ?? "";
          const targetNode = targetName ? workflowNodeByName(workflow, targetName) : undefined;
          if (!targetNode) {
            diagnostics.push({
              status: "error",
              area: "edges",
              message: `${sourceName}.${portName} dependency 目标不存在: ${targetName || "unknown"}`,
              nodeName: sourceName
            });
            continue;
          }
          if (isSupplyNode(targetNode)) {
            diagnostics.push({ status: "error", area: "edges", message: `supply 节点不能依赖另一个 supply: ${targetName}`, nodeName: targetName });
          }
          if (Object.prototype.hasOwnProperty.call(target, "input")) {
            diagnostics.push({ status: "error", area: "edges", message: `${sourceName} → ${targetName} 的 dependency 不得声明 input`, nodeName: sourceName });
          }
        }
        continue;
      }

      dataEdgeCount += targets.length;
      if (dangling.has(`${sourceName}\u0000${portName}`)) {
        diagnostics.push({ status: "error", area: "edges", message: `${sourceName}.${portName} 端口已不存在，连线悬空；请删除或改接连线`, nodeName: sourceName });
        continue;
      }
      if (sourceNode && isSupplyNode(sourceNode)) {
        diagnostics.push({ status: "error", area: "edges", message: `supply 节点不能参与数据连接: ${sourceName}.${portName}`, nodeName: sourceName });
      } else if (sourceNode && !supportedOutputPorts(sourceNode, workflow).includes(portName)) {
        diagnostics.push({ status: "error", area: "edges", message: `${sourceName}.${portName} 不是有效输出端口`, nodeName: sourceName });
      }
      for (const target of targets) {
        const targetName = target.node ?? "";
        if (!targetName || !knownNames.has(targetName)) {
          diagnostics.push({
            status: "error",
            area: "edges",
            message: `${sourceName}.${portName} 连接目标不存在: ${targetName || "unknown"}`,
            nodeName: sourceName
          });
          continue;
        }
        const targetNode = workflowNodeByName(workflow, targetName);
        if (targetNode && isSupplyNode(targetNode)) {
          diagnostics.push({ status: "error", area: "edges", message: `supply 节点不能参与数据连接: ${targetName}`, nodeName: targetName });
          continue;
        }
        const targetInput = target.input ?? "main";
        // Backend `validateEdgeTarget`: a node that declares nothing accepts
        // any label, so only a declaration can make this edge invalid.
        const declaredInputs = declaredInputPortNames(targetNode);
        if (declaredInputs && !declaredInputs.includes(targetInput)) {
          diagnostics.push({
            status: "error",
            area: "edges",
            message: `${targetName}.${targetInput} 不是有效输入端口`,
            nodeName: targetName
          });
        }
      }
    }
  }

  for (const edge of workflow.dependency_edges ?? []) {
    dependencyEdgeCount += 1;
    const consumer = workflowNodeByName(workflow, edge.node);
    const supply = workflowNodeByName(workflow, edge.supply);
    if (!consumer) {
      diagnostics.push({ status: "error", area: "dependencies", message: `dependency consumer 不存在: ${edge.node}` });
    } else if (isSupplyNode(consumer)) {
      diagnostics.push({ status: "error", area: "dependencies", message: `supply 节点不能依赖另一个 supply: ${edge.node}`, nodeName: edge.node });
    }
    if (!supply) {
      diagnostics.push({ status: "error", area: "dependencies", message: `dependency supply 不存在: ${edge.supply}` });
    } else if (!isSupplyNode(supply)) {
      diagnostics.push({ status: "error", area: "dependencies", message: `dependency supply 不是 supply 节点: ${edge.supply}`, nodeName: edge.supply });
    }
  }

  // The edge check reads as passed only when none of its findings is an error;
  // the findings themselves are the errors, so a failing check adds no second row.
  if (!diagnostics.slice(diagnosticsBeforeEdges).some((item) => item.status === "error")) {
    diagnostics.push({
      status: "pass",
      area: "edges",
      message: `${dataEdgeCount} 条数据连接和 ${dependencyEdgeCount} 条依赖连接已解析`
    });
  }
  const credentialNames = Object.keys(workflow.credentials ?? {});
  diagnostics.push({
    status: credentialNames.length > 0 ? "pass" : "warn",
    area: "credentials",
    message: credentialNames.length > 0 ? `${credentialNames.length} 个凭证引用已声明` : "未声明凭证引用；涉及外部资源的节点运行前需要配置"
  });
  const pinDataNames = Object.keys(workflow.pin_data ?? {});
  const unknownPinDataNames = pinDataNames.filter((name) => !knownNames.has(name));
  if (pinDataNames.length > 0) {
    diagnostics.push({
      status: unknownPinDataNames.length > 0 ? "warn" : "pass",
      area: "pin_data",
      message: unknownPinDataNames.length > 0 ? `Pin Data 节点不存在: ${unknownPinDataNames.join(", ")}` : `${pinDataNames.length} 个节点配置了 Pin Data`
    });
  }
  if (operationError) {
    diagnostics.push({
      status: "error",
      area: "operation",
      message: operationError
    });
  }

  return diagnostics;
}

/**
 * WB-07: node-template references, the one rule a draft can check without the
 * server. `engine/graph/node_templates.go` expands each node's `template`
 * against `workflow.node_templates` and rejects a node carrying both `type`
 * and `template`. This pre-check mirrors only those two structural facts.
 * Template parameter merging, a template without a type, and the compiled
 * result stay with the server: reproducing them here would drift as soon as
 * the compiler's merge rules move.
 */
export function validateTemplateReferences(workflow: WorkflowDef): WorkflowDiagnostic[] {
  const diagnostics: WorkflowDiagnostic[] = [];
  const templates = workflow.node_templates ?? {};
  const nodes = (workflow.nodes ?? []).map((node, index) => ({ node, name: nodeName(node, index) }));
  let referenced = 0;
  for (const { node, name } of nodes) {
    if (!node.template) continue;
    referenced += 1;
    if (node.type) {
      diagnostics.push({
        status: "error",
        area: "templates",
        message: `节点 ${name} 同时声明了 type 与 template；模板已提供类型，二者不能并存`,
        nodeName: name
      });
      continue;
    }
    if (!Object.hasOwn(templates, node.template)) {
      diagnostics.push({
        status: "error",
        area: "templates",
        message: `节点 ${name} 引用了不存在的节点模板 ${node.template}`,
        nodeName: name
      });
    }
  }
  // A check with a finding does not also read as passed; the error row is the
  // finding, exactly as the edge check reports itself.
  if (!diagnostics.some((row) => row.status === "error")) {
    diagnostics.push({
      status: "pass",
      area: "templates",
      message: referenced > 0 ? `${referenced} 个节点的模板引用已解析` : "没有节点引用模板"
    });
  }
  return diagnostics;
}

/**
 * A `$nodes` name a draft can resolve statically, and the JSON Pointer it sits
 * at, so the diagnostics row can offer 定位字段.
 */
interface NodesReference {
  name: string;
  path: string;
}

/**
 * engine/graph/nodes_refs.go extracts the quoted literal form; the expression
 * evaluator also accepts the dot form (`$nodes.upstream.out`), so both are
 * read here. A computed subscript (`$nodes[$vars.which]`) is not guessed at.
 */
const nodesRefQuotedPattern = /\$nodes\[['"]([^'"]+)['"]\]/g;
const nodesRefDotPattern = /\$nodes\.([A-Za-z_][A-Za-z0-9_]*)/g;
/** engine/graph/group_portability.go `nodesDynamicPattern`. */
const nodesRefDynamicPattern = /\$nodes\s*\[\s*[^'"\s]/;

/** JSON Pointer escaping (RFC 6901): `~` then `/`, in that order. */
function escapeJsonPointer(key: string): string {
  return key.replace(/~/g, "~0").replace(/\//g, "~1");
}

/** The value-shape criterion engine/graph's `declaresSubgraphBody` uses. */
function declaresSubgraphBody(parameters: Record<string, unknown>): boolean {
  const body = parameters.body;
  return Boolean(
    body
    && typeof body === "object"
    && !Array.isArray(body)
    && (body as Record<string, unknown>).type === "xflow.subgraph"
  );
}

/**
 * Collects static `$nodes` names below one value and reports whether a
 * computed subscript was seen. One row per (pointer, name) is enough: the same
 * reference twice in one string is one finding at that field.
 */
function collectNodesReferences(
  value: unknown,
  path: string,
  found: NodesReference[],
  seen: Set<string>
): boolean {
  if (typeof value === "string") {
    const add = (name: string): void => {
      const key = `${path}\u0000${name}`;
      if (seen.has(key)) return;
      seen.add(key);
      found.push({ name, path });
    };
    for (const match of value.matchAll(nodesRefQuotedPattern)) add(match[1]);
    for (const match of value.matchAll(nodesRefDotPattern)) add(match[1]);
    return nodesRefDynamicPattern.test(value);
  }
  let dynamic = false;
  if (Array.isArray(value)) {
    value.forEach((child, index) => {
      dynamic = collectNodesReferences(child, `${path}/${index}`, found, seen) || dynamic;
    });
    return dynamic;
  }
  if (value && typeof value === "object") {
    for (const [key, child] of Object.entries(value)) {
      dynamic = collectNodesReferences(child, `${path}/${escapeJsonPointer(key)}`, found, seen) || dynamic;
    }
  }
  return dynamic;
}

/**
 * WB-08: `$nodes` references, name existence only.
 *
 * The server's `engine/graph/nodes_refs.go` also rejects self and forward
 * references, warns about cross-branch ones, and resolves group/body scopes.
 * Those need the compiled topology, which the editor does not re-derive here;
 * this check answers the one question a draft can: does the referenced node
 * exist? A computed subscript stays a warning, as the server's own
 * compile-time diagnostic does, and the area gets no pass row then — an
 * unresolved expression is not reported as passed.
 *
 * A sub-graph body is skipped because its `$nodes` references resolve against
 * the inner graph, not this workflow's node list; checking them against the
 * outer names would reject every legitimate map body. Template parameters are
 * not merged in either: the server expands `node_templates` before running
 * nodes_refs, so a reference only a template carries is adjudicated there.
 */
export function validateVariableReferences(workflow: WorkflowDef): WorkflowDiagnostic[] {
  const nodes = workflow.nodes ?? [];
  const knownNames = new Set(nodes.map((node, index) => nodeName(node, index)));
  const diagnostics: WorkflowDiagnostic[] = [];
  let references = 0;
  let sawDynamic = false;

  nodes.forEach((node, index) => {
    const parameters = node.parameters;
    if (!parameters || typeof parameters !== "object" || Array.isArray(parameters)) return;
    const name = nodeName(node, index);
    const params = parameters as Record<string, unknown>;
    const found: NodesReference[] = [];
    const seen = new Set<string>();
    let dynamic = false;
    const bodyIsSubgraph = declaresSubgraphBody(params);
    for (const [key, value] of Object.entries(params)) {
      if (key === "body" && bodyIsSubgraph) continue;
      dynamic = collectNodesReferences(value, `/parameters/${escapeJsonPointer(key)}`, found, seen) || dynamic;
    }
    references += found.length;
    sawDynamic = sawDynamic || dynamic;
    for (const reference of found) {
      if (knownNames.has(reference.name)) continue;
      diagnostics.push({
        status: "error",
        area: "variables",
        message: `节点 ${name} 引用了不存在的节点 $nodes['${reference.name}']`,
        nodeName: name,
        path: reference.path
      });
    }
    if (dynamic) {
      diagnostics.push({
        status: "warn",
        area: "variables",
        message: `节点 ${name} 的 $nodes 下标不是字面量，无法预检引用是否存在`,
        nodeName: name,
        path: "/parameters"
      });
    }
  });

  if (references > 0 && !sawDynamic && !diagnostics.some((row) => row.status === "error")) {
    diagnostics.push({
      status: "pass",
      area: "variables",
      message: `${references} 处 $nodes 引用均指向已存在的节点`
    });
  }
  return diagnostics;
}
