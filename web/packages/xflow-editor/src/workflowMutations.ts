import type { ConnectionTargets, Connections, WorkflowDef, WorkflowNode } from "@xflow/core";
import type { NodeDescriptor } from "./panels/nodeDescriptors";
import { addConnection, nodeKey, nodeName, targetsFor, withTargets } from "./panels/workflowOps";

export function defaultSelectedKey(nodes: WorkflowNode[]): string | undefined {
  const switchIndex = nodes.findIndex((node) => node.type?.includes("switch"));
  if (switchIndex >= 0) return nodeKey(nodes[switchIndex], switchIndex);
  return nodes[0] ? nodeKey(nodes[0], 0) : undefined;
}

/**
 * Every node upstream of `start`, following data connections backwards (§6.8).
 * These are the nodes a rerun copies instead of re-executing; the set is
 * walked from the graph, never listed by hand, so an edited connection changes
 * the annotations with it. Dependency ports are not dataflow and are skipped.
 */
export function upstreamNodeNames(workflow: WorkflowDef, start: string): Set<string> {
  const incoming = new Map<string, string[]>();
  for (const [source, ports] of Object.entries(workflow.connections ?? {})) {
    for (const targets of Object.values(ports)) {
      const list = Array.isArray(targets) ? targets : targets?.targets ?? [];
      for (const target of list) {
        if (!target.node || target.node === source) continue;
        incoming.set(target.node, [...(incoming.get(target.node) ?? []), source]);
      }
    }
  }
  const upstream = new Set<string>();
  const queue = [start];
  while (queue.length > 0) {
    const current = queue.pop() as string;
    for (const source of incoming.get(current) ?? []) {
      if (source === start || upstream.has(source)) continue;
      upstream.add(source);
      queue.push(source);
    }
  }
  return upstream;
}

export function removeNodeFromWorkflow(workflow: WorkflowDef, nodeToDelete: WorkflowNode): WorkflowDef {
  const deleteName = nodeToDelete.name ?? nodeToDelete.id;
  if (!deleteName) return workflow;

  const nextConnections: Connections = {};
  for (const [sourceName, ports] of Object.entries(workflow.connections ?? {})) {
    if (sourceName === deleteName) continue;
    nextConnections[sourceName] = {};
    for (const [portName, portConnections] of Object.entries(ports)) {
      nextConnections[sourceName][portName] = withTargets(
        portConnections,
        targetsFor(portConnections).filter((target) => target.node !== deleteName)
      );
    }
  }

  const nextPinData = workflow.pin_data
    ? Object.fromEntries(Object.entries(workflow.pin_data).filter(([name]) => name !== deleteName))
    : undefined;
  const nextGroups = workflow.groups
    ?.map((group) => ({
      ...group,
      ...(Array.isArray(group.members) ? { members: group.members.filter((member) => member !== deleteName) } : {})
    }))
    .filter((group) => !Array.isArray(group.members) || group.members.length > 0);
  const nextDependencyEdges = workflow.dependency_edges?.filter(
    (edge) => edge.node !== deleteName && edge.supply !== deleteName
  );

  return {
    ...workflow,
    nodes: (workflow.nodes ?? []).filter((node) => (node.name ?? node.id) !== deleteName),
    connections: nextConnections,
    ...(workflow.pin_data ? { pin_data: nextPinData } : {}),
    ...(workflow.groups ? { groups: nextGroups } : {}),
    ...(workflow.dependency_edges ? { dependency_edges: nextDependencyEdges } : {})
  };
}

function descriptorBaseName(descriptor: NodeDescriptor): string {
  return descriptor.type.replace(/^xflow\./, "").replace(/[^a-z0-9]+/gi, "_").toLowerCase();
}

function uniqueNodeName(workflow: WorkflowDef, descriptor: NodeDescriptor): string {
  const baseName = descriptorBaseName(descriptor);
  const usedNames = new Set((workflow.nodes ?? []).map((node, index) => nodeName(node, index)));
  let index = 1;
  while (usedNames.has(`${baseName}_${index}`)) {
    index += 1;
  }
  return `${baseName}_${index}`;
}

function kindForDescriptor(descriptor: NodeDescriptor): WorkflowNode["kind"] {
  return descriptor.kind ?? (descriptor.group === "触发器" ? "trigger" : "action");
}

/**
 * Clones a node under the first free `<base>_<n>` name derived from its own
 * name, so a duplicate of `http_2` becomes `http_3` rather than `http_1`. The
 * `id` is dropped because the name is the key connections and selection use; a
 * carried-over id would give two nodes the same identity.
 *
 * The clone is deliberately left unconnected: wiring it into the original's slot
 * would silently re-route the graph, which is not what "duplicate" promises.
 */
export function duplicateNodeInWorkflow(workflow: WorkflowDef, source: WorkflowNode, sourceIndex: number): { workflow: WorkflowDef; node: WorkflowNode } {
  const sourceName = nodeName(source, sourceIndex);
  const baseName = sourceName.replace(/_\d+$/, "") || sourceName;
  const usedNames = new Set((workflow.nodes ?? []).map((node, index) => nodeName(node, index)));
  let suffix = 1;
  while (usedNames.has(`${baseName}_${suffix}`)) {
    suffix += 1;
  }

  const offset = 36;
  const position = source.position
    ? { x: (source.position.x ?? 0) + offset, y: (source.position.y ?? 0) + offset }
    : undefined;
  const { id: _droppedId, ...rest } = source;
  const node: WorkflowNode = {
    ...rest,
    name: `${baseName}_${suffix}`,
    ...(position ? { position } : {})
  };

  return {
    node,
    workflow: { ...workflow, nodes: [...(workflow.nodes ?? []), node] }
  };
}

/**
 * Clones every named node under the next free `<base>_<n>` name (the same
 * naming and id rule `duplicateNodeInWorkflow` uses) and copies only the edges
 * whose two ends are both inside the copied set. The clones keep the source's
 * relative layout, offset once so a paste never hides exactly behind it.
 *
 * Every clone is returned in its own insertion order; the caller commits the
 * whole batch once, so a copy is one undo entry.
 */
export function duplicateNodesInWorkflow(
  workflow: WorkflowDef,
  sourceKeys: readonly string[]
): { workflow: WorkflowDef; keys: string[]; cloneByKey: Map<string, string> } {
  const wanted = new Set(sourceKeys);
  const sources = (workflow.nodes ?? [])
    .map((node, index) => ({ node, index, key: nodeKey(node, index) }))
    .filter((entry) => wanted.has(entry.key));
  if (sources.length === 0) return { workflow, keys: [], cloneByKey: new Map() };

  const offset = 36;
  const usedNames = new Set((workflow.nodes ?? []).map((node, index) => nodeName(node, index)));
  /** Source name → clone name; also the membership test for copied edges. */
  const cloneNames = new Map<string, string>();
  const cloneByKey = new Map<string, string>();
  const clones: WorkflowNode[] = [];
  for (const { node, index, key } of sources) {
    const sourceName = nodeName(node, index);
    const baseName = sourceName.replace(/_\d+$/, "") || sourceName;
    let suffix = 1;
    while (usedNames.has(`${baseName}_${suffix}`)) suffix += 1;
    const name = `${baseName}_${suffix}`;
    usedNames.add(name);
    const { id: _droppedId, ...rest } = node;
    const position = node.position
      ? { x: (node.position.x ?? 0) + offset, y: (node.position.y ?? 0) + offset }
      : undefined;
    clones.push({ ...rest, name, ...(position ? { position } : {}) });
    cloneNames.set(sourceName, name);
    cloneByKey.set(key, name);
  }

  // Only edges with both ends in the copied set travel with it; an edge to a
  // node left behind would be a dangling reference to the original graph.
  const connections: Connections | undefined = workflow.connections ? { ...workflow.connections } : undefined;
  for (const { node, index } of sources) {
    const sourceName = nodeName(node, index);
    const sourceConnections = workflow.connections?.[sourceName];
    if (!sourceConnections || !connections) continue;
    const copiedPorts: Record<string, ConnectionTargets> = {};
    let copied = false;
    for (const [port, portConnections] of Object.entries(sourceConnections)) {
      const targets = targetsFor(portConnections)
        .filter((target) => target.node !== undefined && cloneNames.has(target.node))
        .map((target) => ({ ...target, node: cloneNames.get(target.node as string) }));
      if (targets.length === 0) continue;
      copiedPorts[port] = withTargets(portConnections, targets);
      copied = true;
    }
    if (copied) connections[cloneNames.get(sourceName) as string] = copiedPorts;
  }

  return {
    workflow: {
      ...workflow,
      nodes: [...(workflow.nodes ?? []), ...clones],
      ...(connections ? { connections } : {})
    },
    keys: clones.map((node) => node.name as string),
    cloneByKey
  };
}

/**
 * A new node carries identity and placement only: name, type, kind, position
 * and the tile label. It deliberately has no `parameters` (not even `{}`) and
 * no `version`: Doc C §5.2 keeps schema defaults as display hints, never
 * written values, so an untouched node is exactly what the handler's own
 * fallbacks run against, required parameters without a default stay absent
 * (the form reports them), and an omitted version resolves to the latest.
 */
export function createNodeFromDescriptor(
  workflow: WorkflowDef,
  descriptor: NodeDescriptor,
  position?: { x: number; y: number }
): WorkflowNode {
  const nextIndex = (workflow.nodes ?? []).length + 1;
  return {
    name: uniqueNodeName(workflow, descriptor),
    type: descriptor.type,
    kind: kindForDescriptor(descriptor),
    position: position ?? { x: nextIndex * 155, y: 220 },
    ui: { label: descriptor.label }
  };
}

export function createDraftWorkflow(): WorkflowDef {
  return {
    name: "未命名工作流",
    spec: "1.0",
    nodes: [],
    connections: {}
  };
}

export function connectSelectedNode(
  workflow: WorkflowDef,
  selectedNode: WorkflowNode | undefined,
  nextNode: WorkflowNode
): WorkflowDef {
  const nextName = nextNode.name ?? nextNode.id;
  return nextName ? addConnection(workflow, selectedNode, nextName) : workflow;
}
