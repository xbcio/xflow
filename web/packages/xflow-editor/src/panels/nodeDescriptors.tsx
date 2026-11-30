import { GridIcon } from "@xflow/icons";
import type { NodeFormKind, NodeFormPorts, NodeFormSchema, NodeFormSource } from "../node-form/schema";
import type { NodeLibraryGroup } from "./nodeLibraryGroups";
import type { NodeTypesResponse, WorkflowNode } from "@xflow/core";
import * as React from "react";
import { nodeFormCatalogs, translateNodeFormText } from "../node-form";
import { nodeLibraryLabel } from "../nodeLibraryCopy";
import { nodeTypeGlyph } from "./categoryIcon";

/**
 * Node Descriptor text arrives in English (GET /v1/node-types); the editor UI
 * is Chinese, so the response is localized once where it enters the editor
 * (Doc C §8 item 1). Custom types without catalog entries stay English.
 */
export const nodeFormCatalog = nodeFormCatalogs["zh-CN"];

type NodeTone = "blue" | "cyan" | "green" | "amber" | "violet";

/** One node-library tile: what the type is (from the schema) plus how it looks. */
export interface NodeDescriptor {
  label: string;
  type: string;
  group: NodeLibraryGroup;
  tone: NodeTone;
  icon: React.ReactNode;
  kind?: NonNullable<WorkflowNode["kind"]>;
  description?: string;
  ports?: NodeFormPorts;
  /** The category its descriptor declares (spec §6.13); absent keeps the prefix fallback. */
  category?: string;
  /** "runner" for a type live runners reported; absent = server registry or offline list. */
  source?: NodeFormSource;
  /** Pool names reporting a runner type; empty when its runners have no pool. */
  pools?: string[];
}

/**
 * Offline node library, used only when the host passes no `nodeTypes` (it did
 * not fetch GET /v1/node-types, or the fetch failed). With `nodeTypes` the
 * library is derived from the server's schemas instead (Doc C §6.3), so a new
 * builtin shows up without a frontend change. This list is kept, not deleted,
 * because the editor must stay usable offline and in hosts that never call the
 * API; it is also the presentation source (group, tone, icon) for these types.
 * Custom types registered only on runners reach the library through the
 * response itself once the host requests it for a namespace (`source:
 * "runner"`); offline they are absent, and such nodes still load and edit as
 * no-schema nodes (Doc C §2.1).
 */
const fallbackNodeDescriptors: NodeDescriptor[] = ([
  { label: "Webhook", type: "xflow.trigger.webhook", group: "触发器", tone: "blue", icon: nodeTypeGlyph("xflow.trigger.webhook") },
  { label: "Kafka", type: "xflow.trigger.kafka", group: "触发器", tone: "cyan", icon: nodeTypeGlyph("xflow.trigger.kafka") },
  { label: "Cron", type: "xflow.trigger.cron", group: "触发器", tone: "amber", icon: nodeTypeGlyph("xflow.trigger.cron") },
  { label: "Timer", type: "xflow.trigger.timer", group: "触发器", tone: "violet", icon: nodeTypeGlyph("xflow.trigger.timer") },
  { label: "Start", type: "xflow.start", group: "流程控制", tone: "green", icon: nodeTypeGlyph("xflow.start") },
  { label: "End", type: "xflow.end", group: "流程控制", tone: "green", icon: nodeTypeGlyph("xflow.end") },
  { label: "Switch", type: "xflow.switch", group: "流程控制", tone: "blue", icon: nodeTypeGlyph("xflow.switch") },
  { label: "If", type: "xflow.if", group: "流程控制", tone: "blue", icon: nodeTypeGlyph("xflow.if") },
  { label: "Merge", type: "xflow.merge", group: "流程控制", tone: "cyan", icon: nodeTypeGlyph("xflow.merge") },
  { label: "Wait", type: "xflow.wait", group: "流程控制", tone: "amber", icon: nodeTypeGlyph("xflow.wait") },
  { label: "HTTP", type: "xflow.http", group: "动作", tone: "blue", icon: nodeTypeGlyph("xflow.http") },
  { label: "gRPC", type: "xflow.grpc", group: "动作", tone: "cyan", icon: nodeTypeGlyph("xflow.grpc") },
  { label: "Database", type: "xflow.database", group: "动作", tone: "green", icon: nodeTypeGlyph("xflow.database") },
  { label: "Approval", type: "xflow.approval", group: "人工", tone: "amber", icon: nodeTypeGlyph("xflow.approval") },
  { label: "Function", type: "xflow.function", group: "代码与转换", tone: "violet", icon: nodeTypeGlyph("xflow.function") },
  { label: "Script", type: "xflow.script", group: "代码与转换", tone: "violet", icon: nodeTypeGlyph("xflow.script") },
  { label: "Set", type: "xflow.transform.set", group: "代码与转换", tone: "blue", icon: nodeTypeGlyph("xflow.transform.set") },
  { label: "Pick", type: "xflow.transform.pick", group: "代码与转换", tone: "cyan", icon: nodeTypeGlyph("xflow.transform.pick") },
  { label: "Filter", type: "xflow.transform.filter", group: "代码与转换", tone: "amber", icon: nodeTypeGlyph("xflow.transform.filter") },
  { label: "External Supply", type: "xflow.supply.external", group: "动作", tone: "cyan", icon: nodeTypeGlyph("xflow.supply.external"), kind: "supply" },
  { label: "Static Supply", type: "xflow.supply.static", group: "动作", tone: "violet", icon: nodeTypeGlyph("xflow.supply.static"), kind: "supply" }
] satisfies NodeDescriptor[]).map((descriptor) => ({
  ...descriptor,
  label: nodeLibraryLabel(translateNodeFormText(nodeFormCatalog, descriptor.label, descriptor.type), descriptor.type)
}));

type NodePresentation = Pick<NodeDescriptor, "group" | "tone" | "icon">;

/**
 * Look only (group, tone, icon), keyed by node type. Builtins that predate the
 * schema-driven library but were missing from the offline list get an entry
 * here so they land in their natural group. Anything else falls back to
 * {@link fallbackPresentation}: presentation is cosmetic, never a gate.
 */
const nodePresentation: ReadonlyMap<string, NodePresentation> = new Map<string, NodePresentation>([
  ...fallbackNodeDescriptors.map(({ type, group, tone, icon }): [string, NodePresentation] => [type, { group, tone, icon }]),
  ["xflow.trigger.redis", { group: "触发器", tone: "green", icon: nodeTypeGlyph("xflow.trigger.redis") }],
  ["xflow.map", { group: "流程控制", tone: "violet", icon: nodeTypeGlyph("xflow.map") }],
  ["xflow.subworkflow", { group: "流程控制", tone: "cyan", icon: nodeTypeGlyph("xflow.subworkflow") }],
  ["xflow.notification", { group: "动作", tone: "amber", icon: nodeTypeGlyph("xflow.notification") }],
  ["xflow.browser.cdp", { group: "动作", tone: "cyan", icon: nodeTypeGlyph("xflow.browser.cdp") }],
  ["xflow.transform.rename", { group: "代码与转换", tone: "violet", icon: nodeTypeGlyph("xflow.transform.rename") }],
  ["xflow.transform.sort", { group: "代码与转换", tone: "green", icon: nodeTypeGlyph("xflow.transform.sort") }],
  ["xflow.transform.limit", { group: "代码与转换", tone: "amber", icon: nodeTypeGlyph("xflow.transform.limit") }],
  ["xflow.transform.aggregate", { group: "代码与转换", tone: "blue", icon: nodeTypeGlyph("xflow.transform.aggregate") }],
  ["xflow.transform.remove_duplicates", { group: "代码与转换", tone: "cyan", icon: nodeTypeGlyph("xflow.transform.remove_duplicates") }]
]);
/** Tile order inside a group: presentation-map order, then unknown types by label. */
const nodePresentationOrder = new Map([...nodePresentation.keys()].map((type, index) => [type, index]));

/** The design's category vocabulary (descriptor.category) → library group. */
const categoryGroups: Readonly<Record<string, NodeLibraryGroup>> = {
  trigger: "触发器",
  control: "流程控制",
  action: "动作",
  code: "代码与转换",
  transform: "代码与转换",
  human: "人工"
};

/**
 * Presentation for a type with no entry: the group follows the schema's
 * declared category first, then its kind. Supply declarations join 动作: they
 * are data-resource declarations like Database/HTTP, and unlike the 代码与转换
 * group they execute neither code nor a transformation.
 */
function fallbackPresentation(kind: NodeFormKind, category?: string): NodePresentation {
  const group = category ? categoryGroups[category] : undefined;
  if (group) return { group, tone: "blue", icon: <GridIcon /> };
  if (kind === "trigger") return { group: "触发器", tone: "blue", icon: <GridIcon /> };
  if (kind === "supply") return { group: "动作", tone: "violet", icon: <GridIcon /> };
  return { group: "其他", tone: "blue", icon: <GridIcon /> };
}

/**
 * Supply declarations are resolved by the engine's supply subsystem, not the
 * handler registry, so GET /v1/node-types never lists them. They stay in the
 * library next to the schema-derived types.
 */
const engineDeclaredNodeDescriptors = fallbackNodeDescriptors.filter((descriptor) => descriptor.kind === "supply");

const derivedNodeDescriptors = new WeakMap<NodeTypesResponse, NodeDescriptor[]>();

/**
 * The node library for a `/v1/node-types` response (Doc C §6.3): one tile per
 * type (its latest version, which is what a node without `version` resolves
 * to), labelled by `display_name`, with look from {@link nodePresentation}.
 * Without a response it is the offline {@link fallbackNodeDescriptors}.
 */
export function nodeLibraryDescriptors(nodeTypes: NodeTypesResponse | undefined): NodeDescriptor[] {
  if (!nodeTypes || !Array.isArray(nodeTypes.node_types)) return fallbackNodeDescriptors;
  const cached = derivedNodeDescriptors.get(nodeTypes);
  if (cached) return cached;

  const latest = new Map<string, NodeFormSchema>();
  for (const schema of nodeTypes.node_types) {
    if (!schema || typeof schema.node_type !== "string" || !schema.node_type) continue;
    const current = latest.get(schema.node_type);
    if (!current || (schema.node_version ?? 0) > (current.node_version ?? 0)) latest.set(schema.node_type, schema);
  }
  const derived: NodeDescriptor[] = [...latest.values()].map((schema) => {
    const kind: NodeFormKind = schema.kind === "trigger" || schema.kind === "supply" ? schema.kind : "action";
    const declaredCategory = typeof schema.category === "string" && schema.category.trim() ? schema.category.trim() : undefined;
    const presentation = nodePresentation.get(schema.node_type) ?? fallbackPresentation(kind, declaredCategory);
    return {
      ...presentation,
      label: nodeLibraryLabel(schema.display_name?.trim() || schema.node_type, schema.node_type),
      type: schema.node_type,
      kind,
      ...(schema.description ? { description: schema.description } : {}),
      ...(typeof schema.category === "string" && schema.category ? { category: schema.category } : {}),
      ...(schema.ports ? { ports: schema.ports } : {}),
      // Runner types usually have no presentation entry, so they keep the
      // kind-based fallback group; the tile badges where they came from.
      ...(schema.source === "runner"
        ? { source: schema.source, pools: Array.isArray(schema.runner_pools) ? schema.runner_pools : [] }
        : {})
    };
  });
  const descriptors = [...derived, ...engineDeclaredNodeDescriptors.filter((descriptor) => !latest.has(descriptor.type))].sort(
    (left, right) =>
      (nodePresentationOrder.get(left.type) ?? Number.MAX_SAFE_INTEGER) - (nodePresentationOrder.get(right.type) ?? Number.MAX_SAFE_INTEGER)
      || left.label.localeCompare(right.label)
  );
  derivedNodeDescriptors.set(nodeTypes, descriptors);
  return descriptors;
}

const derivedNodeCategories = new WeakMap<NodeTypesResponse, Readonly<Record<string, string>>>();

/**
 * The category each node type's descriptor declares (spec §6.13), from
 * GET /v1/node-types. The latest version of a type wins, like the library, and
 * an undeclared or empty category is left out so `categoryOf` keeps its prefix
 * fallback. Feeds the preview, the outline, the library and the diagnostics mix,
 * so all four name a type's category the same way.
 */
export function nodeCategoriesFromTypes(nodeTypes: NodeTypesResponse | undefined): Readonly<Record<string, string>> {
  if (!nodeTypes || !Array.isArray(nodeTypes.node_types)) return {};
  const cached = derivedNodeCategories.get(nodeTypes);
  if (cached) return cached;
  const latestVersion = new Map<string, number>();
  // Null-prototype: a node type named `constructor` must not read an inherited
  // member back out of the map (the same hazard as a node named `constructor`).
  const categories: Record<string, string> = Object.create(null);
  for (const schema of nodeTypes.node_types) {
    if (!schema || typeof schema.node_type !== "string" || !schema.node_type) continue;
    const version = schema.node_version ?? 0;
    const seen = latestVersion.get(schema.node_type);
    if (seen !== undefined && seen >= version) continue;
    latestVersion.set(schema.node_type, version);
    const category = typeof schema.category === "string" ? schema.category.trim() : "";
    if (category) categories[schema.node_type] = category;
    else delete categories[schema.node_type];
  }
  derivedNodeCategories.set(nodeTypes, categories);
  return categories;
}
