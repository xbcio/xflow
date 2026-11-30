import {
  BranchIcon,
  CheckIcon,
  ClockIcon,
  CodeIcon,
  ConnectIcon,
  CursorIcon,
  DownIcon,
  EditIcon,
  EyeIcon,
  FitIcon,
  GridIcon,
  HelpIcon,
  HistoryIcon,
  LayoutIcon,
  MoreIcon,
  NodeIndexIcon,
  PlayIcon,
  PlusIcon,
  RedoIcon,
  SaveIcon,
  SearchIcon,
  ShieldIcon,
  SideLeftIcon,
  SideRightIcon,
  SkipIcon,
  SlidersIcon,
  TrashIcon,
  UndoIcon,
  UploadIcon,
  WarnIcon
} from "@xflow/icons";
import * as React from "react";
import {
  Button,
  ConfigProvider,
  Divider,
  Drawer,
  Dropdown,
  Modal,
  Popconfirm,
  Popover,
  Segmented,
  Tooltip,
  type InputRef,
  type MenuProps
} from "antd";
import zhCN from "antd/locale/zh_CN";
import type {
  CardSummaryRow,
  GraphNode,
  NodeTypesResponse,
  ParamIssue,
  RuntimeSnapshot,
  Viewport,
  WorkflowDef,
  WorkflowEditorSection,
  WorkflowNode,
  XFlowEditorCapabilities
} from "@xflow/core";
import {
  APPROVAL_NODE_TYPE,
  approvalDecisions,
  approvalParamsFrom,
  approvalProgress,
  approvalWaitText,
  cardSummaryRows,
  executionOpLabel,
  formatNodeTimeout,
  foundationTokens,
  isSupplyNode,
  isTextEntryTarget,
  missingCapabilityScopes,
  nodeStatusMeta,
  toGraphModel,
  workflowStatusMeta
} from "@xflow/core";
import type { Patch } from "@xflow/composer/core";
import type { FocusRequest } from "@xflow/composer/react";
import { READABLE_FIT_ZOOM, XFlowPreview, type PreviewConnection, type PreviewNodePosition, type PreviewSectionGeometry, type XFlowPreviewHandle } from "@xflow/preview";
import {
  createNodeFormRegistry,
  danglingPorts,
  externalIssuesByNode,
  localizeNodeTypes,
  NodeFormCompiler,
  reduceNodePatches
} from "./node-form";
import { statusGlyph } from "./panels/statusGlyph";
import { VariablesPanel } from "./panels/variables";
import { DiagnosticsDock, type DiagnosticsDockController, type DockState } from "./panels/diagnostics";
import { NodeSearch, type NodeSearchOption } from "./panels/nodeSearch";
import {
  categoryGlyphFor,
  nodeTypeGlyph
} from "./panels/categoryIcon";
import { NodeLibrary } from "./panels/nodeLibrary";
import {
  nodeLibraryGroups
} from "./panels/nodeLibraryGroups";
import { workflowHasTrigger } from "./panels/libraryExpansion";
import { LeftZones } from "./panels/leftZones";
import { readRecentNodeTypes, rememberRecentNodeType } from "./panels/recentNodeTypes";
import { OutlinePanel } from "./panels/outlinePanel";
import { RailKey } from "./panels/rail";
import { PanelResizeHandle } from "./panels/panelResizeHandle";
import {
  PANEL_RAIL_WIDTH,
  PANEL_WIDTH_LIMITS,
  clampPanelWidth,
  fitPanelWidths,
  panelWidthMax,
  readPanelWidths,
  writePanelWidths,
  type PanelSide,
  type PanelWidths
} from "./panels/panelWidths";
import { BannerStack, editorBanners, isWorkflowConflictError } from "./panels/banner";
import { Inspector, type NodeFormHost } from "./panels/inspector";
import { RunBar, type ExecutionControlAction, type XFlowExecution } from "./panels/runBar";
import {
  ExecutionListPanel,
  executionClock,
  executionDuration,
  type XFlowExecutionListQuery,
  type XFlowExecutionListState
} from "./panels/executionList";
import {
  applyStarterTemplate,
  type StarterTemplate
} from "./panels/emptyTemplates";
import type { WorkflowOverviewData } from "./panels/workflowOverview";
import { RerunDialog, type XFlowRerunRequest, type XFlowRerunResult } from "./panels/rerunDialog";
import { RunParamsDialog, type RunParamsRequest, type XFlowRunOptions } from "./panels/runParamsDialog";
import { declaredRunParams } from "./panels/runParams";
import { PublishDialog } from "./panels/publishDialog";
import { ApprovalDialog, type XFlowApprovalSignal } from "./panels/approvalDialog";
import { VersionHistory, type XFlowWorkflowVersions } from "./panels/versionHistory";
import { CanvasContextMenu, ContextMenuLabel, type ContextMenuRequest } from "./panels/contextMenu";
import { defaultNodeBox, layoutWorkflowPositions, type LayoutPoint } from "./panels/autoLayout";
import {
  placeNewNode
} from "./panels/placement";
import {
  addConnection,
  formSchemaForNode,
  listConnectionReferences,
  nodeKey,
  nodeLabel,
  nodeName,
  parseParametersText,
  removeConnectionFromWorkflow,
  supportedInputPorts,
  supportedOutputPorts,
  updateNodeByKey,
  workflowNodeByName,
  type ParameterDraft,
  type ParameterTab
} from "./panels/workflowOps";
import {
  editorTooltipClassNames,
  hostCapabilityCopy,
  serializeJson,
  workflowJsonLabels,
  type WorkflowJsonDraft,
  type WorkflowJsonField,
  type WorkflowUpdater
} from "./panels/shared";
import { operationStatusFromRuntime } from "./operationStatus";
import { draftChipContent, versionChipContent, versionChipState } from "./unsavedChanges";
import { workflowChanges } from "./workflowChanges";
import {
  bareVersion,
  publishErrorText,
  rollbackErrorText,
  suggestNextVersion,
  versionLabel,
  versionUnavailableReason
} from "./versioning";
import {
  coreControlHeightTheme,
  createEditorThemeConfig,
  editorDensityTheme,
  useReducedMotion,
  type XFlowEditorAppearance
} from "./theme";
import {
  type LayoutPolicy,
  type EditorLayout,
  useEditorWidth,
  toolbarFoldLevel,
  layoutTier,
  editorCompactDrawerClassNamesStart,
  editorCompactDrawerClassNamesEnd
} from "./editorLayout";
import { useResolvedAppearance } from "./theme";
import { ThemeContrastIcon, ThemeSettings } from "./panels/themeSettings";
import { isPrimaryModifier, editorShortcuts, isInsidePopup, expandedDockShortcuts } from "./editorShortcuts";
import {
  nodeFormCatalog,
  type NodeDescriptor,
  nodeLibraryDescriptors,
  nodeCategoriesFromTypes
} from "./panels/nodeDescriptors";
import {
  type FormIssueSummary,
  REQUIRED_CHECKS,
  NO_PRISTINE_NODES,
  summarizeFormIssues,
  mergeParameterDiagnostics
} from "./parameterDiagnostics";
import {
  canvasOutputPorts,
  validateWorkflow,
  validateTemplateReferences,
  validateVariableReferences
} from "./workflowValidation";
import {
  defaultSelectedKey,
  upstreamNodeNames,
  removeNodeFromWorkflow,
  duplicateNodeInWorkflow,
  duplicateNodesInWorkflow,
  createNodeFromDescriptor,
  createDraftWorkflow,
  connectSelectedNode
} from "./workflowMutations";
import { measuredNodeSize, measuredNodeBox } from "./canvasMeasure";
import { readPanelCollapse, writePanelCollapse } from "./panelCollapse";
import { EmptyCanvasCard } from "./panels/emptyCanvasCard";
import { ShortcutsHelp } from "./panels/shortcutsHelp";
// Tokens declare the --xflow-* variables every stylesheet below reads. Both sheets are
// layered — the composer's in `@layer xflow.composer`, this editor's in `@layer
// xflow.editor`. The host declares the order (tailwind.css) with xflow.editor after
// xflow.composer, so the editor overrides the composer's variable values; Tailwind
// utilities are declared after both and win the layout. Import order decides nothing.
import "@xflow/core/tokens.css";
import "@xflow/composer/form/styles.css";
import "./styles.css";

export type { XFlowEditorAppearance } from "./theme";
export type {
  ExecutionControlAction,
  XFlowExecution,
  XFlowExecutionNode
} from "./panels/runBar";
export type {
  XFlowExecutionListQuery,
  XFlowExecutionListState,
  XFlowExecutionListItem
} from "./panels/executionList";
export type { XFlowRerunRequest, XFlowRerunResult } from "./panels/rerunDialog";
export type { XFlowRunOptions } from "./panels/runParamsDialog";
export type { XFlowApprovalSignal } from "./panels/approvalDialog";
export type { XFlowWorkflowVersion, XFlowWorkflowVersions } from "./panels/versionHistory";

type CanvasTool = "select" | "connect";

interface WorkflowHistory {
  undo: WorkflowDef[];
  redo: WorkflowDef[];
}

/**
 * Canvas selection state. `keys` is every selected node; `primary` is the one
 * the Inspector follows. Keeping both in one object is what prevents a second
 * source of truth: `selectedKey` below is the primary's alias.
 */
interface CanvasSelection {
  keys: string[];
  primary?: string;
}

const historyLimit = 80;

/** Breathing room between the selected cards and the section box around them, in flow pixels. */
const sectionPadding = 24;

/** A shallow copy is enough: section objects are replaced, never mutated in place. */
function cloneSections(source: readonly WorkflowEditorSection[] | undefined): WorkflowEditorSection[] {
  return (source ?? []).map((section) => ({ ...section }));
}

/**
 * The default name for a visual section: 分区 N, with the smallest free N so a
 * create after a delete does not duplicate a live title. `exceptId` lets an
 * emptied rename fall back to the name the section would get as a new one.
 */
function defaultSectionTitle(sections: readonly WorkflowEditorSection[], exceptId?: string): string {
  const used = new Set<number>();
  for (const section of sections) {
    if (exceptId !== undefined && section.id === exceptId) continue;
    const match = /^分区\s*(\d+)$/.exec((section.title ?? "").trim());
    if (match) used.add(Number(match[1]));
  }
  let index = 1;
  while (used.has(index)) index += 1;
  return `分区 ${index}`;
}

/**
 * EL-19: the execution id lives in exactly one place, the status bar. The top
 * bar names the run by its state chip and lineage only.
 */

/** A section id has to be unique and stable; UUID where the platform offers one. */
function newSectionId(): string {
  return typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
    ? crypto.randomUUID()
    : `section-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

/**
 * What `onSave` may resolve to besides the saved definition itself: the
 * definition plus the server's ParamSpec findings for it (`param_issues` of
 * POST/PUT /v1/workflows in warn mode). The editor shows each issue on its
 * field (Doc C §1 rule 3) until the next save or a new `value`.
 */
export interface XFlowEditorSaveResult {
  workflow: WorkflowDef;
  paramIssues?: ParamIssue[];
}

/**
 * Editor-owned canvas state a save must carry back verbatim (ADR-D4 §2.3):
 * today the visual canvas sections. The host folds it into `@xflow/api`'s
 * `SaveWorkflowOptions` beside `viewport`. A save path that rebuilds
 * `editor_metadata` without it would silently delete the author's grouping.
 *
 * The editor passes this as an optional second `onSave` / `onPublish`
 * argument when sections are in force, and also when an edit emptied the
 * list: a delete has to reach the host as `sections: []` or the persisted
 * metadata would keep the removed boxes. A host whose handler still takes one
 * argument keeps its exact old call shape, and an untouched sectionless
 * workflow keeps the one-argument call.
 */
export interface XFlowEditorSaveContext {
  sections: WorkflowEditorSection[];
}

/**
 * A rejected `onSave` may carry the server's findings the same way: any
 * thrown value with a `paramIssues: ParamIssue[]` property (e.g. the
 * `XFlowApiError` of a 400 `workflow_param_invalid` in enforce mode) has
 * them placed on their fields. The editor does not depend on @xflow/api, so
 * this is duck-typed.
 */
export interface XFlowEditorSaveError {
  message?: string;
  paramIssues?: ParamIssue[];
}

/**
 * What `onRollback` resolves to: the version the server installed and whether
 * it was already the current one (the server's idempotent no-op).
 */
export interface XFlowRollbackResult {
  version: string;
  unchanged: boolean;
}

/**
 * The workbench's two views (§6.8). 编辑 is the definition editor; 运行记录
 * replays one execution's snapshot. The preview switch P2 carried here was
 * replaced by 运行记录 (user ruling 2026-10-19, default ruling 10): a read-only
 * definition is the editing canvas with the 只读 banner, not a third mode.
 */
export type XFlowEditorMode = "edit" | "runs";

export interface XFlowEditorProps {
  /**
   * The definition the editor edits. The host must keep the object identity of
   * the payload it receives through `onChange` (do not re-clone it on every
   * render): the editor uses identity to tell an echo of the draft from a
   * definition the host persisted and swapped in, which decides whether the
   * dirty count resets.
   */
  value: WorkflowDef;
  /** Optional host layout class; useful when the workbench lives below an app header. */
  className?: string;
  /**
   * Back to the workflow list. The top bar renders the ← button only when the
   * host supplies this handler; the editor does not own routing.
   */
  onBack?: () => void;
  runtime?: RuntimeSnapshot;
  onChange?: (value: WorkflowDef) => void;
  /**
   * Persists the draft. Resolve to the saved definition, or to
   * `{ workflow, paramIssues }` (XFlowEditorSaveResult) to also report the
   * server's param issues. Rejections may carry `paramIssues` too
   * (XFlowEditorSaveError).
   *
   * The optional second argument carries editor-owned canvas state the host
   * must persist beside the definition (see `XFlowEditorSaveContext`); it is
   * present when sections are in force or when the editor changed them.
   *
   * Omit and the header draws no 保存 button (an unwired capability is never
   * shown as a disabled control); ⌘S then reports 当前环境不支持保存.
   */
  onSave?: (
    value: WorkflowDef,
    context?: XFlowEditorSaveContext
  ) => Promise<WorkflowDef | XFlowEditorSaveResult> | WorkflowDef | XFlowEditorSaveResult;
  /**
   * Starts a run of the draft. A workflow that declares top-level `params`
   * opens the run dialog first; `options.params` then carries the values the
   * user confirmed, for the host to send as the execute request's `params`.
   * A workflow without declared params runs at once and `options` is
   * `undefined`. A rejection from a dialog-initiated run is shown in the
   * dialog (which stays open), not only in the dock.
   *
   * Omit and the header draws no 运行 button; ⌘↵ then reports
   * 当前环境不支持运行.
   */
  onRun?: (value: WorkflowDef, options?: XFlowRunOptions) => Promise<RuntimeSnapshot> | RuntimeSnapshot;
  /**
   * Runs one node's slice of the workflow (the canvas context menu's 从此节点
   * 运行 / 运行到此节点) and resolves to the resulting snapshot. Optional:
   * without it those menu items stay disabled rather than pretending the host
   * supports a partial run.
   */
  onRunNode?: (
    value: WorkflowDef,
    options: { node: string; mode: "from" | "to" }
  ) => Promise<RuntimeSnapshot> | RuntimeSnapshot;
  /**
   * GET /v1/node-types. Drives the Inspector's parameter form (Doc C) and the
   * save/run blocking mode (`param_validation_mode`). Omit (or pass while it
   * loads / after it fails) and every node gets the "no schema" form: common
   * fields only, parameters edited on the JSON tab.
   */
  nodeTypes?: NodeTypesResponse;
  /** Preferred color mode. Omit to use the editor's local setting (default `system`). */
  appearance?: XFlowEditorAppearance;
  /** Called whenever the user selects a color mode. Persistence belongs to the host. */
  onAppearanceChange?: (appearance: XFlowEditorAppearance) => void;
  /**
   * Restores the canvas pan/zoom saved in `WorkflowEditorMetadata.viewport`
   * (ADR-D4 §2.3), e.g. after `mergeEditorMetadata` on load. Omit it to keep
   * the canvas's own measured auto-fit. Changing it (a new workflow loaded)
   * re-applies the viewport.
   */
  defaultViewport?: Viewport;
  /**
   * Reports the canvas pan/zoom after the user stops panning or zooming, so
   * the host can fold it into `editor_metadata.viewport` on the next save
   * (`splitEditorMetadata` reads it from wherever the host keeps it, not from
   * `WorkflowDef`, since the viewport has no field there).
   */
  onViewportChange?: (viewport: Viewport) => void;
  /**
   * The workflow's visual canvas sections (`GetWorkflowResult.sections`,
   * ADR-D4 §2.3 / spec §6.2). Purely visual grouping boxes: the canvas draws
   * them behind the cards and the outline groups by them.
   *
   * The editor seeds its own section state from this prop (a new value or a
   * different workflow resets it) and lets the user create a section from the
   * canvas selection, rename it inline, and delete it after a confirmation.
   * Saves and publishes report the editor's current list through
   * `XFlowEditorSaveContext`, so the host can persist
   * `editor_metadata.sections`. Sections are deliberately outside the
   * `WorkflowDef` undo history.
   */
  sections?: readonly WorkflowEditorSection[];
  /**
   * The host's GET /v1/node-types failed. Shows the 节点类型加载失败 banner;
   * the Inspector already falls back to JSON parameter editing when `nodeTypes`
   * is absent, and the canvas and connections are unaffected.
   */
  nodeTypesError?: { message?: string };
  /** Re-fetches node types. The banner's 重试 button exists only with it. */
  onRetryNodeTypes?: () => void;
  /**
   * Fetches the latest saved definition and replaces `value` with it, for the
   * 保存失败：工作流已被更新 banner (a rejected `onSave` with status 409 and
   * code `workflow_conflict`). The 重新加载 button exists only with it.
   */
  onReloadLatest?: () => void;
  /** Saves the current draft as a new workflow. The 另存为副本 button exists only with it. */
  onSaveAsCopy?: (definition: WorkflowDef) => void;
  /**
   * Publishes the draft under a new version label (§6.10): the host PUTs
   * `value` — whose `version` the publish dialog set — and resolves like
   * `onSave`. Omit and the header draws no 发布 button;
   * `capabilities.workflow === false` hides it with the rest of the write
   * actions. The second argument is the same optional save context `onSave`
   * receives.
   */
  onPublish?: (
    value: WorkflowDef,
    context?: XFlowEditorSaveContext
  ) => Promise<WorkflowDef | XFlowEditorSaveResult> | WorkflowDef | XFlowEditorSaveResult;
  /**
   * GET /v1/workflows/{id}/versions. The version chip opens the history panel
   * only when this is present; the publish dialog also reads the online
   * version and hash from it. Called each time the panel or dialog opens.
   */
  onLoadVersions?: () => Promise<XFlowWorkflowVersions> | XFlowWorkflowVersions;
  /**
   * 查看 on a history row. The host replaces `value` with that version's
   * definition and sets `historicalVersion`; the editor turns read-only.
   */
  onViewVersion?: (version: string) => void;
  /**
   * 回滚到此, after the history panel's confirmation. Rejection with 409
   * `workflow_version_unavailable` disables that row and keeps the reason on
   * it. Omit and every row's rollback stays disabled.
   */
  onRollback?: (version: string) => Promise<XFlowRollbackResult> | XFlowRollbackResult;
  /**
   * The archived version the host loaded into `value`. A value makes the
   * editor read-only and switches the version chip to 「vX · 历史」; the
   * history banner carries the return entry.
   */
  historicalVersion?: string;
  /** Leaves the archived view. The history banner's 退出历史 exists only with it. */
  onExitHistory?: () => void;
  /**
   * Why the viewer may not edit (e.g. no write scope in the namespace). A value
   * shows the 只读 banner, closes every editing surface and hides 保存 / 发布 /
   * 运行 rather than disabling them (§6.5.1 / §6.10).
   */
  readOnlyReason?: string;
  /**
   * The capability bits the host derived from GET /v1/current-user's scopes
   * (`capabilitiesFromScopes` in `@xflow/core`). The editor never requests
   * them itself. Omit the prop to keep every control enabled, preserving the
   * pre-capabilities host contract; `workflow: false` makes the editor
   * read-only exactly like `readOnlyReason`, without needing a reason string.
   */
  capabilities?: XFlowEditorCapabilities;
  /**
   * The execution the host is tracking (structurally an `@xflow/api`
   * `ExecutionDetail`). A value floats the §6.3 run bar over the canvas; the
   * host polls GET /v1/executions/{id} and answers actions by replacing this
   * prop. Omit it and the bar does not exist.
   */
  execution?: XFlowExecution;
  /**
   * The workflow's newest recorded execution, read by the host on page load
   * without opening 运行记录 (a lightweight `GET /v1/executions` row with
   * `workflow_id` and `page_size=1`). The Inspector overview's 最近运行 row
   * falls back to it when neither a tracked execution nor a loaded list page
   * exists, so the row is present on first load. Omit it and the row stays
   * absent until one of those arrives; the editor never requests the API.
   */
  latestRun?: XFlowExecution;
  /**
   * Asks the host to run one pause / resume / cancel on the tracked execution.
   * The host calls the API and feeds the refreshed detail back through
   * `execution`; a rejection surfaces as the editor's operation error (the host
   * owns the 403 toast and capability refresh). Omit and the bar's buttons are
   * disabled.
   */
  onExecutionAction?: (
    executionId: string,
    action: ExecutionControlAction
  ) => Promise<void> | void;
  /** Called after a run-bar count selects a node on the canvas (host-side locate). */
  onLocateNode?: (nodeName: string) => void;
  /** 查看运行记录. The host owns routing; omit and the link stays disabled. */
  onOpenRunHistory?: () => void;
  /** 打开子执行 from the Inspector's 运行 tab. Omit and the link is disabled. */
  onOpenExecution?: (executionId: string) => void;
  /**
   * The console user's verified subject (GET /v1/current-user). The approval
   * dialog uses it only to choose the signal name and to decide whether this
   * person may act; the server injects `_actor` into the payload, so the editor
   * never sends an identity.
   */
  currentUserSubject?: string;
  /**
   * Delivers an approval signal (POST /v1/executions/{id}/signals). Omit and
   * the dialog is read-only: the editor never fakes a submitted decision.
   */
  onSignal?: (executionId: string, signal: XFlowApprovalSignal) => Promise<void> | void;
  /**
   * Revokes a delivered-but-unconsumed signal (DELETE /signals/{name}).
   * Omit and the dialog has no 撤回 entry.
   */
  onRevokeSignal?: (executionId: string, name: string) => Promise<void> | void;
  /**
   * How long a terminal run bar stays before hiding itself, in ms. The editor
   * times it (default 5000); `null` keeps the bar until the user closes it.
   */
  runBarDismissMs?: number | null;
  /**
   * Maps the tracked execution's trace id to its page in the host's tracing
   * system (WB-06). The diagnostics drawer's 运行日志 tab renders
   * 在追踪系统打开 only when this is supplied; the editor never builds a
   * tracing URL on its own.
   */
  traceHref?: (traceId: string) => string;
  /**
   * The active view. Omit to let the switch keep its own state; the host owns
   * `?exec=` and passes this so a reload or a shared URL lands in the same
   * view. `编辑` is the definition (read-only when the viewer may not write).
   */
  mode?: XFlowEditorMode;
  /** Reports a switch. The host may reject it by not changing `mode`. */
  onModeChange?: (mode: XFlowEditorMode) => void;
  /**
   * The accumulated GET /v1/executions pages for the current filter, keyed by
   * the host to this workflow (`workflow_id`). Page 1 replaces the rows; later
   * pages append. Omit it and 运行记录 shows its empty state.
   */
  executionList?: XFlowExecutionListState;
  /**
   * Asks the host for one execution-list page. Called on mount, on a filter
   * change (page 1) and when the scrolled list nears its end. The editor never
   * requests the API itself.
   */
  onLoadExecutions?: (query: XFlowExecutionListQuery) => void;
  /** The execution whose snapshot the run-record mode replays. */
  selectedExecution?: XFlowExecution;
  /** Row click in the execution list; the host loads the detail and owns `?exec=`. */
  onSelectExecution?: (executionId: string) => void;
  /**
   * The definition captured for {@link selectedExecution} — the host reads
   * `GET /v1/workflows/{id}/versions/{workflow_version}` and passes it here.
   * When the version is unavailable the host passes the current definition and
   * sets {@link executionDefinitionStale}.
   */
  executionSnapshotWorkflow?: WorkflowDef;
  /**
   * The run's definition version is unknown (the execution recorded none, or
   * the server could not resolve it), so the canvas is replaying the current
   * definition. The status bar says so; it does not claim the definition
   * changed, because nothing here proves that.
   */
  executionDefinitionStale?: boolean;
  /**
   * The replay runtime the host derived with
   * `executionDetailToRuntimeSnapshot(selectedExecution)`. Kept separate from
   * `runtime` so switching back to 编辑 keeps the live run's colours.
   */
  executionSnapshotRuntime?: RuntimeSnapshot;
  /**
   * §6.9 重跑…. The host owns POST /v1/executions/{id}/rerun and the follow-up
   * (select the new execution, toast a queue position). Omit and every rerun
   * entry stays hidden — the editor never fakes a submitted rerun.
   */
  onRerun?: (request: XFlowRerunRequest) => Promise<XFlowRerunResult> | XFlowRerunResult;
}

/**
 * The save tooltip's default copy. It already names the shortcut, so fold 4's
 * short `（⌘S）` suffix must not be appended to it — the other states carry no
 * shortcut and do get the suffix (see the save button's Tooltip).
 */
const DEFAULT_SAVE_TOOLTIP = "保存工作流（⌘ / Ctrl + S）";

/**
 * Popconfirm hardcodes both footer buttons to `size="small"`
 * (antd/es/popconfirm/PurePanel), so the header's 28px density step would pull
 * them down to 22. They render beside the title, outside any content slot a
 * ConfigProvider could wrap, and theming the whole Popconfirm would take the
 * trigger button off the header step too. Pin only the buttons, to the
 * foundation small control height.
 */
const CONFIRM_BUTTON_STYLE = { height: foundationTokens.controlHeightSm } as const;

/** Debounce of a parseable parameters-JSON edit before it commits (Doc C §6.2). */
const parameterDraftDebounceMs = 300;

function errorMessage(error: unknown, fallback: string): string {
  return error instanceof Error ? error.message : fallback;
}

function isSaveResult(value: unknown): value is XFlowEditorSaveResult {
  return Boolean(value) && typeof value === "object" && "workflow" in (value as object)
    && typeof (value as { workflow?: unknown }).workflow === "object" && (value as { workflow?: unknown }).workflow !== null;
}

function paramIssuesOf(error: unknown): ParamIssue[] | undefined {
  const issues = error && typeof error === "object" ? (error as XFlowEditorSaveError).paramIssues : undefined;
  return Array.isArray(issues) ? issues : undefined;
}

export function XFlowEditor({
  value,
  className,
  onBack,
  runtime,
  onChange,
  onSave,
  onRun,
  onRunNode,
  nodeTypes: sourceNodeTypes,
  appearance: controlledAppearance,
  onAppearanceChange,
  defaultViewport,
  onViewportChange,
  sections,
  nodeTypesError,
  onRetryNodeTypes,
  onReloadLatest,
  onSaveAsCopy,
  onPublish,
  onLoadVersions,
  onViewVersion,
  onRollback,
  historicalVersion,
  onExitHistory,
  readOnlyReason,
  capabilities,
  execution,
  latestRun,
  onExecutionAction,
  onLocateNode,
  onOpenRunHistory,
  onOpenExecution,
  currentUserSubject,
  onSignal,
  onRevokeSignal,
  runBarDismissMs,
  traceHref,
  mode: controlledMode,
  onModeChange,
  executionList,
  onLoadExecutions,
  selectedExecution,
  onSelectExecution,
  executionSnapshotWorkflow,
  executionDefinitionStale,
  executionSnapshotRuntime,
  onRerun
}: XFlowEditorProps): React.ReactElement {
  // Memoised per response inside localizeNodeTypes, so identity-keyed caches
  // downstream (node library, form compiler) keep hitting.
  const nodeTypes = localizeNodeTypes(sourceNodeTypes, nodeFormCatalog);
  const [uncontrolledAppearance, setUncontrolledAppearance] =
    React.useState<XFlowEditorAppearance>("system");
  const activeAppearance = controlledAppearance ?? uncontrolledAppearance;
  const resolvedAppearance = useResolvedAppearance(activeAppearance);
  const reducedMotion = useReducedMotion();
  // AntD's MotionWrapper starts without a provider and adds one the first time
  // `token.motion` changes, which remounts the whole subtree — toggling the OS
  // "reduce motion" switch would otherwise drop the editor's in-memory state.
  // Pinning motion off for the first commit makes the wrapper permanent; the
  // real value lands on the commit right after mount and only updates it.
  const [motionReady, setMotionReady] = React.useState(false);
  React.useEffect(() => setMotionReady(true), []);
  const editorThemeConfig = React.useMemo(
    () => createEditorThemeConfig(resolvedAppearance, { reducedMotion: !motionReady || reducedMotion }),
    [resolvedAppearance, motionReady, reducedMotion]
  );
  const changeAppearance = React.useCallback(
    (nextAppearance: XFlowEditorAppearance) => {
      if (controlledAppearance === undefined) {
        setUncontrolledAppearance(nextAppearance);
      }
      onAppearanceChange?.(nextAppearance);
    },
    [controlledAppearance, onAppearanceChange]
  );
  const [draftWorkflow, setDraftWorkflow] = React.useState<WorkflowDef>(value);
  // The definition the version chip counts against: the last `value` the host
  // replaced, or the definition the last successful save persisted. Never
  // updated by ordinary edits, so undo back to it reports zero changes.
  const [baselineWorkflow, setBaselineWorkflow] = React.useState<WorkflowDef>(value);
  const draftRevisionRef = React.useRef(0);
  /** Counts the definitions the host has replaced `value` with, to tell a stale save answer from a current one. */
  const valueEpochRef = React.useRef(0);
  const latestDraftRef = React.useRef<WorkflowDef>(value);
  const historyRef = React.useRef<WorkflowHistory>({ undo: [], redo: [] });
  const [history, setHistory] = React.useState<WorkflowHistory>({ undo: [], redo: [] });
  // §6.2 visual sections are editor metadata, not part of the WorkflowDef the
  // history snapshots. They live in their own state seeded from the host's
  // `sections` prop (ADR-D4 §2.3); the host remains the persistence owner.
  const [editorSections, setEditorSections] = React.useState<WorkflowEditorSection[]>(() => cloneSections(sections));
  // A host may pass a fresh-but-equal array on every render, so a sync keyed on
  // prop identity would erase an in-progress edit. Compare content instead, and
  // also reset when the workflow itself changes.
  const sectionsSignature = JSON.stringify(sections ?? []);
  const sectionsPropRef = React.useRef({ signature: sectionsSignature, workflowId: value.id });
  /**
   * Whether this editor changed the sections since the prop last arrived. A
   * save must clear persisted sections when the user deleted the last one, so
   * the save context is sent for a dirty list even when it is now empty.
   */
  const sectionsDirtyRef = React.useRef(false);
  React.useEffect(() => {
    const previous = sectionsPropRef.current;
    // A draft gaining its server id after a save is not a workflow switch and
    // must not discard edits the just-accepted save carried; only a defined id
    // replaced by another defined id is.
    const switchedWorkflow =
      previous.workflowId !== undefined && value.id !== undefined && previous.workflowId !== value.id;
    const contentChanged = previous.signature !== sectionsSignature;
    sectionsPropRef.current = { signature: sectionsSignature, workflowId: value.id };
    if (!switchedWorkflow && !contentChanged) return;
    setEditorSections(cloneSections(sections));
    sectionsDirtyRef.current = false;
  }, [sections, sectionsSignature, value.id]);
  const updateSections = React.useCallback(
    (update: (current: WorkflowEditorSection[]) => WorkflowEditorSection[]) => {
      sectionsDirtyRef.current = true;
      setEditorSections(update);
    },
    []
  );
  const [canvasTool, setCanvasTool] = React.useState<CanvasTool>("select");
  const [localRuntime, setLocalRuntime] = React.useState<RuntimeSnapshot | undefined>(runtime);
  const editorRootRef = React.useRef<HTMLElement | null>(null);
  const editorWidth = useEditorWidth(editorRootRef);
  const widthTier = layoutTier(editorWidth);
  const [layoutPolicy, setLayoutPolicy] = React.useState<LayoutPolicy>("auto");
  const layout: EditorLayout = layoutPolicy === "compact" || widthTier === "compact" ? "c" : "a";
  // §6.0「拖动调整宽度」(2026-11-06): the two docked columns are a user
  // preference shared by every workflow, so the stored widths carry no id. The
  // compact drawer keeps its default width; only the docked grid uses these.
  const [storedPanelWidths, setStoredPanelWidths] = React.useState<PanelWidths>(readPanelWidths);
  const [resizingPanel, setResizingPanel] = React.useState<PanelSide | undefined>();
  // §6.3 (2026-11-04): the top bar folds on its own measured width, not on the
  // layout tier. `compactToolbar` stays only for the panel/drawer decisions.
  const toolbarRef = React.useRef<HTMLElement | null>(null);
  const toolbarFold = toolbarFoldLevel(useEditorWidth(toolbarRef, "border"));
  const compactToolbar = layout !== "a";
  const [compactDrawer, setCompactDrawer] = React.useState<"left" | "right" | undefined>();
  const [leftDrawerTab, setLeftDrawerTab] = React.useState<"library" | "variables" | "executions">("library");
  const [desktopRailSection, setDesktopRailSection] = React.useState<"library" | "variables">("library");
  const nodeLibrarySearchRef = React.useRef<InputRef | null>(null);
  const nodeLibrarySearchButtonRef = React.useRef<HTMLButtonElement | null>(null);
  // §6.0.1 (2026-11-07): the box is not permanent; its title-bar key opens it.
  const [nodeLibrarySearchOpen, setNodeLibrarySearchOpen] = React.useState(false);
  // Bumped by the "/" shortcut; the effect below focuses the search once the
  // library column (re)mounted by the same gesture is in the DOM.
  const [librarySearchFocusNonce, setLibrarySearchFocusNonce] = React.useState(0);
  /** The 常用 group's recent types (localStorage-backed, shared across workflows). */
  const [recentNodeTypes, setRecentNodeTypes] = React.useState<string[]>(() => readRecentNodeTypes());
  const [nodeSearchOpen, setNodeSearchOpen] = React.useState(false);
  /** Bumped per open so the panel starts with an empty query (E2b review). */
  const [nodeSearchNonce, setNodeSearchNonce] = React.useState(0);
  const nodeSearchRef = React.useRef<InputRef | null>(null);
  /** The element to focus again when the locate panel closes. */
  const locateTriggerRef = React.useRef<HTMLElement | null>(null);
  const title = draftWorkflow.name ?? "未命名工作流";
  const nodes = draftWorkflow.nodes ?? [];
  // §6.13: one declared-category map from the schemas, shared by the canvas, the
  // outline, the node library and the diagnostics mix.
  const nodeCategories = React.useMemo(() => nodeCategoriesFromTypes(nodeTypes), [nodeTypes]);
  // E-A: the card speaks the descriptor's display name instead of the raw type
  // id; the id stays in the inspector. Same source as the node library, so the
  // tile and the card always name a type the same way.
  const nodeTypeLabels = React.useMemo(() => {
    const labels: Record<string, string> = Object.create(null);
    for (const descriptor of nodeLibraryDescriptors(nodeTypes)) labels[descriptor.type] = descriptor.label;
    return labels;
  }, [nodeTypes]);
  // The preview compares `nodeIcon` by reference in `PreviewNodeData` and the
  // flow-node memo, so it must keep one identity for the editor's lifetime. The
  // ref hands it the latest category map without changing that identity.
  const nodeCategoriesRef = React.useRef(nodeCategories);
  nodeCategoriesRef.current = nodeCategories;
  const canvasNodeIcon = React.useCallback(
    (node: GraphNode): React.ReactNode =>
      nodeTypeGlyph(node.type) ?? categoryGlyphFor(node.type, nodeCategoriesRef.current[node.type]),
    []
  );
  // §6.1.1 card summaries, resolved once per definition: the preview only
  // draws rows it is handed, so field labels and formatting stay on this side
  // of the package boundary (and follow the localized schemas). The replay
  // resolves them against the snapshot's definition, not the live draft.
  const summariesFor = React.useCallback((workflow: WorkflowDef | undefined) => {
    if (!nodeTypes || !workflow) return undefined;
    // Null-prototype: a node keyed `constructor` would otherwise read an
    // inherited function where the card expects an array of rows.
    const byNode: Record<string, readonly CardSummaryRow[]> = Object.create(null);
    for (const node of workflow.nodes ?? []) {
      const schema = formSchemaForNode(nodeTypes, node);
      // An undeclared card_summary still draws the spec's required fallback.
      const rows = schema ? cardSummaryRows(schema, node.parameters) : [];
      if (rows.length > 0) byNode[nodeKey(node)] = rows;
    }
    return byNode;
  }, [nodeTypes]);
  const nodeSummaries = React.useMemo(
    () => summariesFor(draftWorkflow),
    [draftWorkflow, summariesFor]
  );
  // The publish diff's 摘要 row (§6.10): the same rows the card would draw, as
  // one line. A node whose card shows nothing has no summary to compare.
  const cardSummaryText = React.useCallback((node: WorkflowNode): string | undefined => {
    const schema = formSchemaForNode(nodeTypes, node);
    if (!schema) return undefined;
    const rows = cardSummaryRows(schema, node.parameters);
    return rows.length > 0 ? rows.map((row) => `${row.label} ${row.value}`).join(" · ") : undefined;
  }, [nodeTypes]);
  // The chip counts against the loaded/saved baseline, so an undo that returns
  // the draft to that baseline reports zero changes again (§6.3). The very same
  // array is the publish dialog's structured diff (§6.10 requires one source).
  const changes = React.useMemo(
    () => workflowChanges(baselineWorkflow, draftWorkflow, { cardSummary: cardSummaryText }),
    [baselineWorkflow, draftWorkflow, cardSummaryText]
  );
  const unsavedChanges = changes.length;
  // "基于 vX" names the definition the changes are measured against, so the
  // version comes from the baseline, not the draft: editing the version field
  // must not make the chip claim the edit is based on the new, unsaved value.
  const versionChip = versionChipState({
    persisted: Boolean(baselineWorkflow.id),
    version: baselineWorkflow.version,
    changes: unsavedChanges,
    historicalVersion
  });
  // §6.3: the bar splits the old single chip in two — the version the bar names
  // and the unsaved count. `versionChip` above stays the diagnostics label and
  // the clean-state predicate; these two drive what is actually drawn.
  const versionChipView = versionChipContent({
    persisted: Boolean(baselineWorkflow.id),
    version: baselineWorkflow.version,
    historicalVersion
  });
  const draftChipView = draftChipContent({
    persisted: Boolean(baselineWorkflow.id),
    version: baselineWorkflow.version,
    changes: unsavedChanges,
    historicalVersion
  });
  const titleTooltip = [draftWorkflow.id, draftWorkflow.version ? `v${draftWorkflow.version}` : undefined]
    .filter((part): part is string => Boolean(part))
    .join(" · ") || undefined;
  // §6.3: id · N 个节点 · 时区 · 超时 Nh. An absent field drops only its own
  // segment; the node count always exists.
  const subtitle = [
    draftWorkflow.id,
    `${nodes.length} 个节点`,
    draftWorkflow.settings?.timezone,
    draftWorkflow.settings?.timeout
      ? `超时 ${formatNodeTimeout(draftWorkflow.settings.timeout)}`
      : undefined
  ]
    .filter((part): part is string => Boolean(part))
    .join(" · ");
  // §6.8: the switch is 编辑 | 运行记录. A controlled `mode` is the host's
  // (it owns `?exec=`); without one the editor keeps its own state.
  const [uncontrolledMode, setUncontrolledMode] = React.useState<XFlowEditorMode>("edit");
  const viewMode: XFlowEditorMode = controlledMode ?? uncontrolledMode;
  const runsMode = viewMode === "runs";
  /**
   * The execution the editor is currently acting on: the selected historic
   * record in 运行记录, or the live run otherwise. Approval reads both the
   * node ledger and the dialog's identity from this one value, so a replay can
   * never open a dialog over the edit run (or vice versa).
   */
  const trackedExecution = runsMode ? selectedExecution : execution;
  /** The canvas instance is remounted per mode so a saved edit viewport can be restored. */
  const [canvasEpoch, setCanvasEpoch] = React.useState(0);
  const [restoreViewport, setRestoreViewport] = React.useState<Viewport | undefined>(defaultViewport);
  const editViewportRef = React.useRef<Viewport | undefined>(defaultViewport);
  const editSelectionRef = React.useRef<string | undefined>(undefined);
  const previousModeRef = React.useRef<XFlowEditorMode>(viewMode);
  // Panel collapse is restored per workflow (§6.0). `panelStateKey` tracks the
  // workflow the two flags belong to, so a rename does not write the previous
  // workflow's flags under the new id and an id swap cannot race the restore.
  const [panelStateKey, setPanelStateKey] = React.useState(value.id);
  const [leftCollapsed, setLeftCollapsed] = React.useState(() => readPanelCollapse(value.id)?.leftCollapsed ?? false);
  const [rightCollapsed, setRightCollapsed] = React.useState(() => readPanelCollapse(value.id)?.rightCollapsed ?? false);

  React.useEffect(() => {
    if (panelStateKey === value.id) return;
    // A workflow's first save adopts the id on the same mounted editor. That is
    // not a workflow swap: keep the flags the user just set and start
    // persisting them under the new id (the write effect below does that).
    if (panelStateKey === undefined && value.id !== undefined) {
      setPanelStateKey(value.id);
      return;
    }
    const restored = readPanelCollapse(value.id);
    setLeftCollapsed(restored?.leftCollapsed ?? false);
    setRightCollapsed(restored?.rightCollapsed ?? false);
    setPanelStateKey(value.id);
  }, [panelStateKey, value.id]);

  React.useEffect(() => {
    if (!value.id || panelStateKey !== value.id) return;
    writePanelCollapse(value.id, { leftCollapsed, rightCollapsed });
  }, [leftCollapsed, panelStateKey, rightCollapsed, value.id]);
  const [shortcutsOpen, setShortcutsOpen] = React.useState(false);
  // Keep the workbench canvas-first. Validation, execution, and failures open
  // this surface on demand so operational feedback is never hidden. In memory
  // only: it always starts collapsed.
  const [dock, setDock] = React.useState<DockState>("collapsed");
  const dockControllerRef = React.useRef<DiagnosticsDockController | null>(null);
  /** The canvas frame: the focus target for 定位 when the node's card is not rendered. */
  const canvasFrameRef = React.useRef<HTMLDivElement | null>(null);
  /** The run toast, measured against the preview's top floats (see the effect below). */
  const runBarRowRef = React.useRef<HTMLDivElement | null>(null);
  // A run toast wider than the gap between the canvas's top floats would cover
  // 添加节点 / 定位节点 (the baseline's float row has the same collision below
  // ~1400px). There is no allowed container breakpoint for "how wide is this
  // execution's toast", so the toast is measured and drops one float row instead.
  const [runBarStacked, setRunBarStacked] = React.useState(false);
  /** The auto-open points: a closed dock docks; an expanded one is never pressed back down. */
  const revealDock = React.useCallback(() => setDock((current) => (current === "collapsed" ? "docked" : current)), []);
  /** Where focus goes when the banner holding it goes away (重试 succeeded, 重新加载 replaced the value). */
  const focusCanvasFrame = React.useCallback(() => canvasFrameRef.current?.focus({ preventScroll: true }), []);
  const [saving, setSaving] = React.useState(false);
  // Render state lags a same-tick second trigger (button + shortcut); the ref
  // is the in-flight guard, `saving` only drives the button's loading state.
  const savingRef = React.useRef(false);
  // The run-parameters dialog: set while it is open. A workflow that declares
  // `params` cannot start without them (the server answers 400), so Run opens
  // this instead of calling `onRun` at once.
  const [runParamsRequest, setRunParamsRequest] = React.useState<RunParamsRequest>();
  // §6.10 publish / version history. The editor never requests: the host owns
  // `onLoadVersions` / `onPublish` / `onRollback`, these states only hold what
  // came back and which surface is open.
  const [publishOpen, setPublishOpen] = React.useState(false);
  const [publishVersion, setPublishVersion] = React.useState("");
  const [publishError, setPublishError] = React.useState<string>();
  const [publishing, setPublishing] = React.useState(false);
  const publishingRef = React.useRef(false);
  /** The suggested label the field last adopted; a user-typed label is never overwritten. */
  const publishSuggestedRef = React.useRef("");
  const [versionsOpen, setVersionsOpen] = React.useState(false);
  const [versionsState, setVersionsState] = React.useState<{
    data?: XFlowWorkflowVersions;
    error?: string;
    loading?: boolean;
  }>({});
  const [versionLoadNonce, setVersionLoadNonce] = React.useState(0);
  /** version → the reason the server refused its rollback, pinned to that row. */
  const [blockedVersions, setBlockedVersions] = React.useState<Record<string, string>>({});
  const [rollingBackVersion, setRollingBackVersion] = React.useState<string>();
  const rollingBackRef = React.useRef(false);
  const [operationStatus, setOperationStatus] = React.useState(() => value.id ? "已保存" : "未保存");
  const [operationError, setOperationError] = React.useState<string>();
  const [selection, setSelection] = React.useState<CanvasSelection>(() => {
    const initial = defaultSelectedKey(nodes);
    return initial === undefined ? { keys: [] } : { keys: [initial], primary: initial };
  });
  /** The primary selection's key: the Inspector, outline and run actions read this. */
  const selectedKey = selection.primary;
  const selectedKeys = selection.keys;
  /** Replaces the whole selection with one node (every pre-multi-select caller). */
  const setSelectedKey = React.useCallback((key?: string) => {
    setSelection(key === undefined ? { keys: [] } : { keys: [key], primary: key });
  }, []);
  /**
   * Applies the canvas's selection report. `primaryId` is the node a single
   * click or toggle just picked; without one the current primary is kept while
   * it remains selected, else the first key (the preview reports graph order)
   * takes over.
   */
  const applyCanvasSelection = React.useCallback((keys: readonly string[], primaryId?: string) => {
    setSelection((current) => {
      const nextKeys = [...new Set(keys)];
      const primary = primaryId !== undefined && nextKeys.includes(primaryId)
        ? primaryId
        : current.primary !== undefined && nextKeys.includes(current.primary)
          ? current.primary
          : nextKeys[0];
      if (
        current.primary === primary
        && current.keys.length === nextKeys.length
        && current.keys.every((key, index) => key === nextKeys[index])
      ) {
        return current;
      }
      return primary === undefined ? { keys: nextKeys } : { keys: nextKeys, primary };
    });
  }, []);
  const selectedIndex = nodes.findIndex((node, index) => nodeKey(node, index) === selectedKey);
  const selectedNode = selectedIndex >= 0 ? nodes[selectedIndex] : undefined;
  /** The runtime snapshot's key for the selected node (the drawer's 输出 tab, WB-04). */
  const selectedName = selectedNode ? nodeName(selectedNode, selectedIndex) : undefined;
  const selectedKeyRef = React.useRef(selectedKey);
  selectedKeyRef.current = selectedKey;
  /** §6.9: the execution and optional node the rerun dialog was opened from. */
  const [rerunTarget, setRerunTarget] = React.useState<{ executionId: string; node?: string }>();
  const openRerun = React.useCallback((executionId: string, node?: string) => {
    setRerunTarget({ executionId, node });
  }, []);
  /** The working view: the replay's definition while 运行记录 is active. */
  const canvasWorkflow: WorkflowDef = runsMode
    ? executionSnapshotWorkflow ?? {
      name: draftWorkflow.name,
      spec: draftWorkflow.spec,
      nodes: [],
      connections: {}
    }
    : draftWorkflow;
  const canvasNodeSummaries = React.useMemo(
    () => (runsMode ? summariesFor(executionSnapshotWorkflow) : nodeSummaries),
    [executionSnapshotWorkflow, nodeSummaries, runsMode, summariesFor]
  );
  // §6.8 rerun derivation: the start node says 重跑起点, everything upstream of
  // it says 沿用原执行结果. Both come from this run's lineage + snapshot graph.
  const replayMetaNotes = React.useMemo(() => {
    if (!runsMode || !selectedExecution?.rerunFrom) return undefined;
    if (!executionSnapshotWorkflow) return undefined;
    const notes: Record<string, string> = Object.create(null);
    for (const name of upstreamNodeNames(executionSnapshotWorkflow, selectedExecution.rerunFrom)) {
      notes[name] = "沿用原执行结果";
    }
    const nodes = executionSnapshotWorkflow.nodes ?? [];
    if (nodes.some((node, index) => nodeName(node, index) === selectedExecution.rerunFrom)) {
      notes[selectedExecution.rerunFrom] = "重跑起点";
    }
    return notes;
  }, [executionSnapshotWorkflow, runsMode, selectedExecution?.rerunFrom]);
  // The replay selects inside the snapshot definition, not the draft: the two
  // graphs can differ, so a key present in one may be absent from the other.
  const replayNodes = canvasWorkflow.nodes ?? [];
  const replaySelectedIndex = runsMode
    ? replayNodes.findIndex((node, index) => nodeKey(node, index) === selectedKey)
    : -1;
  const replaySelectedNode = replaySelectedIndex >= 0 ? replayNodes[replaySelectedIndex] : undefined;
  const replaySelectedName = replaySelectedNode
    ? nodeName(replaySelectedNode, replaySelectedIndex)
    : undefined;
  // §6.9 entry from the 运行 tab: only a rerunnable source execution offers it.
  const selectedRerunnable = selectedExecution
    ? workflowStatusMeta[selectedExecution.status].ops.includes("rerun")
    : false;
  const replayRerunFromNode =
    runsMode && selectedExecution && selectedRerunnable && onRerun && replaySelectedName
      ? () => openRerun(selectedExecution.executionId, replaySelectedName)
      : undefined;
  // Entering the replay keeps the edit selection and viewport for the way back;
  // leaving it restores both and remounts the canvas so `defaultViewport` takes.
  React.useEffect(() => {
    if (previousModeRef.current === viewMode) return;
    previousModeRef.current = viewMode;
    if (viewMode === "runs") {
      editSelectionRef.current = selectedKeyRef.current;
      setSelectedKey(undefined);
      // The replay renders its status bar in place of the diagnostics dock, so
      // an expanded dock would leave the workbench inert with no control left
      // on screen to collapse it. Converge to 停靠 before it is unmounted.
      setDock((current) => (current === "expanded" ? "docked" : current));
    } else {
      setRestoreViewport(editViewportRef.current);
      setSelectedKey(editSelectionRef.current);
    }
    setCanvasEpoch((epoch) => epoch + 1);
  }, [viewMode]);
  const changeMode = React.useCallback((next: XFlowEditorMode) => {
    if (next === viewMode) return;
    if (controlledMode === undefined) setUncontrolledMode(next);
    onModeChange?.(next);
  }, [controlledMode, onModeChange, viewMode]);
  // §6.11: 查看执行 needs the `execution` scope. Undefined keeps the
  // pre-capabilities host contract (everything enabled); only an explicit false
  // hides the entry. A host can still hand over `mode="runs"` (a shared ?exec=
  // URL, a scope refresh in flight), so the mode falls back as well: without
  // the entry there would be no way back to 编辑.
  const canViewExecutions = capabilities?.execution !== false;
  React.useEffect(() => {
    if (!canViewExecutions && viewMode === "runs") changeMode("edit");
  }, [canViewExecutions, changeMode, viewMode]);
  // Only the edit canvas's viewport is remembered and forwarded; a replay pans
  // its own snapshot without moving the view the user returns to.
  const handleViewportChange = React.useCallback((viewport: Viewport) => {
    editViewportRef.current = viewport;
    onViewportChange?.(viewport);
  }, [onViewportChange]);
  /**
   * The §6.12 dialog's target: one node of the tracked execution. Keyed by the
   * execution id too, so a new run can never leave the dialog over a node of
   * the previous one.
   */
  const [approvalTarget, setApprovalTarget] = React.useState<{ executionId: string; nodeName: string }>();
  const openApprovalFor = React.useCallback((approvalNodeName: string) => {
    if (!trackedExecution) return;
    setApprovalTarget({ executionId: trackedExecution.executionId, nodeName: approvalNodeName });
  }, [trackedExecution]);
  // A target whose node left the suspended state (a decision closed the gate,
  // the run moved on) closes the dialog: it would otherwise show a stale wait.
  React.useEffect(() => {
    if (!approvalTarget) return;
    if (!trackedExecution || trackedExecution.executionId !== approvalTarget.executionId) {
      setApprovalTarget(undefined);
      return;
    }
    const node = trackedExecution.nodes?.find((candidate) => candidate.name === approvalTarget.nodeName);
    if (!node || node.status !== "suspended") setApprovalTarget(undefined);
  }, [approvalTarget, trackedExecution]);
  /**
   * Suspended approval cards get the chain/progress line and a 处理 action
   * (§6.12); every other suspended card keeps the preview's 等待信号.
   */
  const approvalNotes = React.useMemo(() => {
    const notes: Record<string, { text: string; action: string }> = {};
    for (const execNode of trackedExecution?.nodes ?? []) {
      if (execNode.status !== "suspended") continue;
      // The run's own definition (the version snapshot in 运行记录) decides
      // whether this card is an approval gate and what its chain looks like.
      const def = workflowNodeByName(canvasWorkflow, execNode.name);
      if (!def || def.type !== APPROVAL_NODE_TYPE) continue;
      const params = approvalParamsFrom(def.parameters);
      const progress = approvalProgress(params.approvers ?? [], approvalDecisions(execNode.output));
      notes[execNode.name] = { text: approvalWaitText(params.mode, progress), action: "处理" };
    }
    return notes;
  }, [canvasWorkflow, trackedExecution]);
  /** The first suspended approval of the tracked execution, if there is one. */
  const firstApprovalNode = React.useMemo(() => {
    for (const execNode of trackedExecution?.nodes ?? []) {
      if (execNode.status !== "suspended") continue;
      if (workflowNodeByName(canvasWorkflow, execNode.name)?.type === APPROVAL_NODE_TYPE) return execNode.name;
    }
    return undefined;
  }, [canvasWorkflow, trackedExecution]);
  // An archived version is opened read-only (§6.10): 查看 must never edit history.
  const readOnly = Boolean(readOnlyReason) || capabilities?.workflow === false || historicalVersion !== undefined;
  // Writes stay available while viewing history (回滚 is the one write this
  // state offers), so this is deliberately not `!readOnly`: it drops only the
  // reasons that remove the workflow scope itself.
  const canWriteWorkflow = !readOnlyReason && capabilities?.workflow !== false;
  // A read-only viewer and the replay both take the closed-editing path.
  const editMode = viewMode === "edit" && !readOnly;
  const [saveConflict, setSaveConflict] = React.useState(false);
  // The host's reason wins; without one, name the scopes the credential is
  // missing. The editor never asks the server — the host already passed the
  // bits, so this sentence is built from data already in the props.
  const readOnlyBannerReason = readOnlyReason || (
    capabilities?.workflow === false
      ? `缺少 ${missingCapabilityScopes(capabilities).join("、")} 权限，编辑器为只读。`
      : undefined
  );
  const editLockedTitle = runsMode
    ? "运行记录模式为只读，请切换到编辑模式。"
    : readOnlyBannerReason ?? "当前为只读模式。";
  // 节点 and 变量 are the two left-column sections in every mode. Preview mode
  // has no node library, so its 节点 section is the outline alone (spec §6.0.1);
  // 变量 stays reachable from the rail.
  const leftSection = desktopRailSection;
  const leftDrawerSection = leftDrawerTab;
  const hostNotices = [
    !readOnly && !onSave ? hostCapabilityCopy.save : undefined,
    !readOnly && !onRun ? hostCapabilityCopy.run : undefined,
    !readOnly && !onPublish ? hostCapabilityCopy.publish : undefined
  ].filter((notice): notice is NonNullable<typeof notice> => Boolean(notice));

  React.useEffect(() => {
    if (serializeJson(latestDraftRef.current) === serializeJson(value)) {
      // Equal content is either the host echoing the draft back through onChange
      // (same object, so the draft stays dirty) or the host swapping in the
      // definition it just persisted (a new object, so this is the new baseline;
      // save-then-run reaches here without going through onSave).
      if (value !== latestDraftRef.current) setBaselineWorkflow(value);
      latestDraftRef.current = value;
      return;
    }
    draftRevisionRef.current += 1;
    latestDraftRef.current = value;
    setDraftWorkflow(value);
    historyRef.current = { undo: [], redo: [] };
    setHistory(historyRef.current);
    // Drafts and server findings belong to the replaced definition.
    clearDraftTimer();
    replaceParameterDrafts({});
    replaceWorkflowJsonDrafts({});
    setParamIssues(undefined);
    setBaselineWorkflow(value);
    setOperationError(undefined);
    // A replaced definition is the latest the host has: the stale-version warning is over.
    valueEpochRef.current += 1;
    setSaveConflict(false);
    setOperationStatus(value.id ? "已保存" : "未保存");
  }, [value]);

  React.useEffect(() => {
    setLocalRuntime(runtime);
  }, [runtime]);

  const commitWorkflow = React.useCallback(
    (nextWorkflow: WorkflowDef, keepRedo = false) => {
      const previousWorkflow = latestDraftRef.current;
      if (serializeJson(previousWorkflow) === serializeJson(nextWorkflow)) return;
      const nextHistory: WorkflowHistory = {
        undo: [...historyRef.current.undo, previousWorkflow].slice(-historyLimit),
        redo: keepRedo ? historyRef.current.redo : []
      };
      historyRef.current = nextHistory;
      setHistory(nextHistory);
      draftRevisionRef.current += 1;
      latestDraftRef.current = nextWorkflow;
      setDraftWorkflow(nextWorkflow);
      setOperationStatus("未保存");
      setOperationError(undefined);
      onChange?.(nextWorkflow);
    },
    [onChange]
  );

  // Every Inspector writer goes through this: the updater runs against the
  // latest committed draft, so writes in the same tick compose.
  const commitWorkflowWith = React.useCallback(
    (update: WorkflowUpdater, keepRedo = false) => {
      commitWorkflow(update(latestDraftRef.current), keepRedo);
    },
    [commitWorkflow]
  );

  // Parameters-JSON drafts. The ref is the source of truth (a blur or a save
  // in the same tick must see the keystroke before React re-renders); the
  // state mirrors it for rendering.
  const [parameterDrafts, setParameterDraftsState] = React.useState<Record<string, ParameterDraft>>({});
  const parameterDraftsRef = React.useRef(parameterDrafts);
  const replaceParameterDrafts = React.useCallback((next: Record<string, ParameterDraft>) => {
    if (next === parameterDraftsRef.current) return;
    parameterDraftsRef.current = next;
    setParameterDraftsState(next);
  }, []);
  const draftTimerRef = React.useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const clearDraftTimer = React.useCallback(() => {
    if (draftTimerRef.current !== undefined) clearTimeout(draftTimerRef.current);
    draftTimerRef.current = undefined;
  }, []);
  React.useEffect(() => clearDraftTimer, [clearDraftTimer]);
  const nodeTypesRef = React.useRef(nodeTypes);
  nodeTypesRef.current = nodeTypes;

  /**
   * D-4: nodes added during this session whose fields the user has not touched.
   * Their missing required parameters are not errors yet: nothing is marked red,
   * the card says 待填 N 项, and the counts leave them out. Editing any field of
   * the node, or asking to validate / save / publish / run, settles it. This is
   * session state only and never reaches the workflow definition.
   */
  const [pristineNodes, setPristineNodes] = React.useState<ReadonlySet<string>>(NO_PRISTINE_NODES);
  const pristineNodesRef = React.useRef(pristineNodes);
  pristineNodesRef.current = pristineNodes;
  const settleNodePristine = React.useCallback((key: string) => {
    setPristineNodes((current) => {
      if (!current.has(key)) return current;
      const next = new Set(current);
      next.delete(key);
      return next;
    });
  }, []);
  const settleAllPristine = React.useCallback(() => setPristineNodes(NO_PRISTINE_NODES), []);

  /** Commits one node's parseable draft now (blur, tab switch, debounce, save). */
  const commitParameterDraft = React.useCallback((key: string, keepRedo = false) => {
    settleNodePristine(key);
    const draft = parameterDraftsRef.current[key];
    if (!draft || draft.error) return;
    const parsed = parseParametersText(draft.text);
    const { [key]: _committed, ...rest } = parameterDraftsRef.current;
    replaceParameterDrafts(rest);
    if (!parsed.value) return;
    const parameters = parsed.value;
    commitWorkflowWith((latest) => updateNodeByKey(latest, key, (node) =>
      serializeJson(node.parameters ?? {}) === serializeJson(parameters) ? node : { ...node, parameters }
    ), keepRedo);
  }, [commitWorkflowWith, replaceParameterDrafts, settleNodePristine]);
  const flushParameterDrafts = React.useCallback((keepRedo = false) => {
    clearDraftTimer();
    for (const [key, draft] of Object.entries(parameterDraftsRef.current)) {
      if (!draft.error) commitParameterDraft(key, keepRedo);
    }
  }, [clearDraftTimer, commitParameterDraft]);
  /**
   * Every keystroke of the parameters JSON (Doc C §6.2): unparseable text
   * stays a blocking draft; parseable text is drafted and committed after
   * 300ms of quiet, or earlier on blur / tab switch / save / run.
   */
  const updateParameterText = React.useCallback((key: string, text: string) => {
    const parsed = parseParametersText(text);
    const current = parameterDraftsRef.current;
    const existing = current[key];
    if (!existing || existing.text !== text || existing.error !== parsed.error) {
      replaceParameterDrafts({ ...current, [key]: parsed.error ? { text, error: parsed.error } : { text } });
    }
    // One timer serves every node: re-arm it while ANY parseable draft is
    // pending, so an unparseable keystroke on one node never starves another
    // node's valid draft.
    clearDraftTimer();
    if (Object.values(parameterDraftsRef.current).some((draft) => !draft.error)) {
      draftTimerRef.current = setTimeout(() => flushParameterDrafts(), parameterDraftDebounceMs);
    }
  }, [clearDraftTimer, flushParameterDrafts, replaceParameterDrafts]);
  // Workflow-level JSON drafts: same ref-plus-state shape as the parameter
  // drafts, lifted here so an unparseable field blocks save/run and survives
  // the Inspector unmounting (compact drawer, collapsed panel).
  const [workflowJsonDrafts, setWorkflowJsonDraftsState] = React.useState<Partial<Record<WorkflowJsonField, WorkflowJsonDraft>>>({});
  const workflowJsonDraftsRef = React.useRef(workflowJsonDrafts);
  const replaceWorkflowJsonDrafts = React.useCallback((next: Partial<Record<WorkflowJsonField, WorkflowJsonDraft>>) => {
    if (next === workflowJsonDraftsRef.current) return;
    workflowJsonDraftsRef.current = next;
    setWorkflowJsonDraftsState(next);
  }, []);
  /** Every keystroke of a workflow-level JSON field: parseable text commits now, the rest stays a blocking draft. */
  const updateWorkflowJsonText = React.useCallback((field: WorkflowJsonField, text: string) => {
    let draft: WorkflowJsonDraft;
    try {
      const parsed = text.trim() ? (JSON.parse(text) as unknown) : {};
      draft = !parsed || typeof parsed !== "object" || Array.isArray(parsed)
        ? { text, error: "JSON 必须是对象" }
        : { text, value: parsed as Record<string, unknown> };
    } catch {
      draft = { text, error: "JSON 格式错误" };
    }
    replaceWorkflowJsonDrafts({ ...workflowJsonDraftsRef.current, [field]: draft });
    const value = draft.value;
    if (value) commitWorkflowWith((latest) => ({ ...latest, [field]: value }));
  }, [commitWorkflowWith, replaceWorkflowJsonDrafts]);
  const handleNodeRenamed = React.useCallback((previousKey: string, nextKey: string) => {
    setSelectedKey(nextKey);
    if (previousKey === nextKey) return;
    // A pristine node keeps its state across a rename: its key is its name.
    setPristineNodes((nodes) => {
      if (!nodes.has(previousKey)) return nodes;
      const next = new Set(nodes);
      next.delete(previousKey);
      next.add(nextKey);
      return next;
    });
    const current = parameterDraftsRef.current;
    if (!(previousKey in current)) return;
    const { [previousKey]: draft, ...rest } = current;
    replaceParameterDrafts({ ...rest, [nextKey]: draft });
  }, [replaceParameterDrafts]);
  // Drop drafts whose node no longer exists (deleted, or an undo/redo moved it
  // back to another key). Run as an effect, not inside commitWorkflow, so a
  // rename's commit and its draft rekey land in the same batch before pruning;
  // otherwise a later node reusing the key would inherit a stranger's draft.
  React.useEffect(() => {
    const liveKeys = new Set((draftWorkflow.nodes ?? []).map((node, index) => nodeKey(node, index)));
    const current = parameterDraftsRef.current;
    const orphaned = Object.keys(current).filter((key) => !liveKeys.has(key));
    if (orphaned.length === 0) return;
    const next = { ...current };
    for (const key of orphaned) delete next[key];
    replaceParameterDrafts(next);
  }, [draftWorkflow, replaceParameterDrafts]);

  /**
   * The C3 reducer (Doc C §6.1): one composer onChange batch for one node is
   * whitelisted, applied with core applyPatches (row identity kept), extended
   * with enum-invalidation unsets (§4.4) and committed in ONE synchronous
   * commitWorkflowWith call -- one undo entry. Dynamic ports (§4.3) are
   * derived from the committed value on the next render.
   */
  const applyNodePatches = React.useCallback((key: string, patches: Patch[]) => {
    // Any form write is the user touching this node; its missing required
    // fields become ordinary errors from here on.
    settleNodePristine(key);
    // A debounced JSON draft of this node must not land on top of the form edit.
    commitParameterDraft(key);
    if (parameterDraftsRef.current[key]?.error) return; // read-only while the JSON is broken
    commitWorkflowWith((latest) => {
      const nodesNow = latest.nodes ?? [];
      const index = nodesNow.findIndex((node, nodeIndex) => nodeKey(node, nodeIndex) === key);
      if (index < 0) return latest;
      const node = nodesNow[index];
      const { node: next, applied } = reduceNodePatches(node, patches, formSchemaForNode(nodeTypesRef.current, node));
      if (applied.length === 0 || next === node) return latest;
      return { ...latest, nodes: nodesNow.map((candidate, candidateIndex) => (candidateIndex === index ? next : candidate)) };
    });
  }, [commitParameterDraft, commitWorkflowWith, settleNodePristine]);

  const [paramIssues, setParamIssues] = React.useState<ParamIssue[]>();
  const externalIssuesMap = React.useMemo(() => externalIssuesByNode(paramIssues), [paramIssues]);
  const [parameterTab, setParameterTab] = React.useState<ParameterTab>("form");
  const [inspectorRevealNonce, setInspectorRevealNonce] = React.useState(0);
  /** Latest 定位字段 request for the Inspector's parameter form (P1-c S5). */
  const [inspectorFocusRequest, setInspectorFocusRequest] = React.useState<FocusRequest>();
  const renameRef = React.useRef<((requestedName: string) => void) | undefined>(undefined);
  const formHost = React.useMemo<NodeFormHost>(() => {
    const registry = createNodeFormRegistry({ onRename: (name) => renameRef.current?.(name) });
    return { registry, compiler: new NodeFormCompiler(registry), renameRef };
  }, []);
  const validationMode = nodeTypes?.param_validation_mode ?? "warn";
  // Frontend node-form errors over the whole workflow (Doc C §1 rule 3): shown
  // on the save button in every mode, blocking only in enforce mode. The same
  // single pass collects the diagnostics rows (WB-13): counts are incremented
  // while the rows are built, never by filtering a separately computed set.
  const formIssueSummary = React.useMemo<FormIssueSummary>(
    () => summarizeFormIssues(draftWorkflow, nodeTypes, formHost, pristineNodes),
    [draftWorkflow, formHost, nodeTypes, pristineNodes]
  );
  const formIssueSummaryRef = React.useRef(formIssueSummary);
  formIssueSummaryRef.current = formIssueSummary;
  /**
   * CP-01: the canvas badge reads the same local-form rows as the diagnostics
   * panel, so the card and the drawer cannot disagree. The first error (else
   * the first warning) is the badge's title; form messages carry a rule's
   * sentence, never a parameter value.
   */
  const nodeIssueBadges = React.useMemo(() => {
    const byNode = new Map<string, { errors: number; warnings: number; pending?: number; errorMessage?: string; warningMessage?: string }>();
    for (const row of formIssueSummary.diagnostics) {
      if (!row.nodeName) continue;
      const entry = byNode.get(row.nodeName) ?? { errors: 0, warnings: 0 };
      if (row.status === "error") {
        entry.errors += 1;
        entry.errorMessage ??= row.message;
      } else if (row.status === "warn") {
        entry.warnings += 1;
        entry.warningMessage ??= row.message;
      }
      byNode.set(row.nodeName, entry);
    }
    for (const entry of formIssueSummary.pending) {
      const node = byNode.get(entry.node) ?? { errors: 0, warnings: 0 };
      node.pending = (node.pending ?? 0) + entry.count;
      byNode.set(entry.node, node);
    }
    return new Map(
      [...byNode].map(([name, entry]) => [
        name,
        {
          errors: entry.errors,
          warnings: entry.warnings,
          pending: entry.pending ?? 0,
          message: entry.errorMessage ?? entry.warningMessage
        }
      ])
    );
  }, [formIssueSummary]);
  // Stable between draft edits so the preview keeps its cards' memo identity;
  // a new identity here is the same signal as any other changed node data.
  const previewNodeIssues = React.useCallback(
    (node: GraphNode) => nodeIssueBadges.get(node.name),
    [nodeIssueBadges]
  );
  const [blockedDraftNodes, setBlockedDraftNodes] = React.useState<string[]>([]);
  const invalidDraftCount = Object.values(parameterDrafts).filter((draft) => draft.error).length;
  const invalidWorkflowJsonFields = (Object.keys(workflowJsonLabels) as WorkflowJsonField[])
    .filter((field) => workflowJsonDrafts[field]?.error);

  /**
   * Save/run gate. Flushes parseable JSON drafts first, then blocks while any
   * live node holds an unparseable one (every mode: a local parse failure,
   * Doc C §6.2) or, in enforce mode, while node forms report errors (§1 rule 3).
   */
  const blockedByParameterDraft = React.useCallback((action: "保存" | "运行" | "发布"): boolean => {
    flushParameterDrafts();
    const nodesNow = latestDraftRef.current.nodes ?? [];
    const blocked = nodesNow
      .map((node, index) => ({ key: nodeKey(node, index), name: nodeName(node, index) }))
      .filter(({ key }) => parameterDraftsRef.current[key]?.error)
      .map(({ name }) => name);
    if (blocked.length > 0) {
      setBlockedDraftNodes(blocked);
      setOperationError(`节点 ${blocked.join("、")} 的参数 JSON 未通过解析，请修正后再${action}`);
      setOperationStatus(`${action}已阻止`);
      revealDock();
      return true;
    }
    setBlockedDraftNodes([]);
    // An unparseable workflow-level field was never committed: saving now
    // would silently persist its previous value.
    const blockedFields = (Object.keys(workflowJsonLabels) as WorkflowJsonField[])
      .filter((field) => workflowJsonDraftsRef.current[field]?.error)
      .map((field) => workflowJsonLabels[field]);
    if (blockedFields.length > 0) {
      setOperationError(`工作流 ${blockedFields.join("、")} JSON 未通过解析，请修正后再${action}`);
      setOperationStatus(`${action}已阻止`);
      revealDock();
      return true;
    }
    if (pristineNodesRef.current.size > 0) {
      // D-4: asking to save / run / publish settles every pristine node. Under
      // enforce the settled errors block the action, exactly like validation.
      settleAllPristine();
      if (nodeTypesRef.current?.param_validation_mode === "enforce") {
        const settled = summarizeFormIssues(latestDraftRef.current, nodeTypesRef.current, formHost, NO_PRISTINE_NODES);
        if (settled.errors > 0) {
          setOperationError(`节点 ${settled.nodes.join("、")} 的参数未通过校验（${settled.errors} 个错误），请修正后再${action}`);
          setOperationStatus(`${action}已阻止`);
          revealDock();
          return true;
        }
      }
    }
    const summary = formIssueSummaryRef.current;
    if (nodeTypesRef.current?.param_validation_mode === "enforce" && summary.errors > 0) {
      setOperationError(`节点 ${summary.nodes.join("、")} 的参数未通过校验（${summary.errors} 个错误），请修正后再${action}`);
      setOperationStatus(`${action}已阻止`);
      revealDock();
      return true;
    }
    return false;
  }, [flushParameterDrafts, formHost, settleAllPristine]);
  const [running, setRunning] = React.useState(false);
  // Set synchronously: `running` lags a render, and a whole-workflow run and a
  // node run share it, so the ref is what keeps a second run out.
  const runningRef = React.useRef(false);

  /**
   * Starts a run of the current draft and reports whether `onRun` resolved with
   * a snapshot. A failure always lands in the dock; a dialog-initiated run also
   * gets the message back through `reportError`. A call made while another run
   * is in flight is a no-op that returns false without reporting an error: it
   * started nothing, and the run already in flight owns the status.
   */
  const startRun = React.useCallback(async (
    options: XFlowRunOptions | undefined,
    reportError?: (message: string) => void
  ): Promise<boolean> => {
    if (!onRun || runningRef.current) return false;
    const valueEpochAtRun = valueEpochRef.current;
    runningRef.current = true;
    setRunning(true);
    setOperationError(undefined);
    try {
      // A one-click run keeps the original single-argument call, so a host
      // written before run parameters existed sees nothing new.
      const nextRuntime = options
        ? await onRun(latestDraftRef.current, options)
        : await onRun(latestDraftRef.current);
      if (!nextRuntime) throw new Error("运行处理器未返回运行状态快照");
      // A result for a definition the host has since replaced says nothing
      // about the workflow now on screen.
      if (valueEpochRef.current !== valueEpochAtRun) return false;
      setLocalRuntime(nextRuntime);
      setOperationStatus(operationStatusFromRuntime(nextRuntime));
      revealDock();
      return true;
    } catch (error) {
      if (valueEpochRef.current !== valueEpochAtRun) return false;
      const message = errorMessage(error, "运行失败");
      setOperationError(message);
      setOperationStatus("运行失败");
      revealDock();
      reportError?.(message);
      // The host application owns error presentation.
      return false;
    } finally {
      runningRef.current = false;
      setRunning(false);
    }
  }, [onRun]);

  /** The partial-run items share runWorkflow's gate; without a host handler they are disabled. */
  const runNode = React.useCallback(async (key: string, mode: "from" | "to") => {
    if (!onRunNode) return;
    const nodesNow = latestDraftRef.current.nodes ?? [];
    const index = nodesNow.findIndex((node, nodeIndex) => nodeKey(node, nodeIndex) === key);
    const name = index >= 0 ? nodeName(nodesNow[index], index) : undefined;
    if (!name) return;
    if (runningRef.current) return;
    if (blockedByParameterDraft("运行")) return;
    const valueEpochAtRun = valueEpochRef.current;
    runningRef.current = true;
    setRunning(true);
    setOperationError(undefined);
    try {
      const nextRuntime = await onRunNode(latestDraftRef.current, { node: name, mode });
      if (!nextRuntime) throw new Error("运行处理器未返回运行状态快照");
      if (valueEpochRef.current !== valueEpochAtRun) return;
      setLocalRuntime(nextRuntime);
      setOperationStatus(operationStatusFromRuntime(nextRuntime));
      revealDock();
    } catch (error) {
      if (valueEpochRef.current !== valueEpochAtRun) return;
      setOperationError(errorMessage(error, "运行失败"));
      setOperationStatus("运行失败");
      revealDock();
      // The host application owns error presentation.
    } finally {
      runningRef.current = false;
      setRunning(false);
    }
  }, [blockedByParameterDraft, onRunNode]);
  const restoreHistory = React.useCallback((nextWorkflow: WorkflowDef, nextHistory: WorkflowHistory) => {
    historyRef.current = nextHistory;
    setHistory(nextHistory);
    draftRevisionRef.current += 1;
    latestDraftRef.current = nextWorkflow;
    setDraftWorkflow(nextWorkflow);
    setOperationStatus("未保存");
    setOperationError(undefined);
    onChange?.(nextWorkflow);
  }, [onChange]);

  // Undo/redo first land a pending parseable draft as its own undo entry, but
  // without clearing redo: the flush only records text the user already typed,
  // it is not a new branch point. Redo then still applies, and one undo after
  // it gets the drafted text back.
  const undoWorkflow = React.useCallback(() => {
    // Read-only (a missing workflow capability, or the preview view) must not
    // reach onChange through history: the controls are hidden, but a shortcut
    // or a stale toolbar click would still rewrite the definition.
    if (!editMode) return;
    flushParameterDrafts(true);
    const previousWorkflow = historyRef.current.undo.at(-1);
    if (!previousWorkflow) return;
    restoreHistory(previousWorkflow, {
      undo: historyRef.current.undo.slice(0, -1),
      redo: [...historyRef.current.redo, latestDraftRef.current].slice(-historyLimit)
    });
  }, [editMode, flushParameterDrafts, restoreHistory]);

  const redoWorkflow = React.useCallback(() => {
    if (!editMode) return;
    flushParameterDrafts(true);
    const nextWorkflow = historyRef.current.redo.at(-1);
    if (!nextWorkflow) return;
    restoreHistory(nextWorkflow, {
      undo: [...historyRef.current.undo, latestDraftRef.current].slice(-historyLimit),
      redo: historyRef.current.redo.slice(0, -1)
    });
  }, [editMode, flushParameterDrafts, restoreHistory]);

  const createWorkflow = React.useCallback(() => {
    const nextWorkflow = createDraftWorkflow();
    commitWorkflow(nextWorkflow);
    // A new draft is a new unsaved document (§6.3): its own definition is the
    // baseline, so the chip reads 未保存 (N=0) instead of counting the replaced
    // workflow's nodes as deletions.
    setBaselineWorkflow(nextWorkflow);
    setSelectedKey(undefined);
  }, [commitWorkflow]);

  // Computed once and shared by the Diagnostics panel and the validate button,
  // so the button's verdict always matches the panel's findings. The node
  // forms' own rows join through the same 参数 area (WB-13), with param_issues
  // deduplicated against them on node + pointer + severity.
  const diagnostics = React.useMemo(
    () => [
      ...validateWorkflow(draftWorkflow, operationError, nodeTypes),
      ...validateTemplateReferences(draftWorkflow),
      ...validateVariableReferences(draftWorkflow),
      ...mergeParameterDiagnostics(formIssueSummary.diagnostics, paramIssues, draftWorkflow)
    ],
    [draftWorkflow, nodeTypes, operationError, paramIssues, formIssueSummary]
  );
  // §9 accept-rd (2026-11-07): the save button's badge and the status bar print
  // one number taken from one set of rows. `area: "operation"` rows repeat the
  // last refused save / run; they are the reason shown in the drawer, not a
  // finding about the definition (the publish counts already skip them), and
  // counting them here made the strip read one higher than the badge.
  const definitionErrorCount = React.useMemo(
    () => diagnostics.filter((entry) => entry.status === "error" && entry.area !== "operation").length,
    [diagnostics]
  );
  // 没有未保存修改时保存不可用 (baseline: `publish.tsx` clean state). A definition
  // that was never persisted reads 未保存 even at zero changes, and a pending
  // parameters draft (debounced, or unparseable) is an edit the count has not
  // seen yet, so neither counts as clean.
  const saveClean = versionChip.tone === "success"
    && Object.keys(parameterDrafts).length === 0
    && invalidWorkflowJsonFields.length === 0;
  const saveBlocked = invalidDraftCount > 0 || invalidWorkflowJsonFields.length > 0
    || (validationMode === "enforce" && formIssueSummary.errors > 0);
  const saveTooltip = saveClean
    ? "没有未保存的修改"
    : invalidDraftCount > 0
      ? `${invalidDraftCount} 个节点的参数 JSON 未通过解析，修正后才能保存`
      : invalidWorkflowJsonFields.length > 0
        ? `工作流 ${invalidWorkflowJsonFields.map((field) => workflowJsonLabels[field]).join("、")} JSON 未通过解析，修正后才能保存`
        : definitionErrorCount > 0
          ? saveBlocked
            ? `${definitionErrorCount} 个错误（server 为 enforce 模式），修正后才能保存`
            : `${definitionErrorCount} 个错误（server 为 ${validationMode} 模式，不阻止保存）`
          : DEFAULT_SAVE_TOOLTIP;
  // §6.10 publish gate: unparseable drafts and diagnostics errors block; node
  // form findings are errors only where the server enforces them (everywhere
  // else they are the warnings the dialog says may be published). Local form
  // rows are already part of `diagnostics`, so the non-enforce count must
  // exclude them there and add them as warnings instead of counting twice.
  const publishDiagnostics = React.useMemo(() => {
    const enforce = validationMode === "enforce";
    // `area: "operation"` rows are the last failed save / run / rollback, not
    // findings about this definition (validateWorkflow appends them). Counting
    // them here would disable publish after an unrelated operation failed and
    // only an edit that clears `operationError` would re-enable it.
    const definitionErrors = diagnostics.filter(
      (entry) => entry.status === "error" && entry.area !== "operation" && (enforce || entry.source !== "local")
    ).length;
    return {
      errors: invalidDraftCount + invalidWorkflowJsonFields.length + definitionErrors,
      warnings: diagnostics.filter((entry) => entry.status === "warn").length
        + (enforce ? 0 : formIssueSummary.errors)
    };
  }, [diagnostics, formIssueSummary, invalidDraftCount, invalidWorkflowJsonFields.length, validationMode]);
  const validateCurrentWorkflow = React.useCallback(() => {
    // D-4: asking to validate settles every pristine node first, so the result
    // describes the definition as it would be judged on save.
    settleAllPristine();
    const settled = summarizeFormIssues(latestDraftRef.current, nodeTypesRef.current, formHost, NO_PRISTINE_NODES);
    const hasErrors = settled.errors > 0 || diagnostics.some((item) => item.status === "error");
    setOperationStatus(hasErrors ? "校验失败" : "校验通过");
    revealDock();
  }, [diagnostics, formHost, settleAllPristine]);

  // §6.3 compact top bar (layout b/c): 撤销 / 重做 / 校验 / 主题 join the ⋯ menu
  // in that order, keeping each button's disabled state and shortcut hint. The
  // menu renders only in the compact layout (user ruling 2026-10-21): the wide
  // toolbar keeps the baseline's individual buttons and has no ⋯ of its own.
  // rc-menu owns the item role and exposes no aria-checked, so the active row
  // states the selection in its accessible name. Every row keeps an icon slot
  // (hidden when inactive) so the three labels share one text column.
  const themeMenuItem = (key: string, label: string, value: XFlowEditorAppearance) => {
    const active = activeAppearance === value;
    return {
      key,
      label: (
        <>
          {label}
          {active ? <span className="xflow-editor-sr-only">（当前）</span> : null}
        </>
      ),
      icon: (
        <CheckIcon
          aria-hidden="true"
          className={active ? undefined : "xflow-editor-menu-check-inactive"}
        />
      )
    };
  };
  const banners = editorBanners({
    nodeTypesError,
    onRetryNodeTypes,
    saveConflict,
    onReloadLatest,
    onSaveAsCopy: onSaveAsCopy ? () => onSaveAsCopy(latestDraftRef.current) : undefined,
    readOnlyReason: readOnlyBannerReason,
    historicalVersion,
    onExitHistory
  });
  // §6.3 fold tiers (2026-11-04): ⋯ always holds the view-level entries and
  // gains the folded top-bar actions. 撤销 / 重做 never move here: the middle
  // group always keeps them.
  const foldedCanvasItems: MenuProps["items"] = toolbarFold >= 3
    ? [
        { key: "tool-select", label: "选择", title: "选择工具（V）" },
        { key: "tool-connect", label: "连线", title: "连线工具（L）" },
        { key: "tool-add-node", label: "添加节点", title: "添加节点（A）" },
        { key: "tool-fit-view", label: "适应视图" },
        ...(onRunNode
          ? [{
              key: "tool-run-node",
              label: "测试此节点",
              title: selectedKey ? "运行到选中节点" : "先选中一个节点",
              disabled: !selectedKey || running
            }]
          : [])
      ]
    : [];
  // Fold tier 1 moves 校验 and 主题 off the bar. The theme rows are a radio
  // group whose current value names itself in the accessible name. A replay
  // never draws them on the bar at all, so its ⋯ keeps them at every width.
  const foldedBarItems: MenuProps["items"] = toolbarFold >= 1 || runsMode
    ? [
        {
          key: "validate",
          label: "校验",
          title: runsMode ? "运行记录模式不提供诊断台" : "校验当前工作流",
          // A replay has no draft and no diagnostics dock: the action would
          // change hidden state with no visible result.
          disabled: runsMode
        },
        {
          type: "group",
          label: "主题",
          children: [
            themeMenuItem("theme-light", "浅色", "light"),
            themeMenuItem("theme-dark", "深色", "dark"),
            themeMenuItem("theme-system", "跟随系统", "system")
          ]
        }
      ]
    : [];
  const moreMenuItems: MenuProps["items"] = [
    ...foldedCanvasItems,
    ...foldedBarItems,
    ...(foldedCanvasItems.length > 0 || foldedBarItems.length > 0 ? [{ type: "divider" as const }] : []),
    { key: "layout", label: layoutPolicy === "auto" ? "进入沉浸布局" : "恢复自动布局" },
    {
      key: "new",
      label: "新建工作流",
      disabled: !editMode,
      title: editMode ? undefined : editLockedTitle
    }
  ];
  const handleMoreMenuClick: MenuProps["onClick"] = ({ key }) => {
    if (key === "validate") validateCurrentWorkflow();
    else if (key === "theme-light") changeAppearance("light");
    else if (key === "theme-dark") changeAppearance("dark");
    else if (key === "theme-system") changeAppearance("system");
    else if (key === "tool-select") setCanvasTool("select");
    else if (key === "tool-connect") setCanvasTool("connect");
    else if (key === "tool-add-node") openNodeLibrary();
    else if (key === "tool-fit-view") fitCanvasView();
    else if (key === "tool-run-node" && selectedKey) void runNode(selectedKey, "to");
    else if (key === "layout") {
      setLayoutPolicy((policy) => (policy === "auto" ? "compact" : "auto"));
    } else if (key === "new" && editMode) {
      createWorkflow();
    }
  };

  const libraryDescriptors = React.useMemo(() => nodeLibraryDescriptors(nodeTypes), [nodeTypes]);
  // Doc C §4.3: the canvas marks edges of removed dynamic ports; they are never deleted.
  const canvasDanglingPorts = React.useMemo(
    () => danglingPorts(draftWorkflow, nodeTypes, canvasOutputPorts).map((edge) => ({ source: edge.source, sourcePort: edge.port })),
    [draftWorkflow, nodeTypes]
  );

  const addNode = React.useCallback(
    (descriptor: NodeDescriptor, position?: { x: number; y: number }) => {
      const nodes = draftWorkflow.nodes ?? [];
      // A new card is sized from an already rendered card of the same type: the
      // form decides the height (an http card is 125px, not the 64px default),
      // and reserving the default would let the new card overlap a neighbour
      // that the clear-space search thought it had passed. One extra pixel
      // covers the pending chip the fresh node shows: its 16px line grows the
      // badge strip by a pixel, so a twin measured without a chip is a pixel
      // shorter than the card about to be added.
      const size = (() => {
        const twin = nodes
          .map((node, index) => (node.type === descriptor.type ? measuredNodeSize(node, index) : undefined))
          .find((measured) => measured !== undefined);
        return twin ? { width: twin.width, height: twin.height + 1 } : defaultNodeBox;
      })();
      // A library click has no pointer position: it goes downstream of the
      // selection, or near the centre of what the user currently sees. A drop
      // keeps the pointer's position.
      const placed = position ?? placeNewNode({
        boxes: nodes.map(measuredNodeBox),
        selected: selectedNode ? measuredNodeBox(selectedNode, selectedIndex) : undefined,
        viewportCenter: previewHandleRef.current?.viewportCenter(),
        size
      });
      const nextNode = createNodeFromDescriptor(draftWorkflow, descriptor, placed);
      const withNode: WorkflowDef = {
        ...draftWorkflow,
        nodes: [...nodes, nextNode]
      };
      const connectedWorkflow = connectSelectedNode(withNode, selectedNode, nextNode);
      commitWorkflow(connectedWorkflow);
      const nextKey = nodeKey(nextNode, (connectedWorkflow.nodes ?? []).length - 1);
      // D-4: a fresh node starts pristine; its required fields are 待填, not errors.
      setPristineNodes((current) => (current.has(nextKey) ? current : new Set(current).add(nextKey)));
      setSelectedKey(nextKey);
      // 常用 (§6.0.1): every add path — click, drop, context menu — records the
      // type, so the group's order follows what the user actually reached for.
      setRecentNodeTypes(rememberRecentNodeType(descriptor.type));
      // A card added outside the visible pane is panned into view; a dropped
      // card is where the pointer put it and never moves.
      if (!position) {
        previewHandleRef.current?.revealBounds({ ...placed, ...size });
      }
    },
    [commitWorkflow, draftWorkflow, selectedIndex, selectedNode]
  );

  /** The library hands back a type id; the editor owns placement and history. */
  const addNodeByType = React.useCallback(
    (type: string) => {
      const descriptor = libraryDescriptors.find((candidate) => candidate.type === type);
      if (descriptor) addNode(descriptor);
    },
    [addNode, libraryDescriptors]
  );

  const dropNode = React.useCallback(
    (type: string, position: { x: number; y: number }) => {
      // The payload crosses a drag boundary, so an unknown type is a real input
      // case rather than a programming error.
      const descriptor = libraryDescriptors.find((candidate) => candidate.type === type);
      if (!descriptor) return;
      addNode(descriptor, position);
    },
    [addNode, libraryDescriptors]
  );

  /**
   * EL-14: a starter template lands as one ordinary draft commit, so it is one
   * undo entry and the host's onChange sees exactly the definition a manual
   * add would produce.
   */
  const pickStarterTemplate = React.useCallback((template: StarterTemplate) => {
    if (!editMode) return;
    commitWorkflowWith((latest) => applyStarterTemplate(latest, template));
    const first = template.nodes[0]?.name;
    if (first) setSelectedKey(first);
  }, [commitWorkflowWith, editMode]);

  /**
   * Writes every node a finished drag moved in ONE commit. During the gesture
   * React Flow owns the visual movement; only the final positions reach the
   * definition, so a multi-node drag lands as a single undo snapshot instead of
   * one per mouse move or one per node.
   */
  const updateNodePositions = React.useCallback(
    (moved: readonly PreviewNodePosition[]) => {
      if (!editMode || moved.length === 0) return;
      const byKey = new Map(moved.map((entry) => [entry.id, entry.position]));
      commitWorkflowWith((latest) => ({
        ...latest,
        nodes: (latest.nodes ?? []).map((node, index) => {
          const position = byKey.get(nodeKey(node, index));
          if (!position) return node;
          if (node.position?.x === position.x && node.position?.y === position.y) return node;
          return { ...node, position: { x: position.x, y: position.y } };
        })
      }));
    },
    [commitWorkflowWith, editMode]
  );

  /**
   * Removes every named node in one commit, so a batch delete produces exactly
   * one undo snapshot. Its edges go through the same per-node rule the single
   * delete has always used (`removeNodeFromWorkflow`), not a second edge rule.
   */
  const deleteNodesByKeys = React.useCallback((doomedKeys: readonly string[]) => {
    if (!editMode || doomedKeys.length === 0) return;
    const doomed = new Set(doomedKeys);
    let nextWorkflow = draftWorkflow;
    (draftWorkflow.nodes ?? []).forEach((node, index) => {
      if (doomed.has(nodeKey(node, index))) nextWorkflow = removeNodeFromWorkflow(nextWorkflow, node);
    });
    if (nextWorkflow === draftWorkflow) return;
    commitWorkflow(nextWorkflow);
    setSelectedKey(undefined);
  }, [commitWorkflow, draftWorkflow, editMode]);

  // The outline tree's Delete: the same subject the canvas key deletes (the whole
  // selection, else the primary node), as one undo step.
  const deleteSelection = React.useCallback(() => {
    deleteNodesByKeys(selectedKeys.length > 0 ? selectedKeys : selectedKey ? [selectedKey] : []);
  }, [deleteNodesByKeys, selectedKey, selectedKeys]);

  // The menu and Inspector verbs stay single-node: each names the node it acts
  // on. The Delete key and the marquee go through the batch callback instead.
  const deleteSelectedNode = React.useCallback(() => {
    if (!selectedNode) return;
    const nextWorkflow = removeNodeFromWorkflow(draftWorkflow, selectedNode);
    commitWorkflow(nextWorkflow);
    setSelectedKey(defaultSelectedKey(nextWorkflow.nodes ?? []));
  }, [commitWorkflow, draftWorkflow, selectedNode]);

  const duplicateSelectedNode = React.useCallback(() => {
    if (!editMode || !selectedNode) return;
    const { workflow: nextWorkflow, node } = duplicateNodeInWorkflow(draftWorkflow, selectedNode, selectedIndex);
    commitWorkflow(nextWorkflow);
    setSelectedKey(nodeKey(node, (nextWorkflow.nodes ?? []).length - 1));
  }, [commitWorkflow, draftWorkflow, editMode, selectedIndex, selectedNode]);

  /**
   * ⌘/Ctrl+D over the whole selection: every selected node is cloned with the
   * edges whose two ends are both selected, in one commit (one undo snapshot).
   * The selection moves to the clones, so pressing it again walks the copies
   * another offset away instead of stacking them on the same spot.
   */
  const duplicateSelectedNodes = React.useCallback(() => {
    if (!editMode || selectedKeys.length === 0) return;
    const { workflow: nextWorkflow, keys, cloneByKey } = duplicateNodesInWorkflow(draftWorkflow, selectedKeys);
    if (keys.length === 0) return;
    commitWorkflow(nextWorkflow);
    const primary = selection.primary !== undefined ? cloneByKey.get(selection.primary) : undefined;
    setSelection(primary === undefined ? { keys } : { keys, primary });
  }, [commitWorkflow, draftWorkflow, editMode, selectedKeys, selection.primary]);

  // §6.0 focus (2026-11-06): a collapse hands focus to the recovery entry only
  // when focus was inside the panel being closed. Read `document.activeElement`
  // before the state change, because the panel (and whatever held focus) is
  // unmounted by the commit.
  const leftPanelContentRef = React.useRef<HTMLDivElement | null>(null);
  const rightPanelRef = React.useRef<HTMLElement | null>(null);
  const leftCollapseFocusRef = React.useRef(false);
  const rightCollapseFocusRef = React.useRef(false);
  const collapseLeftPanel = React.useCallback(() => {
    const active = document.activeElement;
    leftCollapseFocusRef.current =
      active instanceof HTMLElement && leftPanelContentRef.current?.contains(active) === true;
    setLeftCollapsed(true);
  }, []);
  const collapseRightPanel = React.useCallback(() => {
    const active = document.activeElement;
    rightCollapseFocusRef.current =
      active instanceof HTMLElement && rightPanelRef.current?.contains(active) === true;
    setRightCollapsed(true);
  }, []);

  // A compact left panel is a rail, not a collapsible column, so the same
  // intent opens or closes the drawer instead.
  const toggleLeftPanel = React.useCallback(() => {
    if (layout === "a") {
      if (leftCollapsed) setLeftCollapsed(false);
      else collapseLeftPanel();
      return;
    }
    setCompactDrawer((current) => (current === "left" ? undefined : "left"));
  }, [collapseLeftPanel, layout, leftCollapsed]);

  // The right panel collapses only on the desktop layout; below that it is a
  // docked column in "b" and a drawer in "c", so only "c" has a drawer to toggle.
  const toggleRightPanel = React.useCallback(() => {
    if (layout === "a") {
      if (rightCollapsed) setRightCollapsed(false);
      else collapseRightPanel();
      return;
    }
    if (layout === "c") {
      setCompactDrawer((current) => (current === "right" ? undefined : "right"));
    }
  }, [collapseRightPanel, layout, rightCollapsed]);

  /**
   * Desktop rail section keys (§6.0): selecting the section that is already on
   * screen collapses the column; any other key expands it and switches section.
   */
  const selectLeftSection = React.useCallback(
    (section: "library" | "variables") => {
      if (layout !== "a") {
        setLeftDrawerTab(section);
        setCompactDrawer("left");
        return;
      }
      if (leftCollapsed) {
        setLeftCollapsed(false);
        setDesktopRailSection(section);
        return;
      }
      // Compare the section actually on screen.
      if (leftSection === section) {
        collapseLeftPanel();
        return;
      }
      setDesktopRailSection(section);
    },
    [collapseLeftPanel, layout, leftSection, leftCollapsed]
  );

  // Escape leaves a transient mode first (dialog, drawer, connect tool); with
  // none open it deselects, like a click on the empty canvas, which brings the
  // workflow settings back. Text entry never gets here (the shortcut is canvas-scoped).
  const leaveTransientMode = React.useCallback(() => {
    if (shortcutsOpen) {
      setShortcutsOpen(false);
      return;
    }
    // "/" opened the library search; Esc closes it from anywhere, not only from
    // the input, and hands focus back to the key that owns it.
    if (nodeLibrarySearchOpen) {
      setNodeLibrarySearchOpen(false);
      nodeLibrarySearchButtonRef.current?.focus({ preventScroll: true });
      return;
    }
    if (compactDrawer) {
      setCompactDrawer(undefined);
      return;
    }
    if (canvasTool === "connect") {
      setCanvasTool("select");
      return;
    }
    if (nodeSearchOpen) return;
    setSelectedKey(undefined);
  }, [canvasTool, compactDrawer, nodeLibrarySearchOpen, nodeSearchOpen, shortcutsOpen]);

  const addCanvasConnection = React.useCallback(
    (connection: PreviewConnection) => {
      if (!editMode) return;
      const sourceNode = workflowNodeByName(draftWorkflow, connection.source);
      if (!sourceNode) return;
      const nextWorkflow = addConnection(
        draftWorkflow,
        sourceNode,
        connection.target,
        connection.sourcePort || "main",
        connection.targetPort || "main"
      );
      if (nextWorkflow !== draftWorkflow) {
        commitWorkflow(nextWorkflow);
      }
    },
    [commitWorkflow, draftWorkflow, editMode]
  );

  const removeCanvasConnection = React.useCallback(
    (connection: PreviewConnection) => {
      if (!editMode) return;
      const nextWorkflow = removeConnectionFromWorkflow(draftWorkflow, {
        sourceName: connection.source,
        sourcePort: connection.sourcePort || "main",
        targetName: connection.target,
        targetPort: connection.targetPort || "main"
      });
      if (nextWorkflow !== draftWorkflow) {
        commitWorkflow(nextWorkflow);
      }
    },
    [commitWorkflow, draftWorkflow, editMode]
  );

  const saveWorkflow = React.useCallback(async () => {
    if (readOnly) return;
    if (!onSave) {
      setOperationError(hostCapabilityCopy.save);
      setOperationStatus("保存不可用");
      revealDock();
      return;
    }
    if (savingRef.current) return;
    if (blockedByParameterDraft("保存")) return;
    // The ref, not render state: it already includes writes committed earlier
    // in this tick (the shortcut can fire from inside a text field).
    const workflowToSave = latestDraftRef.current;
    const revisionAtSave = draftRevisionRef.current;
    const valueEpochAtSave = valueEpochRef.current;
    savingRef.current = true;
    setSaving(true);
    setOperationError(undefined);
    try {
      // The sections travel with the save so rebuilding editor_metadata on the
      // host cannot drop them. The two-argument form is used when sections are
      // in force, and also when an edit emptied the list: a deletion must reach
      // the host as `sections: []` rather than as silence that leaves the old
      // metadata in place. Untouched sectionless flows keep the old call shape.
      const saved = editorSections.length > 0 || sectionsDirtyRef.current
        ? await onSave(workflowToSave, { sections: cloneSections(editorSections) })
        : await onSave(workflowToSave);
      const savedWorkflow = isSaveResult(saved) ? saved.workflow : saved;
      if (!savedWorkflow) throw new Error("保存处理器未返回工作流定义");
      // Server findings describe the snapshot just saved; show them even if
      // the user kept editing meanwhile (they are replaced on the next save).
      setParamIssues(isSaveResult(saved) && saved.paramIssues?.length ? saved.paramIssues : undefined);
      // A response for an older snapshot must never overwrite edits made while
      // the save was in flight, but the persisted definition is still the new
      // baseline those edits are measured against.
      setBaselineWorkflow(savedWorkflow);
      // The save went through, so the version race is over even when edits made
      // meanwhile keep the snapshot below from replacing the draft.
      setSaveConflict(false);
      if (draftRevisionRef.current !== revisionAtSave) return;
      latestDraftRef.current = savedWorkflow;
      setDraftWorkflow(savedWorkflow);
      setOperationStatus("已保存");
    } catch (error) {
      // Raised by a conflict and kept until a save succeeds or the host replaces
      // `value`: another kind of failure says nothing about the stale version.
      // A conflict answering a save the host has since replaced `value` under is
      // about a definition that is gone, so it raises nothing.
      if (isWorkflowConflictError(error) && valueEpochRef.current === valueEpochAtSave) {
        setSaveConflict(true);
        // The banner is the way out; an expanded drawer would cover and inert it.
        setDock((current) => (current === "expanded" ? "docked" : current));
      }
      const rejectedIssues = paramIssuesOf(error);
      if (rejectedIssues) setParamIssues(rejectedIssues.length > 0 ? rejectedIssues : undefined);
      if (draftRevisionRef.current === revisionAtSave) {
        // A conflict's server message is an internal string; the issue row
        // repeats the banner's wording instead.
        setOperationError(isWorkflowConflictError(error) ? "保存失败：工作流已被更新" : errorMessage(error, "保存失败"));
        setOperationStatus("保存失败");
        revealDock();
      }
      // The host application owns error presentation.
    } finally {
      savingRef.current = false;
      setSaving(false);
    }
  }, [blockedByParameterDraft, editorSections, onSave, readOnly]);

  // §6.10 versions. The current row is the online version; before the list
  // answers, the baseline definition's own label is the fallback (the hash is
  // only ever readable from the list, never from GET /workflows/{id}).
  const onlineVersionRow = versionsState.data?.list.find((row) => row.current);
  const onlineVersion = onlineVersionRow?.version ?? baselineWorkflow.version;
  const suggestedVersion = React.useMemo(() => suggestNextVersion(onlineVersion), [onlineVersion]);
  const usedVersions = React.useMemo(() => {
    const labels = new Set<string>();
    (versionsState.data?.list ?? []).forEach((row) => labels.add(bareVersion(row.version)));
    if (baselineWorkflow.version) labels.add(bareVersion(baselineWorkflow.version));
    return Array.from(labels);
  }, [baselineWorkflow.version, versionsState.data]);
  const versionsVisible = versionsOpen || publishOpen;
  // A refused rollback is a property of a version label under one workflow id;
  // the same label under the next workflow must start clean. Only an id swap
  // resets these — a same-id value replacement (save / rollback refresh) keeps
  // the list the panel just loaded.
  const versionScopeRef = React.useRef(value.id);
  React.useEffect(() => {
    if (versionScopeRef.current === value.id) return;
    versionScopeRef.current = value.id;
    setBlockedVersions({});
    setVersionsState({});
  }, [value.id]);
  const loadVersionsRef = React.useRef(onLoadVersions);
  loadVersionsRef.current = onLoadVersions;
  React.useEffect(() => {
    const load = loadVersionsRef.current;
    if (!load || !versionsVisible) return undefined;
    let cancelled = false;
    setVersionsState((current) => ({ ...current, error: undefined, loading: true }));
    Promise.resolve(load()).then(
      (data) => {
        if (!cancelled) setVersionsState({ data });
      },
      (error: unknown) => {
        if (!cancelled) setVersionsState({ error: errorMessage(error, "版本历史加载失败") });
      }
    );
    return () => {
      cancelled = true;
    };
    // `value.id` joins the key so an open panel reloads for the new workflow and
    // the cleanup discards a response that belongs to the previous one.
  }, [value.id, versionLoadNonce, versionsVisible]);
  // The field starts at the patch+1 suggestion and follows a later load only
  // while it still shows the previous suggestion — never a user-typed label.
  React.useEffect(() => {
    if (!publishOpen) return;
    const previous = publishSuggestedRef.current;
    publishSuggestedRef.current = suggestedVersion;
    setPublishVersion((current) => (current === "" || current === previous ? suggestedVersion : current));
  }, [publishOpen, suggestedVersion]);

  const openPublishDialog = React.useCallback(() => {
    // D-4: publishing settles every pristine node, so the dialog's counts are
    // the ones that will decide the publish.
    settleAllPristine();
    const initial = suggestNextVersion(onlineVersion);
    publishSuggestedRef.current = initial;
    setPublishVersion(initial);
    setPublishError(undefined);
    setPublishOpen(true);
  }, [onlineVersion, settleAllPristine]);

  const publishWorkflow = React.useCallback(async () => {
    if (readOnly || !onPublish || publishingRef.current) return;
    const version = publishVersion.trim();
    if (!version) {
      setPublishError("请填写新版本号。");
      return;
    }
    if (blockedByParameterDraft("发布")) {
      setPublishError("参数未通过校验，修正后再发布。");
      return;
    }
    const next = { ...latestDraftRef.current, version };
    const revisionAtPublish = draftRevisionRef.current;
    const valueEpochAtPublish = valueEpochRef.current;
    publishingRef.current = true;
    setPublishing(true);
    setPublishError(undefined);
    try {
      // Same section round-trip as onSave: publishing is a save with a version,
      // including the emptied-list case that has to clear persisted sections.
      const saved = editorSections.length > 0 || sectionsDirtyRef.current
        ? await onPublish(next, { sections: cloneSections(editorSections) })
        : await onPublish(next);
      const savedWorkflow = isSaveResult(saved) ? saved.workflow : saved;
      if (!savedWorkflow) throw new Error("发布处理器未返回工作流定义");
      setParamIssues(isSaveResult(saved) && saved.paramIssues?.length ? saved.paramIssues : undefined);
      setBaselineWorkflow(savedWorkflow);
      setSaveConflict(false);
      if (draftRevisionRef.current === revisionAtPublish) {
        latestDraftRef.current = savedWorkflow;
        setDraftWorkflow(savedWorkflow);
      }
      setOperationError(undefined);
      setOperationStatus(`已发布 ${versionLabel(version)}`);
      setPublishOpen(false);
      // The list this session loaded predates the new version.
      setVersionsState({});
    } catch (error) {
      // §6.10: a publish conflict is the save conflict (§6.5.1), so the banner
      // with 重新加载 / 另存为副本 comes up behind the dialog — unless the host
      // has replaced `value` since, in which case that definition is gone.
      if (isWorkflowConflictError(error) && valueEpochRef.current === valueEpochAtPublish) {
        setSaveConflict(true);
        setDock((current) => (current === "expanded" ? "docked" : current));
      }
      if (draftRevisionRef.current === revisionAtPublish) {
        setOperationStatus("发布失败");
        revealDock();
      }
      const rejectedIssues = paramIssuesOf(error);
      if (rejectedIssues) setParamIssues(rejectedIssues.length > 0 ? rejectedIssues : undefined);
      setPublishError(publishErrorText(error));
    } finally {
      publishingRef.current = false;
      setPublishing(false);
    }
  }, [blockedByParameterDraft, editorSections, onPublish, publishVersion, readOnly]);

  const rollbackToVersion = React.useCallback(async (version: string) => {
    if (!canWriteWorkflow || !onRollback || rollingBackRef.current) return;
    rollingBackRef.current = true;
    setRollingBackVersion(version);
    setOperationError(undefined);
    try {
      const result = await onRollback(version);
      const installed = result?.version ?? version;
      setOperationStatus(result?.unchanged ? `${versionLabel(installed)} 已是线上版本` : `已回滚到 ${versionLabel(installed)}`);
      setVersionsOpen(false);
      setVersionsState({});
      setVersionLoadNonce((nonce) => nonce + 1);
    } catch (error) {
      // A version the compiler cannot reproduce is a property of that row, so
      // the reason stays on it; every other failure is reported once.
      const reason = versionUnavailableReason(error);
      if (reason) {
        setBlockedVersions((current) => ({ ...current, [version]: reason }));
        setOperationError(reason);
      } else {
        setOperationError(rollbackErrorText(error));
      }
      setOperationStatus("回滚失败");
      revealDock();
    } finally {
      rollingBackRef.current = false;
      setRollingBackVersion(undefined);
    }
  }, [canWriteWorkflow, onRollback, revealDock]);

  const viewVersion = React.useCallback((version: string) => {
    setVersionsOpen(false);
    onViewVersion?.(version);
  }, [onViewVersion]);

  const runWorkflow = React.useCallback(async () => {
    if (readOnly) return;
    if (!onRun) {
      setOperationError(hostCapabilityCopy.run);
      setOperationStatus("运行不可用");
      revealDock();
      return;
    }
    // D-4: running settles every pristine node, like validate / save / publish.
    settleAllPristine();
    // The dialog owns Run while it is open (⌘Enter reaches here too).
    if (runParamsRequest) return;
    if (blockedByParameterDraft("运行")) return;
    // blockedByParameterDraft flushed the drafts, so this is the definition the
    // run will use; the params it declares decide whether the dialog opens.
    const declared = latestDraftRef.current.params;
    if (declared && declaredRunParams(declared).length > 0) {
      setOperationError(undefined);
      setRunParamsRequest({ params: declared });
      return;
    }
    await startRun(undefined);
  }, [blockedByParameterDraft, onRun, readOnly, runParamsRequest, settleAllPristine, startRun]);

  const submitRunParams = React.useCallback(async (options: XFlowRunOptions) => {
    setRunParamsRequest((current) => (current ? { ...current, error: undefined } : current));
    const started = await startRun(options, (message) =>
      setRunParamsRequest((current) => (current ? { ...current, error: message } : current))
    );
    if (started) setRunParamsRequest(undefined);
  }, [startRun]);

  /**
   * §6.3 run-bar actions. The host owns the request; the editor only reports a
   * rejection in its dock (a host 403 toast and capability refresh happen on
   * the host side before this promise settles). The refreshed execution comes
   * back through the `execution` prop, never through a local guess.
   */
  const runExecutionAction = React.useCallback(
    async (executionId: string, action: ExecutionControlAction) => {
      if (!onExecutionAction) return;
      // Clear the previous attempt first: a rejected pause must not keep the
      // dock and status bar red after the next resume succeeds. The host owns
      // the refreshed detail, so the top bar reports the submission only.
      setOperationError(undefined);
      try {
        await onExecutionAction(executionId, action);
        setOperationStatus("操作已提交");
      } catch (error) {
        setOperationError(errorMessage(error, "执行操作失败"));
        setOperationStatus("操作失败");
        revealDock();
      }
    },
    [onExecutionAction, revealDock]
  );

  /**
   * The run bar's 等待审批 count opens the dialog (§6.12). The count names the
   * first suspended node, which need not be the approval: when it is not, the
   * first suspended approval of the same execution is the one to handle.
   */
  const handleRunBarApproval = React.useCallback((suspendedName: string) => {
    if (!firstApprovalNode) return;
    const def = workflowNodeByName(latestDraftRef.current, suspendedName);
    openApprovalFor(def?.type === APPROVAL_NODE_TYPE ? suspendedName : firstApprovalNode);
  }, [firstApprovalNode, openApprovalFor]);

  /** The canvas note's 处理 action; notes exist only for approval nodes. */
  const handlePreviewNodeAction = React.useCallback((approvalNodeName: string) => {
    openApprovalFor(approvalNodeName);
  }, [openApprovalFor]);

  // The toast's natural width (its id text ellipsizes when clamped, so the
  // hidden remainder is scrollWidth - clientWidth). It is centred on the
  // ruler-inset canvas content (§6.3: 标尺内侧), matching the stylesheet's
  // `left: calc(50% + ruler / 2)`. If that would reach either of the preview's
  // top floats, drop the toast one float row: §6.3 keeps it centred, and the
  // plan forbids covering 添加节点 / 定位节点. The editor width arrives through
  // `editorWidth`, which re-renders on resize.
  React.useLayoutEffect(() => {
    const toast = runBarRowRef.current;
    const bar = toast?.querySelector<HTMLElement>(".xflow-editor-runbar");
    if (!execution || !toast || !bar || editorWidth <= 0) {
      setRunBarStacked(false);
      return;
    }
    const canvas = canvasFrameRef.current;
    const canvasRect = canvas?.getBoundingClientRect();
    if (!canvas || !canvasRect || canvasRect.width === 0) return;
    // jsdom has no stylesheet: an unset custom property reads as "", i.e. no ruler.
    const ruler =
      Number.parseFloat(
        window
          .getComputedStyle(toast.parentElement ?? toast)
          .getPropertyValue("--xflow-editor-banner-ruler")
      ) || 0;
    const idText = bar.querySelector<HTMLElement>(".xflow-editor-runbar__id-text");
    const hiddenId = idText ? Math.max(0, idText.scrollWidth - idText.clientWidth) : 0;
    const natural = bar.clientWidth + hiddenId;
    const start = canvasRect.left + ruler + (canvasRect.width - ruler - natural) / 2;
    const end = start + natural;
    const root = editorRootRef.current;
    const leftFloat = root?.querySelector<HTMLElement>(
      ".xflow-preview-canvas-float:not(.xflow-preview-canvas-float--end)"
    );
    const rightFloat = root?.querySelector<HTMLElement>(".xflow-preview-canvas-float--end");
    setRunBarStacked(Boolean(
      (leftFloat && leftFloat.getBoundingClientRect().right + 8 > start) ||
      (rightFloat && rightFloat.getBoundingClientRect().left - 8 < end)
    ));
  }, [editorWidth, execution]);

  React.useEffect(() => {
    setSelection((current) => {
      if (nodes.length === 0) {
        return current.keys.length === 0 && current.primary === undefined ? current : { keys: [] };
      }
      const live = new Set(nodes.map((node, index) => nodeKey(node, index)));
      const keys = current.keys.filter((key) => live.has(key));
      if (keys.length === current.keys.length) return current;
      if (keys.length === 0) {
        // No selection is a real state (the Inspector shows the workflow
        // settings); only a selection whose nodes are all gone falls back to a
        // default, exactly as the single-selection rule did.
        const fallback = defaultSelectedKey(nodes);
        return fallback === undefined ? { keys: [] } : { keys: [fallback], primary: fallback };
      }
      // The primary survives when its node does; otherwise the first remaining
      // key becomes the Inspector's subject.
      const primary = current.primary !== undefined && live.has(current.primary) ? current.primary : keys[0];
      return { keys, primary };
    });
  }, [nodes]);

  React.useEffect(() => {
    // Drop drawers the new layout cannot show: the left drawer exists in "b"
    // and "c", the right one only in "c".
    setCompactDrawer((current) => {
      if (current === "left" && layout === "a") return undefined;
      if (current === "right" && layout !== "c") return undefined;
      return current;
    });
  }, [layout]);

  const focusNodeLibrarySearch = React.useCallback(() => {
    nodeLibrarySearchRef.current?.focus({ preventScroll: true });
  }, []);
  /**
   * The drawer's opening focus: the search field when the box is already open,
   * else its title-bar key (the box itself starts hidden).
   */
  const focusNodeLibrarySearchControl = React.useCallback(() => {
    if (nodeLibrarySearchOpen) nodeLibrarySearchRef.current?.focus({ preventScroll: true });
    else nodeLibrarySearchButtonRef.current?.focus({ preventScroll: true });
  }, [nodeLibrarySearchOpen]);

  React.useEffect(() => {
    if (layout !== "a" && compactDrawer === "left" && leftDrawerTab === "library" && editMode) {
      focusNodeLibrarySearchControl();
    }
  }, [compactDrawer, editMode, focusNodeLibrarySearchControl, layout, leftDrawerTab]);

  // The element that opened a compact drawer (a rail key, or whatever held focus
  // when a shortcut opened it). Read in a layout effect so it runs before the
  // drawer moves focus inside itself.
  const compactDrawerOpenerRef = React.useRef<HTMLElement | null>(null);
  const previousCompactDrawerRef = React.useRef(compactDrawer);
  React.useLayoutEffect(() => {
    // Switching between the two drawers keeps the original opener.
    if (!compactDrawer || previousCompactDrawerRef.current) return;
    const active = document.activeElement;
    compactDrawerOpenerRef.current =
      active instanceof HTMLElement && active !== document.body ? active : null;
  }, [compactDrawer]);
  React.useEffect(() => {
    const previous = previousCompactDrawerRef.current;
    previousCompactDrawerRef.current = compactDrawer;
    if (!previous || compactDrawer) return;
    // Closing hands focus back to the opener, unless the user already moved it
    // somewhere outside the drawer (a click on the canvas, say).
    const active = document.activeElement;
    const lost = !active || active === document.body || active.closest(".xflow-editor-compact-drawer") !== null;
    const opener = compactDrawerOpenerRef.current;
    if (lost && opener?.isConnected && !opener.matches(":disabled")) opener.focus({ preventScroll: true });
  }, [compactDrawer]);

  const selectNodeByName = React.useCallback((name: string) => {
    const index = nodes.findIndex((node, nodeIndex) => nodeName(node, nodeIndex) === name);
    if (index >= 0) setSelectedKey(nodeKey(nodes[index], index));
  }, [nodes]);

  /**
   * The diagnostics' 定位节点: select the node, pan the canvas to it and hand
   * the keyboard to the canvas. The inspector is left as the user has it (same
   * rule as the node search). The preview already follows a selection that is
   * off screen; `fitNode` also covers the one that is on screen, and both land
   * on the same viewport, so a node is never panned twice to two places.
   */
  const focusLocatedNode = React.useCallback((key: string) => {
    const card = document.querySelector<HTMLElement>(
      `.xflow-editor .react-flow__node[data-id="${key.replace(/["\\]/g, "\\$&")}"] .xflow-preview-node__select`
    );
    (card ?? canvasFrameRef.current)?.focus({ preventScroll: true });
  }, []);
  // The workbench is inert while the drawer is expanded, and inert elements
  // cannot take focus: a locate from an expanded drawer finishes the focus
  // hand-over in the commit that restores the drawer.
  const pendingLocateFocusRef = React.useRef<string | undefined>(undefined);
  React.useLayoutEffect(() => {
    const key = pendingLocateFocusRef.current;
    if (key === undefined) return;
    pendingLocateFocusRef.current = undefined;
    focusLocatedNode(key);
  }, [dock, focusLocatedNode]);
  const locateDiagnosticNode = React.useCallback((name: string) => {
    const index = nodes.findIndex((node, nodeIndex) => nodeName(node, nodeIndex) === name);
    if (index < 0) return;
    const key = nodeKey(nodes[index], index);
    setSelectedKey(key);
    previewHandleRef.current?.fitNode(key);
    if (dock === "expanded") pendingLocateFocusRef.current = key;
    else focusLocatedNode(key);
  }, [dock, focusLocatedNode, nodes]);

  /**
   * The run bar's 定位: the execution snapshot names nodes by name, while the
   * canvas selects by key (`node.id ?? node.name`). Resolve the name first,
   * then select and pan — the diagnostics' locate path without the keyboard
   * hand-over, because the click came from a top float, not from the drawer.
   */
  const locateRuntimeNode = React.useCallback((name: string) => {
    const index = nodes.findIndex((node, nodeIndex) => nodeName(node, nodeIndex) === name);
    if (index < 0) return;
    const key = nodeKey(nodes[index], index);
    setSelectedKey(key);
    previewHandleRef.current?.fitNode(key);
    setDock((current) => (current === "expanded" ? "docked" : current));
  }, [nodes]);

  const openCompactDrawer = React.useCallback((drawer: "left" | "right") => {
    setCompactDrawer(drawer);
  }, []);

  // The compact drawer covers the canvas's zoom controls, so picking a run in it
  // is also the signal to get out of the way of the replay it just started.
  const selectExecutionFromDrawer = React.useCallback(
    (executionId: string) => {
      onSelectExecution?.(executionId);
      setCompactDrawer((current) => (current === "left" ? undefined : current));
    },
    [onSelectExecution]
  );

  /**
   * §6.8: the execution list is the replay's only left-column content, so every
   * entry has to prepare the column for it — a collapsed desktop column would
   * hide the list with no surface left to reopen it, and a compact drawer left
   * on 节点与大纲 would show the draft instead.
   */
  const enterRuns = React.useCallback(() => {
    changeMode("runs");
    if (layout === "a") {
      setLeftCollapsed(false);
      return;
    }
    setLeftDrawerTab("executions");
    openCompactDrawer("left");
  }, [changeMode, layout, openCompactDrawer]);

  /**
   * EL-13: the no-selection overview reads only facts the editor already holds.
   * A run comes from the host's tracked execution, its loaded list page, or the
   * lightweight latest-run read the host made on page load; with none, the row
   * is absent instead of a placeholder.
   */
  const latestOverviewRun = execution ?? executionList?.list[0] ?? latestRun;
  const workflowOverview = React.useMemo<WorkflowOverviewData>(() => ({
    sectionCount: editorSections.length,
    diagnostics,
    version: baselineWorkflow.version,
    persisted: Boolean(baselineWorkflow.id),
    unsavedCount: unsavedChanges,
    latestRun: latestOverviewRun
      ? {
          executionId: latestOverviewRun.executionId,
          status: latestOverviewRun.status,
          createdAt: latestOverviewRun.createdAt,
          updatedAt: latestOverviewRun.updatedAt
        }
      : undefined,
    onOpenDiagnostics: () => dockControllerRef.current?.open(),
    onOpenRun: onSelectExecution && canViewExecutions
      ? (executionId: string) => {
          onSelectExecution(executionId);
          enterRuns();
        }
      : undefined
  }), [
    baselineWorkflow.id,
    baselineWorkflow.version,
    canViewExecutions,
    diagnostics,
    editorSections.length,
    enterRuns,
    latestOverviewRun,
    onSelectExecution,
    unsavedChanges
  ]);

  /** Doc C §6.2: from a blocked save/run, jump to the node's parameters JSON. */
  const revealParameterJson = React.useCallback((name: string) => {
    selectNodeByName(name);
    changeMode("edit");
    setParameterTab("json");
    setInspectorRevealNonce((nonce) => nonce + 1);
    // Only the desktop flag is persisted: "b" docks the inspector and "c"
    // opens its drawer, so neither may rewrite the desktop preference.
    if (layout === "a") setRightCollapsed(false);
    else if (layout === "c") openCompactDrawer("right");
  }, [changeMode, layout, openCompactDrawer, selectNodeByName]);

  // Nonces stay monotonic across handled requests: the editor clears the
  // request once the Composer reports it, and a next nonce derived from the
  // (cleared) state could repeat the last one and be de-duplicated away.
  const focusRequestNonceRef = React.useRef(0);
  const handleFocusRequestHandled = React.useCallback((nonce: number) => {
    setInspectorFocusRequest((current) => (current && current.nonce === nonce ? undefined : current));
  }, []);

  /** The diagnostics' 定位字段 (P1-c S5): node → parameters form → focus the field. */
  const locateParameterField = React.useCallback((name: string, path: string) => {
    selectNodeByName(name);
    changeMode("edit");
    setParameterTab("form");
    focusRequestNonceRef.current += 1;
    setInspectorFocusRequest({ path, nonce: focusRequestNonceRef.current });
    setInspectorRevealNonce((nonce) => nonce + 1);
    // Only the desktop flag is persisted: "b" docks the inspector and "c"
    // opens its drawer, so neither may rewrite the desktop preference.
    if (layout === "a") setRightCollapsed(false);
    else if (layout === "c") openCompactDrawer("right");
  }, [changeMode, layout, openCompactDrawer, selectNodeByName]);

  /** §6.1.1: pressing a card-summary row selects the node and reveals that field. */
  const locateSummaryField = React.useCallback((nodeId: string, path: string) => {
    const nodes = draftWorkflow.nodes ?? [];
    const index = nodes.findIndex((candidate, at) => nodeKey(candidate, at) === nodeId);
    if (index < 0) return;
    locateParameterField(nodeName(nodes[index], index), path);
  }, [draftWorkflow.nodes, locateParameterField]);

  const openNodeLibrary = React.useCallback(() => {
    changeMode("edit");
    setDesktopRailSection("library");
    if (layout === "a") {
      setLeftCollapsed(false);
      return;
    }
    // The compact drawer uses its own state; the persisted desktop flag stays
    // as the user left it.
    setLeftDrawerTab("library");
    openCompactDrawer("left");
  }, [changeMode, layout, openCompactDrawer]);

  const focusLibrarySearchFromKey = React.useCallback(() => {
    openNodeLibrary();
    // "/" unfolds the box (§6.0.1, 2026-11-07); the nonce covers the case
    // where the gesture also mounts the column.
    setNodeLibrarySearchOpen(true);
    setLibrarySearchFocusNonce((nonce) => nonce + 1);
  }, [openNodeLibrary]);
  React.useEffect(() => {
    if (librarySearchFocusNonce > 0) focusNodeLibrarySearch();
  }, [focusNodeLibrarySearch, librarySearchFocusNonce]);

  // The replay's ⌘K locates inside the snapshot: the draft's node set can
  // differ from the one on screen (§6.8), so searching it would list nodes that
  // are not drawn and miss nodes that are.
  const searchNodes = runsMode ? replayNodes : nodes;
  const nodeSearchOptions = React.useMemo<NodeSearchOption[]>(
    () => searchNodes.map((node, index) => ({
      key: nodeKey(node, index),
      name: nodeName(node, index),
      label: nodeLabel(node, index),
      type: node.type ?? "unknown"
    })),
    [searchNodes]
  );
  const openNodeSearch = React.useCallback((trigger?: HTMLElement) => {
    if (nodeSearchOpen || searchNodes.length === 0) return;
    // Remember who opened the panel so Esc (and a pick) returns focus there.
    locateTriggerRef.current = trigger ?? (document.activeElement instanceof HTMLElement ? document.activeElement : null);
    // Remount the search so a reopen never keeps the previous filter.
    setNodeSearchNonce((nonce) => nonce + 1);
    setNodeSearchOpen(true);
  }, [nodeSearchOpen, searchNodes.length]);
  const closeNodeSearch = React.useCallback(() => {
    setNodeSearchOpen(false);
    const trigger = locateTriggerRef.current;
    locateTriggerRef.current = null;
    // The dialog is still mounted while it animates closed; restore afterwards.
    window.setTimeout(() => trigger?.focus(), 0);
  }, []);
  // Node search is a canvas locate, not an intent to edit: selecting the node
  // updates the reopen chip's name but leaves a collapsed inspector closed.
  // An expanded drawer would cover the node it just found, so it steps down.
  const locateNode = React.useCallback((key: string) => {
    setSelectedKey(key);
    setDock((current) => (current === "expanded" ? "docked" : current));
  }, []);
  const clearSelection = React.useCallback(() => setSelectedKey(undefined), []);

  // ---- Canvas context menu -------------------------------------------------

  const [contextMenu, setContextMenu] = React.useState<ContextMenuRequest>();
  /** The section whose × was pressed, waiting on the delete confirmation. */
  const [sectionPendingDelete, setSectionPendingDelete] = React.useState<string>();
  /**
   * Bumped to ask the Inspector to start its header rename. Kept until a
   * mounted Inspector consumes it: the same gesture may mount the panel first
   * (desktop re-expand, compact drawer), so a mount must still see the request.
   */
  const [nameFocusNonce, setNameFocusNonce] = React.useState<number | undefined>(undefined);
  const closeContextMenu = React.useCallback(() => setContextMenu(undefined), []);
  const handleNameFocusHandled = React.useCallback((nonce: number) => {
    setNameFocusNonce((current) => (current === nonce ? undefined : current));
  }, []);

  /** Right-click on a node: select it (the menu always acts on the node under the pointer). */
  const openNodeContextMenu = React.useCallback((nodeId: string, position: { clientX: number; clientY: number }) => {
    setSelectedKey(nodeId);
    setContextMenu({ kind: "node", nodeId, clientX: position.clientX, clientY: position.clientY });
  }, []);
  const openPaneContextMenu = React.useCallback(
    (position: { clientX: number; clientY: number; flowX: number; flowY: number }) => {
      setContextMenu({
        kind: "pane",
        clientX: position.clientX,
        clientY: position.clientY,
        flowX: position.flowX,
        flowY: position.flowY
      });
    },
    []
  );

  /** 打开属性: bring the Inspector forward for a node (drawer in the compact layout). */
  const openInspectorFor = React.useCallback((key: string) => {
    setSelectedKey(key);
    changeMode("edit");
    setInspectorRevealNonce((nonce) => nonce + 1);
    // Only the desktop flag is persisted: "b" docks the inspector and "c"
    // opens its drawer, so neither may rewrite the desktop preference.
    if (layout === "a") setRightCollapsed(false);
    else if (layout === "c") openCompactDrawer("right");
  }, [changeMode, layout, openCompactDrawer]);

  /** 重命名: select the node, reveal the Inspector and start its header rename. */
  const renameNodeFromMenu = React.useCallback((key: string) => {
    setSelectedKey(key);
    changeMode("edit");
    setNameFocusNonce((nonce) => (nonce ?? 0) + 1);
    // Only the desktop flag is persisted: "b" docks the inspector and "c"
    // opens its drawer, so neither may rewrite the desktop preference.
    if (layout === "a") setRightCollapsed(false);
    else if (layout === "c") openCompactDrawer("right");
  }, [changeMode, layout, openCompactDrawer]);

  /** 启用 / 禁用节点 goes through the node form's own patch path, so it is undoable. */
  const toggleNodeDisabled = React.useCallback((key: string) => {
    const nodesNow = latestDraftRef.current.nodes ?? [];
    const index = nodesNow.findIndex((node, nodeIndex) => nodeKey(node, nodeIndex) === key);
    if (index < 0) return;
    applyNodePatches(key, [{ op: "set", path: "/disabled", value: !nodesNow[index].disabled }]);
  }, [applyNodePatches]);

  /** 连接到: this node's first output port to the target's first input port. */
  const connectNodeTo = React.useCallback((key: string, targetName: string) => {
    commitWorkflowWith((latest) => {
      const source = (latest.nodes ?? []).find((node, index) => nodeKey(node, index) === key);
      if (!source) return latest;
      // A node with no output port (xflow.end, xflow.start's inputs, ...) has
      // nowhere to connect from: adding the edge under a made-up "main" port
      // would write a connection the runtime cannot route.
      const outputPort = supportedOutputPorts(source, latest)[0];
      if (!outputPort) return latest;
      const target = workflowNodeByName(latest, targetName);
      const inputPort = target ? supportedInputPorts(target)[0] : undefined;
      if (!inputPort) return latest;
      return addConnection(latest, source, targetName, outputPort, inputPort);
    });
  }, [commitWorkflowWith]);

  /** 断开所有连接: every edge touching the node, in ONE updater (one undo entry). */
  const disconnectNode = React.useCallback((key: string) => {
    commitWorkflowWith((latest) => {
      const node = (latest.nodes ?? []).find((candidate, index) => nodeKey(candidate, index) === key);
      const name = node?.name ?? node?.id;
      if (!name) return latest;
      return listConnectionReferences(latest)
        .filter((reference) => reference.sourceName === name || reference.targetName === name)
        .reduce((workflow, reference) => removeConnectionFromWorkflow(workflow, reference), latest);
    });
  }, [commitWorkflowWith]);

  /** The view commands the preview hands over once React Flow is live. */
  const previewHandleRef = React.useRef<XFlowPreviewHandle | undefined>(undefined);
  const handlePreviewReady = React.useCallback((handle: XFlowPreviewHandle) => {
    previewHandleRef.current = handle;
  }, []);

  /** §6.3 适应视图: the readable minimum zoom the layout fit already uses. */
  const fitCanvasView = React.useCallback(() => {
    previewHandleRef.current?.fitView({ minZoom: READABLE_FIT_ZOOM });
  }, []);

  /** The rendered card of a node, by the id the preview puts on it. */
  const canvasNodeElement = React.useCallback(
    (key: string) =>
      document.querySelector<HTMLElement>(`.xflow-editor .react-flow__node[data-id="${key.replace(/["\\]/g, "\\$&")}"]`),
    []
  );

  /** The measured canvas box of a node, so auto layout spaces real cards apart. */
  const nodeBox = React.useCallback(
    (key: string) => {
      const element = canvasNodeElement(key);
      const width = element?.offsetWidth ?? 0;
      const height = element?.offsetHeight ?? 0;
      return width > 0 && height > 0 ? { width, height } : defaultNodeBox;
    },
    [canvasNodeElement]
  );

  /**
   * 创建分区: one visual box around the current selection. Geometry is the
   * union of the cards' measured boxes (the same measurement 自动布局 uses;
   * card height follows its content, so no fixed size is assumed) plus a
   * uniform padding. `node_keys` reuses the canvas's stable identity (`id ??
   * name`), exactly like positions/ui. The selection is deliberately left
   * alone: a section is not selectable yet, so moving the selection would
   * throw away the node context the box was just drawn from.
   */
  const createSectionFromSelection = React.useCallback(() => {
    if (!editMode || selection.keys.length === 0) return;
    const byKey = new Map(toGraphModel(latestDraftRef.current).nodes.map((node) => [node.id, node]));
    const keys: string[] = [];
    let minX = Infinity;
    let minY = Infinity;
    let maxX = -Infinity;
    let maxY = -Infinity;
    for (const key of selection.keys) {
      const node = byKey.get(key);
      if (!node) continue;
      const box = nodeBox(key);
      keys.push(key);
      minX = Math.min(minX, node.position.x);
      minY = Math.min(minY, node.position.y);
      maxX = Math.max(maxX, node.position.x + box.width);
      maxY = Math.max(maxY, node.position.y + box.height);
    }
    if (keys.length === 0) return;
    updateSections((current) => [
      ...current,
      {
        id: newSectionId(),
        title: defaultSectionTitle(current),
        node_keys: keys,
        x: minX - sectionPadding,
        y: minY - sectionPadding,
        width: maxX - minX + sectionPadding * 2,
        height: maxY - minY + sectionPadding * 2
      }
    ]);
  }, [editMode, nodeBox, selection.keys, updateSections]);

  /** An emptied title falls back to the default name instead of an invisible chip. */
  const renameSection = React.useCallback((sectionId: string, title: string) => {
    updateSections((current) =>
      current.map((section) => {
        if (section.id !== sectionId) return section;
        const nextTitle = title.trim() || defaultSectionTitle(current, sectionId);
        return section.title === nextTitle ? section : { ...section, title: nextTitle };
      })
    );
  }, [updateSections]);

  /**
   * A move or resize, committed once when the preview's gesture ends. Only the
   * rectangle changes: `node_keys` is the membership snapshot taken at
   * creation and moving the box never moves (or adopts) the cards inside it.
   * Like every other section write this bypasses the WorkflowDef history
   * (ruling a), and it is not confirmed -- confirmation is for deletes.
   */
  const updateSectionGeometry = React.useCallback(
    (sectionId: string, geometry: PreviewSectionGeometry) => {
      updateSections((current) =>
        current.map((section) => {
          if (section.id !== sectionId) return section;
          const unchanged =
            section.x === geometry.x &&
            section.y === geometry.y &&
            section.width === geometry.width &&
            section.height === geometry.height;
          return unchanged ? section : { ...section, ...geometry };
        })
      );
    },
    [updateSections]
  );

  /*
   * Sections are not part of the WorkflowDef history snapshots, so a delete is
   * not undoable; it asks first. The confirmation is editor-owned because the
   * preview package has no modal primitives (and no antd dependency).
   */
  const requestSectionDelete = React.useCallback((sectionId: string) => {
    setSectionPendingDelete(sectionId);
  }, []);
  const confirmSectionDelete = React.useCallback(() => {
    const sectionId = sectionPendingDelete;
    setSectionPendingDelete(undefined);
    if (sectionId === undefined) return;
    updateSections((current) => current.filter((section) => section.id !== sectionId));
  }, [sectionPendingDelete, updateSections]);

  /**
   * Fits the view once the moved cards are actually on the canvas. The new
   * positions reach React Flow through the owner (which echoes the updated
   * workflow back down), so they land a few frames after the commit; framing
   * before that would fit the OLD bounds and leave the new graph half
   * off-canvas. The attempt cap keeps a card that never renders (or is not
   * where we put it) from holding the fit back forever.
   */
  const layoutFitFrameRef = React.useRef<number | undefined>(undefined);
  React.useEffect(
    () => () => {
      if (layoutFitFrameRef.current !== undefined) cancelAnimationFrame(layoutFitFrameRef.current);
    },
    []
  );
  const fitWhenNodesMoved = React.useCallback(
    (positions: Map<string, LayoutPoint>, attempt = 0) => {
      const landed = Array.from(positions).every(([key, point]) => {
        const style = canvasNodeElement(key)?.style.transform ?? "";
        const placed = /translate\(\s*(-?[\d.]+)px,\s*(-?[\d.]+)px/.exec(style);
        return placed ? Math.abs(Number(placed[1]) - point.x) < 0.5 && Math.abs(Number(placed[2]) - point.y) < 0.5 : false;
      });
      if (landed || attempt >= 20) {
        layoutFitFrameRef.current = undefined;
        // The row/column pitch now follows the measured cards, but a large graph
        // still cannot fit at a readable zoom; the fit anchors its top-left
        // rather than shrinking to the 11% the old whole-graph fit chose.
        previewHandleRef.current?.fitView({ minZoom: READABLE_FIT_ZOOM });
        return;
      }
      layoutFitFrameRef.current = requestAnimationFrame(() => fitWhenNodesMoved(positions, attempt + 1));
    },
    [canvasNodeElement]
  );

  /** 自动布局: every position in ONE updater (one undo entry), then fit the view. */
  const autoLayoutWorkflow = React.useCallback(() => {
    const positions = layoutWorkflowPositions(latestDraftRef.current, nodeBox);
    if (positions.size === 0) return;
    commitWorkflowWith((latest) => ({
      ...latest,
      nodes: (latest.nodes ?? []).map((node, index) => {
        const point = positions.get(nodeKey(node, index));
        return point ? { ...node, position: point } : node;
      })
    }));
    fitWhenNodesMoved(positions);
  }, [commitWorkflowWith, fitWhenNodesMoved, nodeBox]);

  const contextMenuNode = React.useMemo(() => {
    const nodeId = contextMenu?.kind === "node" ? contextMenu.nodeId : undefined;
    if (!nodeId) return undefined;
    const index = nodes.findIndex((node, nodeIndex) => nodeKey(node, nodeIndex) === nodeId);
    return index >= 0 ? { index, node: nodes[index] } : undefined;
  }, [contextMenu, nodes]);

  // An undo (or any other writer) can take the node away while its menu is
  // open; the menu closes instead of floating over an empty canvas.
  React.useEffect(() => {
    if (contextMenu?.kind !== "node" || contextMenuNode) return;
    setContextMenu(undefined);
  }, [contextMenu, contextMenuNode]);

  const nodeContextMenuItems = React.useMemo<MenuProps["items"]>(() => {
    if (!contextMenuNode) return [];
    const { index, node } = contextMenuNode;
    const key = nodeKey(node, index);
    const name = nodeName(node, index);
    // While the node's parameters JSON does not parse the form is read-only, and
    // so is the disable toggle that writes through it.
    const patchable = !parameterDrafts[key]?.error;
    // A node without a single output port has nothing to connect from, so the
    // whole 连接到 entry is unavailable rather than silently doing nothing.
    const outputPort = supportedOutputPorts(node, draftWorkflow)[0];
    const connectable = Boolean(outputPort);
    const existingTargets = new Set(
      outputPort
        ? listConnectionReferences(draftWorkflow)
            .filter((reference) => reference.sourceName === name && reference.sourcePort === outputPort)
            .map((reference) => reference.targetName)
        : []
    );
    const connectTargets = (draftWorkflow.nodes ?? [])
      .map((candidate, candidateIndex) => ({ name: nodeName(candidate, candidateIndex), node: candidate }))
      .filter(({ name: candidateName, node: candidate }) =>
        candidateName !== name && !isSupplyNode(candidate) && supportedInputPorts(candidate).length > 0
      )
      .map(({ name: candidateName }) => ({
        disabled: existingTargets.has(candidateName),
        key: `connect:${candidateName}`,
        label: candidateName
      }));
    const hasConnections = listConnectionReferences(draftWorkflow)
      .some((reference) => reference.sourceName === name || reference.targetName === name);
    return [
      { icon: <SearchIcon />, key: "open", label: <ContextMenuLabel>打开属性</ContextMenuLabel> },
      { icon: <EditIcon />, key: "rename", label: <ContextMenuLabel>重命名</ContextMenuLabel> },
      {
        disabled: !patchable,
        icon: <UploadIcon />,
        key: "duplicate",
        label: <ContextMenuLabel hint="⌘D">复制节点</ContextMenuLabel>
      },
      {
        disabled: !patchable,
        icon: node.disabled ? <CheckIcon /> : <WarnIcon />,
        key: "toggle-disabled",
        label: <ContextMenuLabel>{node.disabled ? "启用节点" : "禁用节点"}</ContextMenuLabel>
      },
      { type: "divider" },
      {
        children: connectTargets.length > 0 ? connectTargets : [{ disabled: true, key: "connect:none", label: "没有可连接的目标" }],
        disabled: !connectable,
        icon: <BranchIcon />,
        key: "connect",
        label: <ContextMenuLabel note={connectable ? undefined : "该节点没有输出端口"}>连接到</ContextMenuLabel>
      },
      {
        disabled: !hasConnections,
        icon: <NodeIndexIcon />,
        key: "disconnect-all",
        label: <ContextMenuLabel>断开所有连接</ContextMenuLabel>
      },
      { type: "divider" },
      // A host without onRunNode cannot run part of a graph; an item that only
      // says why it is dead is developer copy in a product menu. Hide both.
      ...(onRunNode
        ? [
            {
              icon: <PlayIcon />,
              key: "run-from",
              label: <ContextMenuLabel>从此节点运行</ContextMenuLabel>
            },
            {
              icon: <SkipIcon />,
              key: "run-to",
              label: <ContextMenuLabel>运行到此节点</ContextMenuLabel>
            },
            { type: "divider" as const }
          ]
        : []),
      {
        danger: true,
        icon: <TrashIcon />,
        key: "delete",
        label: <ContextMenuLabel hint="Del">删除节点</ContextMenuLabel>
      }
    ];
  }, [contextMenuNode, draftWorkflow, onRunNode, parameterDrafts]);

  const paneContextMenuItems = React.useMemo<MenuProps["items"]>(() => {
    const groups = nodeLibraryGroups
      .map((group) => {
        const descriptors = libraryDescriptors.filter((descriptor) => descriptor.group === group);
        if (descriptors.length === 0) return null;
        return {
          children: descriptors.map((descriptor) => ({
            icon: descriptor.icon,
            key: `add:${descriptor.type}`,
            label: descriptor.label
          })),
          key: `group:${group}`,
          label: group,
          type: "group" as const
        };
      })
      .filter((group): group is NonNullable<typeof group> => group !== null);
    return [
      {
        children: groups,
        icon: <PlusIcon />,
        key: "add-node",
        label: <ContextMenuLabel>添加节点</ContextMenuLabel>
      },
      {
        disabled: selection.keys.length === 0,
        icon: <GridIcon />,
        key: "create-section",
        label: (
          <ContextMenuLabel note={selection.keys.length === 0 ? "先选中节点" : `${selection.keys.length} 个节点`}>
            创建分区
          </ContextMenuLabel>
        )
      },
      { type: "divider" },
      {
        icon: <FitIcon />,
        key: "fit-view",
        label: <ContextMenuLabel>适应视图</ContextMenuLabel>
      },
      {
        disabled: (draftWorkflow.nodes ?? []).length === 0,
        icon: <LayoutIcon />,
        key: "auto-layout",
        label: <ContextMenuLabel>自动布局</ContextMenuLabel>
      }
    ];
  }, [draftWorkflow.nodes, libraryDescriptors, selection.keys.length]);

  const handleContextMenuSelect = React.useCallback((itemKey: string) => {
    const request = contextMenu;
    if (!request) return;
    if (request.kind === "pane") {
      if (itemKey === "create-section") {
        createSectionFromSelection();
        return;
      }
      if (itemKey === "fit-view") {
        // Same readable floor as 自动布局 and the initial view: a huge graph is
        // anchored at its entry column rather than shrunk to an unreadable fit.
        previewHandleRef.current?.fitView({ minZoom: READABLE_FIT_ZOOM });
        return;
      }
      if (itemKey === "auto-layout") {
        autoLayoutWorkflow();
        return;
      }
      if (!itemKey.startsWith("add:") || request.flowX === undefined || request.flowY === undefined) return;
      dropNode(itemKey.slice("add:".length), { x: request.flowX, y: request.flowY });
      return;
    }
    const nodeId = request.nodeId;
    if (!nodeId) return;
    if (itemKey === "open") openInspectorFor(nodeId);
    else if (itemKey === "rename") renameNodeFromMenu(nodeId);
    else if (itemKey === "duplicate") duplicateSelectedNode();
    else if (itemKey === "toggle-disabled") toggleNodeDisabled(nodeId);
    else if (itemKey === "disconnect-all") disconnectNode(nodeId);
    else if (itemKey.startsWith("connect:")) connectNodeTo(nodeId, itemKey.slice("connect:".length));
    else if (itemKey === "run-from") void runNode(nodeId, "from");
    else if (itemKey === "run-to") void runNode(nodeId, "to");
    else if (itemKey === "delete") deleteSelectedNode();
  }, [
    autoLayoutWorkflow,
    connectNodeTo,
    contextMenu,
    createSectionFromSelection,
    deleteSelectedNode,
    disconnectNode,
    dropNode,
    duplicateSelectedNode,
    openInspectorFor,
    renameNodeFromMenu,
    runNode,
    toggleNodeDisabled
  ]);

  React.useEffect(() => {
    const runShortcut = (id: string) => {
      switch (id) {
        case "undo":
          undoWorkflow();
          return;
        case "redo":
          redoWorkflow();
          return;
        case "save":
          // An unwired capability draws no button, so the shortcut is its only
          // feedback: report it even when the draft is clean.
          if (!editMode) return;
          if (!onSave || !saveClean) void saveWorkflow();
          return;
        case "run":
          if (!editMode) return;
          if (!onRun || !running) void runWorkflow();
          return;
        case "duplicate":
          duplicateSelectedNodes();
          return;
        case "findNode":
          openNodeSearch();
          return;
        case "toggleLeftPanel":
          toggleLeftPanel();
          return;
        case "toggleRightPanel":
          toggleRightPanel();
          return;
        case "toggleDiagnostics":
          dockControllerRef.current?.toggle();
          return;
        case "toggleDiagnosticsSummary":
          // ⇧P walks the dock between its summary (docked) and expanded
          // heights; a collapsed dock opens to the summary first. 运行记录 does
          // not mount the dock, so there is no state to walk there.
          if (!dockControllerRef.current) return;
          setDock((current) => (current === "docked" ? "expanded" : "docked"));
          return;
        case "selectTool":
          setCanvasTool("select");
          return;
        case "connectTool":
          setCanvasTool("connect");
          return;
        case "addNode":
          // Advertised by the canvas float, which preview mode does not show.
          if (editMode) openNodeLibrary();
          return;
        case "searchLibrary":
          // The library only exists in edit mode; preview has nothing to search.
          if (editMode) focusLibrarySearchFromKey();
          return;
        case "escape":
          leaveTransientMode();
          return;
        case "shortcutsHelp":
          setShortcutsOpen(true);
          return;
        default:
          return;
      }
    };

    const handleCanvasShortcut = (event: KeyboardEvent) => {
      // An open canvas menu owns the keyboard: its own capture-phase handler
      // takes Escape, and Delete / ⌘D must not act on the node behind it (that
      // would delete the node and leave the menu pointing at nothing).
      if (contextMenu) return;
      /**
       * Printable-key bindings must not fire — or swallow the browser default —
       * for events the host page handed somewhere else. A window/document
       * dispatch (nothing focused) still belongs to the mounted editor.
       */
      const editorOwnsEvent = (target: EventTarget | null): boolean => {
        const root = editorRootRef.current;
        if (!root) return false;
        if (target instanceof Node && root.contains(target)) return true;
        const focus = document.activeElement;
        return !focus || focus === document.body || focus === document.documentElement || root.contains(focus);
      };
      const inTextEntry = isTextEntryTarget(event.target);
      // A printable key without a primary modifier belongs to the field it was
      // typed into, whatever the binding's scope: "?" must reach a textarea as
      // text, never open the shortcut sheet that would take focus away (and
      // with it the Enter that follows). Modifier chords stay live in fields.
      const printableKey = event.key.length === 1 && !isPrimaryModifier(event);
      for (const shortcut of editorShortcuts) {
        if (inTextEntry && (shortcut.scope === "canvas" || printableKey)) continue;
        if (!shortcut.match(event)) continue;
        if (shortcut.inEditorOnly && !editorOwnsEvent(event.target)) continue;
        // Esc inside a popup (menu, listbox, dialog) closes that popup only.
        if (shortcut.id === "escape" && isInsidePopup(event.target)) continue;
        // The workbench behind an expanded drawer is inert: shortcuts that act on
        // it (undo, duplicate, panels, tools...) must not reach what cannot be seen.
        if (dock === "expanded" && !expandedDockShortcuts.has(shortcut.id)) continue;
        if (shortcut.preventDefault !== false) event.preventDefault();
        // Holding the chord must not flicker the dock, and a dialog in front
        // owns the keyboard: the browser default is still swallowed above.
        if (
          (shortcut.id === "toggleDiagnostics" || shortcut.id === "toggleDiagnosticsSummary")
          && (event.repeat || shortcutsOpen || nodeSearchOpen)
        ) return;
        runShortcut(shortcut.id);
        return;
      }
    };
    window.addEventListener("keydown", handleCanvasShortcut);
    return () => window.removeEventListener("keydown", handleCanvasShortcut);
  }, [
    contextMenu,
    dock,
    duplicateSelectedNodes,
    editMode,
    leaveTransientMode,
    nodeSearchOpen,
    onRun,
    onSave,
    focusLibrarySearchFromKey,
    openNodeLibrary,
    openNodeSearch,
    readOnly,
    redoWorkflow,
    running,
    runWorkflow,
    saveClean,
    saveWorkflow,
    shortcutsOpen,
    toggleLeftPanel,
    toggleRightPanel,
    undoWorkflow
  ]);

  // §6.0: desktop collapse flags. The compact bands are rails/drawers, so a
  // persisted desktop preference never shrinks a compact pane.
  const desktopLeftCollapsed = layout === "a" && leftCollapsed;
  const desktopRightCollapsed = layout === "a" && rightCollapsed;
  // §6.0「拖动调整宽度」: the grid uses the fitted widths so the 480px canvas
  // floor also survives a window shrink after a wide preference was stored; the
  // stored value itself is left alone and comes back when there is room again.
  // A collapsed column occupies only the rail (left) or nothing (right), which
  // is what the drag's own maximum is measured against.
  const panelWidths = fitPanelWidths({
    widths: storedPanelWidths,
    editorWidth,
    leftCollapsed: desktopLeftCollapsed,
    rightCollapsed: desktopRightCollapsed
  });
  const leftPanelMax = panelWidthMax("left", editorWidth, desktopRightCollapsed ? 0 : panelWidths.right);
  const rightPanelMax = panelWidthMax(
    "right",
    editorWidth,
    PANEL_RAIL_WIDTH + (desktopLeftCollapsed ? 0 : panelWidths.left)
  );
  const resizePanel = React.useCallback((side: PanelSide, next: number) => {
    setStoredPanelWidths((current) => {
      const clamped = clampPanelWidth(side, next);
      return current[side] === clamped ? current : { ...current, [side]: clamped };
    });
  }, []);
  // Persist on settle, not per pointer frame: a drag would otherwise write
  // localStorage ~60 times a second. Keyboard steps are outside a drag and land
  // here immediately.
  React.useEffect(() => {
    if (resizingPanel) return;
    writePanelWidths(storedPanelWidths);
  }, [resizingPanel, storedPanelWidths]);
  // Collapsing the column unmounts whatever held focus inside it (the 收起左栏
  // key, a library row); the rail stays, so hand focus to its 节点 key when the
  // collapse started inside the panel (§6.0, 2026-11-06). A collapse started
  // outside it (the rail key itself, ⌘B on the canvas) leaves focus alone.
  React.useEffect(() => {
    if (!desktopLeftCollapsed) {
      leftCollapseFocusRef.current = false;
      return;
    }
    if (!leftCollapseFocusRef.current) return;
    leftCollapseFocusRef.current = false;
    editorRootRef.current
      ?.querySelector<HTMLButtonElement>(".xflow-editor-desktop-rail button[aria-label='节点与大纲']")
      ?.focus({ preventScroll: true });
  }, [desktopLeftCollapsed]);
  // The right column's recovery entry is the canvas chip (§6.0): focus inside
  // the panel moves there, focus outside (⌥⌘B on the canvas) stays put.
  React.useEffect(() => {
    if (!desktopRightCollapsed) {
      rightCollapseFocusRef.current = false;
      return;
    }
    if (!rightCollapseFocusRef.current) return;
    rightCollapseFocusRef.current = false;
    editorRootRef.current
      ?.querySelector<HTMLButtonElement>(".xflow-editor-canvas-reopen")
      ?.focus({ preventScroll: true });
  }, [desktopRightCollapsed]);
  // Leaving the desktop layout swaps the left column for the compact rail and
  // closes the drawer, which unmounts a focused library row or outline item the
  // same way; hand focus to the rail's 节点 key instead of <body>.
  const wasDesktopLayoutRef = React.useRef(layout === "a");
  React.useEffect(() => {
    const was = wasDesktopLayoutRef.current;
    wasDesktopLayoutRef.current = layout === "a";
    if (layout === "a" || !was) return;
    if (document.activeElement && document.activeElement !== document.body) return;
    editorRootRef.current
      ?.querySelector<HTMLButtonElement>(".xflow-editor-compact-rail--left button[aria-label='节点与大纲']")
      ?.focus();
  }, [layout]);
  // The mirror: widening to the desktop layout closes the compact drawer and
  // unmounts what held focus inside it (the drawer may still be animating out,
  // so focus inside it counts as lost too); the desktop rail's 节点 key takes it.
  const wasCompactLayoutRef = React.useRef(layout !== "a");
  React.useEffect(() => {
    const was = wasCompactLayoutRef.current;
    wasCompactLayoutRef.current = layout !== "a";
    if (layout !== "a" || !was) return;
    const active = document.activeElement;
    const inDrawer = active instanceof Element && active.closest(".xflow-editor-compact-drawer") !== null;
    if (active && active !== document.body && !inDrawer) return;
    editorRootRef.current
      ?.querySelector<HTMLButtonElement>(".xflow-editor-desktop-rail button[aria-label='节点与大纲']")
      ?.focus();
  }, [layout]);
  const collapseLeftAction = layout === "a" ? (
    <Tooltip classNames={editorTooltipClassNames} title="收起左栏 ⌘B">
      <Button
        aria-expanded
        aria-label="收起左栏"
        className="xflow-editor-panel-collapse"
        color="default"
        icon={<SideLeftIcon />}
        size="small"
        variant="text"
        onClick={collapseLeftPanel}
      />
    </Tooltip>
  ) : undefined;
  const locateSelectedNode = React.useCallback(() => {
    if (selectedKey !== undefined) previewHandleRef.current?.fitNode(selectedKey);
  }, [selectedKey]);
  /**
   * An outline row: select the node and centre it, the same pair the
   * diagnostics' 定位节点 runs. The inspector is left as the user has it
   * (E1b), and focus stays on the row so the tree keeps its keyboard.
   */
  const selectOutlineNode = React.useCallback((key: string) => {
    setSelectedKey(key);
    previewHandleRef.current?.fitNode(key);
  }, []);
  // The last outline row was deleted while it held focus: nothing in the tree
  // can take it (the empty note is not focusable), so hand it to the library
  // search key, else (preview, or no library on screen) the rail's 节点与大纲 key.
  const handleOutlineFocusLost = React.useCallback(() => {
    if (document.activeElement && document.activeElement !== document.body) return;
    // Try the key for real and judge by where focus ended up, not by a
    // pre-check of the ref: a library that is on screen takes focus, one that is
    // not (preview, unmounted) leaves it on <body> and the rail key gets it.
    nodeLibrarySearchButtonRef.current?.focus({ preventScroll: true });
    if (document.activeElement && document.activeElement !== document.body) return;
    editorRootRef.current
      ?.querySelector<HTMLButtonElement>(".xflow-editor-desktop-rail button[aria-label='节点与大纲'], .xflow-editor-compact-rail--left button[aria-label='节点与大纲']")
      ?.focus();
  }, []);
  /**
   * The 节点 state of the left column (§6.0.1): the node library over the
   * outline, one region each, split by the draggable rule. Preview has no
   * library, so the outline fills the column alone and carries the collapse
   * action itself.
   */
  /**
   * §6.0.1 (2026-11-07 ruling): the outline's status dots speak only for a
   * replayed execution, and only while 运行记录 — the view that replays it — is
   * on screen. 编辑 draws none even when the host still carries the previous
   * selection (the admin keeps `selectedExecution` after switching back), so
   * the tree can never disagree with the draft's all-pending canvas.
   */
  const replayRuntime = runsMode && selectedExecution && executionSnapshotRuntime ? executionSnapshotRuntime : undefined;
  const renderNodeZones = (headerAction: React.ReactNode): React.ReactElement => (
    <LeftZones
      dual={editMode}
      library={
        <NodeLibrary
          descriptors={libraryDescriptors}
          error={nodeTypesError}
          groups={nodeLibraryGroups}
          hasTrigger={workflowHasTrigger(draftWorkflow.nodes ?? [])}
          headerAction={headerAction}
          recentTypes={recentNodeTypes}
          searchButtonRef={nodeLibrarySearchButtonRef}
          searchInputRef={nodeLibrarySearchRef}
          searchOpen={nodeLibrarySearchOpen}
          onAddNode={addNodeByType}
          onRetry={onRetryNodeTypes}
          onSearchOpenChange={setNodeLibrarySearchOpen}
        />
      }
      outline={
        <OutlinePanel
          canLocate={selectedNode !== undefined}
          headerAction={editMode ? undefined : headerAction}
          nodeCategories={nodeCategories}
          runtime={replayRuntime ?? localRuntime}
          sections={editorSections}
          selectedKey={selectedKey}
          showStatus={replayRuntime !== undefined}
          workflow={draftWorkflow}
          onAddNode={editMode ? openNodeLibrary : undefined}
          onDeleteSelected={runsMode || dock === "expanded" || canvasDialogOpen ? undefined : deleteSelection}
          onFocusLost={handleOutlineFocusLost}
          onLocate={locateSelectedNode}
          onSelectNode={selectOutlineNode}
        />
      }
    />
  );
  const collapseRightAction = (
    <Tooltip classNames={editorTooltipClassNames} title="收起属性面板 ⌥⌘B">
      <Button
        aria-expanded
        aria-label="收起属性面板"
        className="xflow-editor-panel-collapse"
        color="default"
        icon={<SideRightIcon />}
        size="small"
        variant="text"
        onClick={() => (layout === "c" ? setCompactDrawer(undefined) : collapseRightPanel())}
      />
    </Tooltip>
  );
  // §6.0: the preview notice keeps the panel title bar — in the docked column
  // and in the compact drawer alike — so the collapse entry is always present.
  const previewInspectorElement = (
    <section className="xflow-editor-preview-inspector" aria-label="预览模式说明">
      <div className="xflow-editor-preview-inspector__header">
        <EyeIcon />
        <strong>{readOnly ? "只读" : "预览模式"}</strong>
        {collapseRightAction}
      </div>
      <p>{readOnly ? "画布、节点属性和工作流定义均保持只读。" : "画布、节点属性和工作流定义均保持只读。切换到编辑模式后可继续修改。"}</p>
    </section>
  );
  // §6.0: a double-click on a node is the "edit this node" gesture; a single
  // click only selects, so a collapsed inspector stays out of the way.
  const handleCanvasDoubleClick = React.useCallback((event: React.MouseEvent<HTMLDivElement>) => {
    const target = event.target as Element | null;
    const nodeId = target?.closest?.("[data-node-id]")?.getAttribute("data-node-id");
    if (!nodeId) return;
    setSelectedKey(nodeId);
    if (layout === "a") setRightCollapsed(false);
    else if (layout === "c") setCompactDrawer("right");
  }, [layout]);

  // The Inspector header's ⋯ menu toggles the selected node (header ≠ canvas:
  // it names the node by key, the same way toggleNodeDisabled does).
  const toggleSelectedNodeDisabled = React.useCallback(() => {
    if (selectedKey) toggleNodeDisabled(selectedKey);
  }, [selectedKey, toggleNodeDisabled]);

  // §6.12 运行 tab: a suspended approval node offers 处理审批 for the tracked run.
  // The replay selects from the snapshot graph, so the definition and index
  // must come from that graph too — a live draft may have renamed the node.
  const selectedApprovalDefinition = runsMode ? replaySelectedNode : selectedNode;
  const selectedApprovalDefinitionIndex = runsMode ? replaySelectedIndex : selectedIndex;
  const selectedApprovalName =
    selectedApprovalDefinition?.type === APPROVAL_NODE_TYPE
      ? nodeName(selectedApprovalDefinition, selectedApprovalDefinitionIndex)
      : undefined;
  const selectedApprovalSuspended = Boolean(
    selectedApprovalName &&
      trackedExecution?.nodes?.some((candidate) => candidate.name === selectedApprovalName && candidate.status === "suspended")
  );
  const handleSelectedApproval = selectedApprovalSuspended && selectedApprovalName
    ? () => openApprovalFor(selectedApprovalName)
    : undefined;

  const inspectorElement = (
    // The inspector lives in the editor density tier (§6.4, 2026-11-06): the
    // same 28 / 22 step as the top bar, here through the nested provider so the
    // panel's AntD controls, popups and dialogs follow it. Before this it only
    // wrapped the <header>; the canvas keeps its foundation step.
    <ConfigProvider theme={editorDensityTheme}>
    <Inspector
      defaultTab={runsMode ? "run" : undefined}
      editable={editMode}
      headerAction={collapseRightAction}
      externalIssues={
        !runsMode && selectedNode ? externalIssuesMap.get(nodeName(selectedNode, selectedIndex)) : undefined
      }
      suppressedChecks={
        selectedNode && pristineNodes.has(nodeKey(selectedNode, selectedIndex)) ? REQUIRED_CHECKS : undefined
      }
      focusRequest={inspectorFocusRequest}
      formHost={formHost}
      nameFocusNonce={nameFocusNonce}
      nodeTypes={nodeTypes}
      nodeCategories={nodeCategories}
      parameterDrafts={parameterDrafts}
      parameterTab={parameterTab}
      revealNonce={inspectorRevealNonce}
      runtime={runsMode ? executionSnapshotRuntime : localRuntime}
      selectedIndex={runsMode ? replaySelectedIndex : selectedIndex}
      selectedNode={runsMode ? replaySelectedNode : selectedNode}
      workflow={canvasWorkflow}
      workflowJsonDrafts={workflowJsonDrafts}
      onApplyNodePatches={applyNodePatches}
      onChangeWith={commitWorkflowWith}
      running={running}
      onOpenExecution={onOpenExecution}
      // §6.12: the Inspector's 运行 tab is an entry in the replay too — the
      // snapshot node is where an operator already looks for its attempt.
      onHandleApproval={handleSelectedApproval}
      onRerunFromNode={replayRerunFromNode}
      onRunNode={!runsMode && onRunNode && selectedKey ? () => void runNode(selectedKey, "to") : undefined}
      replay={runsMode}
      onDeleteNode={deleteSelectedNode}
      onDuplicateNode={duplicateSelectedNode}
      onToggleNodeDisabled={toggleSelectedNodeDisabled}
      onFocusRequestHandled={handleFocusRequestHandled}
      onNameFocusHandled={handleNameFocusHandled}
      onNodeRenamed={handleNodeRenamed}
      onParameterCommit={commitParameterDraft}
      onParameterTabChange={setParameterTab}
      onParameterText={updateParameterText}
      onWorkflowJsonText={updateWorkflowJsonText}
      // The workflow settings' 入口 rows carry canvas keys, so they reuse the
      // outline's key-keyed select-and-centre pair (locateDiagnosticNode takes
      // a node *name* and would miss a node whose id differs from it).
      onLocateNode={selectOutlineNode}
      // EL-13: the overview describes this draft, so a replay (which shows the
      // snapshot definition) keeps the settings-only panel.
      overview={runsMode ? undefined : workflowOverview}
    />
    </ConfigProvider>
  );

  // §6.12 dialog inputs: the definition node (parameters, label) and the
  // execution record (public ledger) of the same node name.
  const approvalDefinitionNode = approvalTarget
    ? workflowNodeByName(canvasWorkflow, approvalTarget.nodeName)
    : undefined;
  const approvalExecutionNode = approvalTarget && trackedExecution?.executionId === approvalTarget.executionId
    ? trackedExecution.nodes?.find((candidate) => candidate.name === approvalTarget.nodeName)
    : undefined;
  const approvalOpen = Boolean(
    approvalTarget && trackedExecution && approvalTarget.executionId === trackedExecution.executionId
  );

  const moreMenuButton = (
    // The Dropdown owns the popup root, so its component tokens (the menu's
    // block padding among them) are computed where the Dropdown renders. A
    // ConfigProvider inside popupRender would reach only the menu node and
    // leave those root-level variables at the header's dense step. The trigger
    // is the CSS-sized 32px icon button, so restoring the core step here
    // changes nothing about it.
    <ConfigProvider theme={coreControlHeightTheme}>
      <Dropdown
        classNames={{ root: "xflow-editor-more-menu" }}
        menu={{ items: moreMenuItems, onClick: handleMoreMenuClick }}
        placement="bottomRight"
        trigger={["click"]}
      >
        <Button
          aria-label="更多操作"
          className="xflow-editor-icon-button"
          icon={<MoreIcon />}
          title="更多操作"
          type="text"
        />
      </Dropdown>
    </ConfigProvider>
  );

  // §6.8 top bar: execution id + status + lineage + the status table's control
  // ops + 重跑…. The replay has no editing actions; the compact layout's ⋯ menu
  // stays for the view-level entries (布局 / 帮助) but 保存 / 运行 / 发布 are absent.
  const runsStatusMeta = selectedExecution ? workflowStatusMeta[selectedExecution.status] : undefined;
  const runsOps = runsStatusMeta
    ? runsStatusMeta.ops.filter((op): op is ExecutionControlAction => op !== "rerun" && (
      op === "cancel" ? capabilities?.execution !== false : capabilities?.executionControl !== false
    ))
    : [];
  const runsCanRerun = Boolean(
    selectedExecution &&
      runsStatusMeta?.ops.includes("rerun") &&
      capabilities?.executionRerun !== false &&
      onRerun
  );
  const runsLineage = selectedExecution?.parentExecutionId
    ? selectedExecution.rerunFrom
      ? `重跑自 ${selectedExecution.parentExecutionId} · 起点 ${selectedExecution.rerunFrom}`
      : selectedExecution.parentNode
        ? `子流程 · 父执行 ${selectedExecution.parentExecutionId}`
        : undefined
    : undefined;
  // §6.8 status bar counts, derived from this execution's node records so a
  // status can only appear once and every count names a real node.
  const runsCounts = React.useMemo(() => {
    const counts: Partial<Record<string, number>> = {};
    for (const node of selectedExecution?.nodes ?? []) {
      counts[node.status] = (counts[node.status] ?? 0) + 1;
    }
    return (Object.keys(nodeStatusMeta) as (keyof typeof nodeStatusMeta)[])
      .filter((status) => counts[status])
      .map((status) => `${counts[status]} ${nodeStatusMeta[status].label}`)
      .join(" · ");
  }, [selectedExecution?.nodes]);
  // EL-11 run header: the three counts the replay's status bar already derives,
  // plus the run's wall clock and the tracing link the diagnostics dock uses.
  const replayCounts = React.useMemo(() => {
    const counts = { failed: 0, skipped: 0, success: 0 };
    for (const node of selectedExecution?.nodes ?? []) {
      if (node.status === "success" || node.status === "failed" || node.status === "skipped") {
        counts[node.status] += 1;
      }
    }
    return counts;
  }, [selectedExecution?.nodes]);
  const replayDuration = selectedExecution ? executionDuration(selectedExecution) : undefined;
  const replayTraceId = executionSnapshotRuntime?.traceId;
  const replayTraceUrl = replayTraceId && traceHref ? traceHref(replayTraceId) : undefined;
  const rerunExecution = rerunTarget === undefined
    ? undefined
    : [selectedExecution, execution].find((candidate) => candidate?.executionId === rerunTarget.executionId);
  const runsToolbar = (
    <div className="xflow-editor-runmeta" aria-label="当前执行">
      {selectedExecution ? (
        <>
          <span
            className="xflow-editor-chip"
            data-status={selectedExecution.status}
            data-tone={runsStatusMeta?.tone}
            role="status"
          >
            <span aria-hidden="true" className="xflow-editor-chip__icon">
              {runsStatusMeta ? statusGlyph[runsStatusMeta.icon] : null}
            </span>
            <span>{runsStatusMeta?.label}</span>
          </span>
          {runsLineage ? (
            selectedExecution?.rerunFrom && selectedExecution.parentExecutionId && onSelectExecution ? (
              // §6.8: the rerun lineage jumps to the source execution it names.
              // A subflow's parent belongs to another workflow's record, so it
              // stays a plain label here.
              <button
                className="xflow-editor-runmeta__lineage xflow-editor-runmeta__lineage-link"
                title={`查看来源执行 ${selectedExecution.parentExecutionId}`}
                type="button"
                onClick={() => onSelectExecution(selectedExecution.parentExecutionId!)}
              >
                {runsLineage}
              </button>
            ) : (
              <span className="xflow-editor-runmeta__lineage" title={runsLineage}>
                {runsLineage}
              </span>
            )
          ) : null}
          <Divider className="xflow-editor-sep" orientation="vertical" />
          {runsOps.map((op) =>
            op === "cancel" ? (
              <Popconfirm
                key={op}
                cancelButtonProps={{ style: CONFIRM_BUTTON_STYLE }}
                cancelText="返回"
                classNames={{ root: "xflow-editor-confirm" }}
                description="在途节点提交后停止，已完成的结果保留。"
                disabled={!onExecutionAction}
                getPopupContainer={() => editorRootRef.current ?? document.body}
                okButtonProps={{ danger: true, style: CONFIRM_BUTTON_STYLE }}
                okText="取消执行"
                onConfirm={() => void runExecutionAction(selectedExecution.executionId, "cancel")}
                title={`取消执行 ${selectedExecution.executionId}？`}
              >
                <Button className="xflow-editor-run-action" danger disabled={!onExecutionAction}>
                  {executionOpLabel[op]}
                </Button>
              </Popconfirm>
            ) : (
              <Button
                className="xflow-editor-run-action"
                disabled={!onExecutionAction}
                key={op}
                onClick={() => void runExecutionAction(selectedExecution.executionId, op)}
              >
                {executionOpLabel[op]}
              </Button>
            )
          )}
          {runsCanRerun ? (
            <Button
              className="xflow-editor-rerun-button"
              icon={<SkipIcon />}
              type="primary"
              onClick={() => openRerun(selectedExecution.executionId)}
            >
              重跑…
            </Button>
          ) : null}
        </>
      ) : (
        <span className="xflow-editor-runmeta__empty">未选择执行</span>
      )}
      {compactToolbar ? moreMenuButton : null}
    </div>
  );

  const sectionPendingDeleteTitle = editorSections.find((section) => section.id === sectionPendingDelete)?.title;

  // The preview's Delete / Backspace listener is on the window but acts only on
  // keys aimed at its own canvas (or at the body, once the pointer last touched
  // it), so anything that floats over the workbench must still withdraw its
  // callback: focus left on the body behind a dialog would otherwise delete the
  // node. The outline tree has its own callback, gated by the same flag. One flag for every modal (and the canvas menu, which already
  // owns the keyboard), so a new surface only has to join it.
  const canvasDialogOpen = Boolean(
    shortcutsOpen
      || nodeSearchOpen
      || sectionPendingDelete !== undefined
      || publishOpen
      || rerunTarget !== undefined
      || approvalOpen
      || contextMenu
  );

  return (
    <ConfigProvider
      // Standalone (outside the admin shell) there is no locale pack above the
      // editor, so antd's built-in copy (empty states, pagination) would be English.
      locale={zhCN}
      // AntD splits a two-character label into "发 布"; the baseline draws it
      // tight, and the space is a rendering rule, so it is off for the whole
      // editor instead of patched per button.
      button={{ autoInsertSpace: false }}
      // rc-dialog / rc-drawer hardcode the close button's aria-label as
      // "Close"; the editor has no locale pack, so name it per kind here.
      drawer={{ closable: { "aria-label": "关闭" } }}
      modal={{ closable: { "aria-label": "关闭" } }}
      getPopupContainer={(trigger) => {
        // Inside a compact drawer, popups must live in the drawer: its focus
        // trap pulls focus back from anything outside and closes the popup.
        const container = trigger?.closest(".xflow-editor-compact-drawer__section") ?? trigger?.closest(".xflow-editor");
        return container instanceof HTMLElement ? container : document.body;
      }}
      theme={editorThemeConfig}
    >
      <section
        className={`xflow-editor ${className ?? ""}`}
        aria-label={`${title} 编辑器`}
        ref={editorRootRef}
        data-appearance={activeAppearance}
        data-canvas-tool={canvasTool}
        data-layout={layout}
        data-layout-policy={layoutPolicy}
        data-theme={resolvedAppearance}
        data-view-mode={viewMode}
        // §6.0: the docked columns read these two variables; everything else
        // (rail 60, the left column's rail+content sum) stays stylesheet-owned.
        style={
          {
            "--xflow-editor-panel-left-content-width": `${panelWidths.left}px`,
            "--xflow-editor-panel-right-width": `${panelWidths.right}px`
          } as React.CSSProperties
        }
      >
      <ConfigProvider theme={editorDensityTheme}>
      <header
        className="xflow-editor-toolbar"
        data-fold={toolbarFold}
        ref={toolbarRef}
        role="toolbar"
        aria-label="编辑器工具栏"
      >
        <div className="xflow-editor-toolbar-left">
          {onBack ? (
            <Tooltip classNames={editorTooltipClassNames} title="返回工作流列表">
              <Button
                aria-label="返回工作流列表"
                className="xflow-editor-logo-button"
                type="text"
                onClick={onBack}
              >
                X
              </Button>
            </Tooltip>
          ) : null}
          <div className="xflow-editor-title-block">
            <div className="xflow-editor-title">
              <strong title={titleTooltip}>{title}</strong>
              {draftWorkflow.spec && toolbarFold < 2 ? (
                <span className="xflow-editor-chip xflow-editor-spec-chip" data-tone="neutral">
                  spec {draftWorkflow.spec}
                </span>
              ) : null}
          {runsMode ? (
            <span className="xflow-editor-chip xflow-editor-title-chip" data-tone="neutral">
              <span aria-hidden="true" className="xflow-editor-chip__icon">
                <ClockIcon />
              </span>
              <span>
                运行版本{" "}
                {selectedExecution?.workflowVersion
                  ? versionLabel(selectedExecution.workflowVersion)
                  : "-"}
              </span>
            </span>
          ) : (
            <>
              {versionChipView ? (
                onLoadVersions ? (
                  <Popover
                    classNames={{
                      container: "xflow-editor-version-popover__container",
                      root: "xflow-editor-version-popover",
                      content: "xflow-editor-version-popover__content"
                    }}
                    content={
                      <ConfigProvider theme={coreControlHeightTheme}>
                        <VersionHistory
                          blocked={blockedVersions}
                          error={versionsState.error}
                          loading={versionsState.loading}
                          rollingBackVersion={rollingBackVersion}
                          versions={versionsState.data}
                          onReload={() => setVersionLoadNonce((nonce) => nonce + 1)}
                          onRollback={onRollback && canWriteWorkflow ? (version) => void rollbackToVersion(version) : undefined}
                          onViewVersion={onViewVersion ? viewVersion : undefined}
                        />
                      </ConfigProvider>
                    }
                    open={versionsOpen}
                    placement="bottomLeft"
                    trigger="click"
                    onOpenChange={setVersionsOpen}
                  >
                    <button
                      aria-label="版本历史"
                      className="xflow-editor-chip xflow-editor-chip--action xflow-editor-title-chip xflow-editor-version-chip"
                      data-tone={versionChipView.tone}
                      type="button"
                    >
                      <span>{versionChipView.label}</span>
                      <DownIcon className="xflow-editor-version-chip__caret" />
                    </button>
                  </Popover>
                ) : (
                  <span
                    className="xflow-editor-chip xflow-editor-title-chip xflow-editor-version-chip"
                    data-tone={versionChipView.tone}
                  >
                    <span>{versionChipView.label}</span>
                  </span>
                )
              ) : null}
              {draftChipView ? (
                <span
                  className="xflow-editor-chip xflow-editor-title-chip xflow-editor-draft-chip"
                  data-tone={draftChipView.tone}
                >
                  <span aria-hidden="true" className="xflow-editor-chip__icon">
                    <WarnIcon />
                  </span>
                  <span>{draftChipView.label}</span>
                </span>
              ) : null}
            </>
          )}
            </div>
            {toolbarFold < 2 && subtitle ? (
              <p className="xflow-editor-subtitle">{subtitle}</p>
            ) : null}
          </div>
        </div>
        {editMode ? (
          // §6.3: the canvas tools sit exactly in the middle track; a read-only
          // or replaying bar draws no tools at all.
          <div className="xflow-editor-canvas-tools" role="toolbar" aria-label="画布工具">
            <Tooltip classNames={editorTooltipClassNames} title="撤销（⌘ / Ctrl + Z）">
              <span>
                <Button
                  aria-label="撤销"
                  className="xflow-editor-icon-button"
                  disabled={history.undo.length === 0}
                  icon={<UndoIcon />}
                  type="text"
                  onClick={undoWorkflow}
                />
              </span>
            </Tooltip>
            <Tooltip classNames={editorTooltipClassNames} title="重做（⌘ / Ctrl + Shift + Z）">
              <span>
                <Button
                  aria-label="重做"
                  className="xflow-editor-icon-button"
                  disabled={history.redo.length === 0}
                  icon={<RedoIcon />}
                  type="text"
                  onClick={redoWorkflow}
                />
              </span>
            </Tooltip>
            {toolbarFold < 3 ? (
              <>
            <Divider className="xflow-editor-sep" orientation="vertical" />
            <Tooltip classNames={editorTooltipClassNames} title="选择工具（V）">
              <span>
                <Button
                  aria-label="选择"
                  aria-pressed={canvasTool === "select"}
                  className="xflow-editor-icon-button"
                  icon={<CursorIcon />}
                  type="text"
                  onClick={() => setCanvasTool("select")}
                />
              </span>
            </Tooltip>
            <Tooltip classNames={editorTooltipClassNames} title="连线工具（L）">
              <span>
                <Button
                  aria-label="连线"
                  aria-pressed={canvasTool === "connect"}
                  className="xflow-editor-icon-button"
                  icon={<ConnectIcon />}
                  type="text"
                  onClick={() => setCanvasTool("connect")}
                />
              </span>
            </Tooltip>
            <Tooltip classNames={editorTooltipClassNames} title="添加节点（A）">
              <span>
                <Button
                  aria-label="添加节点"
                  className="xflow-editor-icon-button"
                  icon={<PlusIcon />}
                  type="text"
                  onClick={openNodeLibrary}
                />
              </span>
            </Tooltip>
            <Tooltip classNames={editorTooltipClassNames} title="适应视图">
              <span>
                <Button
                  aria-label="适应视图"
                  className="xflow-editor-icon-button"
                  icon={<FitIcon />}
                  type="text"
                  onClick={fitCanvasView}
                />
              </span>
            </Tooltip>
            {onRunNode ? (
              <>
                <Divider className="xflow-editor-sep" orientation="vertical" />
                <Tooltip
                  classNames={editorTooltipClassNames}
                  title={selectedKey ? "运行到选中节点" : "先选中一个节点"}
                >
                  <span>
                    <Button
                      aria-label="测试此节点"
                      className="xflow-editor-icon-button"
                      disabled={!selectedKey || running}
                      icon={<SkipIcon />}
                      type="text"
                      onClick={() => {
                        if (selectedKey) void runNode(selectedKey, "to");
                      }}
                    />
                  </span>
                </Tooltip>
                {/* Baseline truth: 测试此节点 and 运行 sit in their own
                    segments, so the run key reads apart from the partial run. */}
              </>
            ) : null}
            {/* The divider before 运行 belongs to the expanded bar, not to
                onRunNode: without 测试此节点 the four tools still need it.
                A host without onRun draws no run key, so the tools then end
                at 适应视图 with no trailing rule. */}
            {onRun ? <Divider className="xflow-editor-sep" orientation="vertical" /> : null}
              </>
            ) : null}
            {onRun ? (
            <Tooltip classNames={editorTooltipClassNames} title="运行工作流（⌘ / Ctrl + Enter）">
              <span>
                <Button
                  aria-label="运行工作流"
                  className="xflow-editor-run-button"
                  disabled={running}
                  icon={<PlayIcon />}
                  loading={running}
                  size="small"
                  type="primary"
                  onClick={() => void runWorkflow()}
                >
                  运行
                </Button>
              </span>
            </Tooltip>
            ) : null}
          </div>
        ) : null}
        <div className="xflow-editor-toolbar-right">
          {canViewExecutions ? (
            <Segmented
              aria-label="视图模式"
              classNames={{
                icon: "xflow-editor-mode-segmented__icon",
                item: "xflow-editor-mode-segmented__item",
                label: "xflow-editor-mode-segmented__label",
                root: "xflow-editor-mode-segmented__root"
              }}
              rootClassName="xflow-editor-mode-segmented"
              value={viewMode}
              options={[
                {
                  // Fold 4 (§6.3): icon-only, name and shortcut live in the
                  // tooltip; the visually hidden text keeps the radio's
                  // accessible name so name queries keep working.
                  label:
                    toolbarFold >= 4 ? <span className="xflow-editor-sr-only">编辑</span> : "编辑",
                  value: "edit",
                  icon: <EditIcon />,
                  ...(toolbarFold >= 4 ? { tooltip: "编辑" } : {})
                },
                {
                  label:
                    toolbarFold >= 4 ? <span className="xflow-editor-sr-only">运行记录</span> : "运行记录",
                  value: "runs",
                  icon: <HistoryIcon />,
                  ...(toolbarFold >= 4 ? { tooltip: "运行记录" } : {})
                }
              ]}
              onChange={(nextView) => {
                if (nextView === "runs") enterRuns();
                else changeMode("edit");
              }}
            />
          ) : null}
          {runsMode ? runsToolbar : (
            <>
              {toolbarFold < 1 ? (
                <>
          <Tooltip classNames={editorTooltipClassNames} title="校验当前工作流">
            <Button
              aria-label="校验"
              className="xflow-editor-validate-button"
              icon={<ShieldIcon />}
              type="text"
              onClick={validateCurrentWorkflow}
            >
              校验
            </Button>
          </Tooltip>
          <Popover
            classNames={{
              container: "xflow-editor-theme-popover__container",
              root: "xflow-editor-theme-popover",
              content: "xflow-editor-theme-popover__content",
              title: "xflow-editor-theme-popover__title"
            }}
            content={
              <ConfigProvider theme={coreControlHeightTheme}>
                <ThemeSettings
                  appearance={activeAppearance}
                  layoutPolicy={layoutPolicy}
                  onAppearanceChange={changeAppearance}
                  onLayoutPolicyChange={setLayoutPolicy}
                />
              </ConfigProvider>
            }
            placement="bottomRight"
            title="主题设置"
            trigger="click"
          >
            <Button
              aria-label="主题设置"
              className="xflow-editor-icon-button xflow-editor-theme-trigger"
              icon={<ThemeContrastIcon />}
              type="text"
            />
          </Popover>
                </>
              ) : null}
              {moreMenuButton}
              {/* The rule opens the save/publish group; with neither wired the
                  group does not exist, so the rule does not either. */}
              {editMode && (onSave || onPublish) ? (
                <Divider className="xflow-editor-sep" orientation="vertical" />
              ) : null}
            </>
          )}
          {/* §6.5.1 / §6.8 / §6.10: a read-only viewer and the run-record replay
              both drop the editing actions instead of showing disabled copies. */}
          {editMode ? (
            <>
            {onSave ? (
            <Tooltip
              classNames={editorTooltipClassNames}
              title={
                // F14: fold 4 trades the keycap for a short suffix. The default
                // copy already names the shortcut, so only the shortcut-free
                // states take the suffix; comparing against the constant (not
                // the text shape) keeps the two from drifting apart.
                toolbarFold >= 4 && saveTooltip !== DEFAULT_SAVE_TOOLTIP
                  ? `${saveTooltip}（⌘S）`
                  : saveTooltip
              }
            >
              <span>
                <Button
                  aria-label="保存"
                  className="xflow-editor-save-button"
                  data-blocked={saveBlocked || undefined}
                  disabled={saveClean}
                  // §6.3: the save key always carries the SaveIcon like the
                  // publish key carries UploadIcon; errors add the count badge.
                  icon={<SaveIcon />}
                  loading={saving}
                  onClick={() => void saveWorkflow()}
                >
                  保存
                  {/* Fold 4 (§6.3): the ⌘S keycap is the first thing to go; the
                      shortcut stays in the tooltip. */}
                  {toolbarFold < 4 ? <kbd className="xflow-editor-kbd">⌘S</kbd> : null}
                  {definitionErrorCount > 0 ? (
                    <span className="xflow-editor-save-issues" data-testid="save-issue-count">
                      {definitionErrorCount}
                    </span>
                  ) : null}
                </Button>
              </span>
            </Tooltip>
            ) : null}
            {onPublish ? (
            <Tooltip
              classNames={editorTooltipClassNames}
              title="发布新版本：归档当前线上版本，此后新触发的执行使用新版本"
            >
              <span>
                <Button
                  aria-label="发布"
                  className="xflow-editor-publish-button"
                  icon={<UploadIcon />}
                  onClick={openPublishDialog}
                >
                  发布
                </Button>
              </span>
            </Tooltip>
            ) : null}
            </>
          ) : null}
          <span aria-live="polite" className="xflow-editor-sr-only" role="status">
            <span>{operationStatus}</span>
            {hostNotices.map((notice) => <span key={notice}>{notice}</span>)}
          </span>
        </div>
      </header>
      </ConfigProvider>

      {/* An expanded drawer is drawn over this whole region, so it leaves the tab
          order and the accessibility tree until the drawer is restored (§6.5). */}
      <div
        className="xflow-editor-main"
        data-left-collapsed={desktopLeftCollapsed}
        data-panel-resizing={resizingPanel}
        data-right-collapsed={desktopRightCollapsed}
        inert={dock === "expanded"}
      >
        {layout === "a" ? (
          <div className="xflow-editor-left">
            <nav className="xflow-editor-rail xflow-editor-desktop-rail" aria-label="工作台导航">
              <RailKey
                icon={<GridIcon />}
                label="节点与大纲"
                pressed={!runsMode && !leftCollapsed && leftSection === "library"}
                text="节点"
                title="节点与大纲 ⌘B"
                onClick={() => {
                  // Coming back from the replay the column shows the execution
                  // list, so 节点 must expand it: "same section on screen" is
                  // not true even when the remembered edit section is 节点.
                  if (runsMode) {
                    changeMode("edit");
                    setLeftCollapsed(false);
                    setDesktopRailSection("library");
                    return;
                  }
                  selectLeftSection("library");
                }}
              />
              {canViewExecutions ? (
                <RailKey
                  icon={<HistoryIcon />}
                  label="执行记录"
                  pressed={runsMode}
                  text="执行"
                  onClick={enterRuns}
                />
              ) : null}
              <RailKey
                icon={<CodeIcon />}
                label="变量"
                pressed={!runsMode && !leftCollapsed && leftSection === "variables"}
                text="变量"
                onClick={() => {
                  if (runsMode) {
                    changeMode("edit");
                    setLeftCollapsed(false);
                    setDesktopRailSection("variables");
                    return;
                  }
                  selectLeftSection("variables");
                }}
              />
              <span className="xflow-editor-rail__spacer" />
              <RailKey
                icon={<HelpIcon />}
                label="快捷键与帮助"
                text="帮助"
                title="快捷键（?）"
                onClick={() => setShortcutsOpen(true)}
              />
            </nav>
            {desktopLeftCollapsed ? null : (
              <div className="xflow-editor-left__content" ref={leftPanelContentRef}>
                {/* The left column shares the editor density tier with the
                    inspector (§6.4, 2026-11-06): node library, outline,
                    variables and execution list all take the 28 / 22 step. */}
                <ConfigProvider theme={editorDensityTheme}>
                {runsMode ? (
                  <ExecutionListPanel
                    selectedId={selectedExecution?.executionId}
                    state={executionList}
                    onLoad={onLoadExecutions}
                    onSelect={onSelectExecution}
                  />
                ) : leftSection === "library" ? (
                  renderNodeZones(collapseLeftAction)
                ) : (
                  <VariablesPanel
                    headerAction={collapseLeftAction}
                    readOnly={!editMode}
                    workflow={draftWorkflow}
                    workflowJsonDrafts={workflowJsonDrafts}
                    onChangeWith={commitWorkflowWith}
                    onWorkflowJsonText={updateWorkflowJsonText}
                  />
                )}
                </ConfigProvider>
              </div>
            )}
            {/* §6.0: docked only; a collapsed left column has no edge to drag. */}
            {desktopLeftCollapsed ? null : (
              <PanelResizeHandle
                defaultValue={PANEL_WIDTH_LIMITS.left.defaultValue}
                label="调整节点面板宽度"
                max={leftPanelMax}
                min={PANEL_WIDTH_LIMITS.left.min}
                onChange={(next) => resizePanel("left", next)}
                onResizeEnd={() => setResizingPanel((current) => (current === "left" ? undefined : current))}
                onResizeStart={() => setResizingPanel("left")}
                side="left"
                value={panelWidths.left}
              />
            )}
          </div>
        ) : (
          <aside className="xflow-editor-rail xflow-editor-compact-rail xflow-editor-compact-rail--left" aria-label="紧凑导航">
            <RailKey
              icon={<GridIcon />}
              label="节点与大纲"
              pressed={!runsMode && compactDrawer === "left" && leftDrawerSection === "library"}
              text="节点"
              onClick={() => {
                if (runsMode) changeMode("edit");
                if (compactDrawer === "left" && leftDrawerSection === "library") {
                  setCompactDrawer(undefined);
                  return;
                }
                setLeftDrawerTab("library");
                openCompactDrawer("left");
              }}
            />
            {canViewExecutions ? (
              <RailKey
                icon={<HistoryIcon />}
                label="执行记录"
                pressed={runsMode}
                text="执行"
                onClick={enterRuns}
              />
            ) : null}
            <RailKey
              icon={<CodeIcon />}
              label="变量"
              pressed={!runsMode && compactDrawer === "left" && leftDrawerSection === "variables"}
              text="变量"
              onClick={() => {
                if (runsMode) changeMode("edit");
                if (compactDrawer === "left" && leftDrawerSection === "variables") {
                  setCompactDrawer(undefined);
                  return;
                }
                setLeftDrawerTab("variables");
                openCompactDrawer("left");
              }}
            />
            <span className="xflow-editor-rail__spacer" />
            {/* In layout "c" the inspector has no column; the rail opens it as an overlay. */}
            {layout === "c" ? (
              <RailKey
                icon={<SlidersIcon />}
                label="属性面板"
                pressed={compactDrawer === "right"}
                text="属性"
                onClick={() => setCompactDrawer((current) => (current === "right" ? undefined : "right"))}
              />
            ) : null}
            <RailKey
              icon={<HelpIcon />}
              label="快捷键与帮助"
              text="帮助"
              title="快捷键（?）"
              onClick={() => setShortcutsOpen(true)}
            />
          </aside>
        )}

        <section className="xflow-editor-canvas" aria-label="画布">
          {/* §6.3: the run state floats as a toast over the canvas's top centre
              (12px inside the ruler), not a toolbar row. The banner stack starts
              below the float row so the two never overlap. */}
          {!runsMode && execution ? (
            <div
              className="xflow-editor-run-toast"
              data-stacked={runBarStacked ? "true" : undefined}
              ref={runBarRowRef}
            >
              <RunBar
                capabilities={capabilities}
                dismissMs={runBarDismissMs}
                execution={execution}
                getPopupContainer={() => editorRootRef.current ?? document.body}
                onAction={onExecutionAction ? runExecutionAction : undefined}
                onRerun={onRerun ? (executionId) => openRerun(executionId) : undefined}
                onHandleApproval={firstApprovalNode ? handleRunBarApproval : undefined}
                onLocateNode={(name) => {
                  // The snapshot names nodes; the canvas keys them by id ?? name.
                  locateRuntimeNode(name);
                  onLocateNode?.(name);
                }}
                onOpenRunHistory={onOpenRunHistory}
              />
            </div>
          ) : null}
          {runsMode ? null : <BannerStack banners={banners} onFocusLost={focusCanvasFrame} />}
          {runsMode && selectedExecution ? (
            <div aria-label="本次运行" className="xflow-editor-replay-summary" role="region">
              <span
                className="xflow-editor-chip"
                data-status={selectedExecution.status}
                data-tone={runsStatusMeta?.tone}
              >
                <span aria-hidden="true" className="xflow-editor-chip__icon">
                  {runsStatusMeta ? statusGlyph[runsStatusMeta.icon] : null}
                </span>
                <span>{runsStatusMeta?.label}</span>
              </span>
              <span className="xflow-editor-replay-summary__meta">
                开始 {selectedExecution.createdAt ? executionClock(selectedExecution.createdAt) : "—"}
              </span>
              <span className="xflow-editor-replay-summary__meta">
                耗时 {replayDuration ?? (runsStatusMeta?.terminal ? "—" : "进行中")}
              </span>
              <span className="xflow-editor-replay-summary__counts">
                成功 {replayCounts.success} · 失败 {replayCounts.failed} · 跳过 {replayCounts.skipped}
              </span>
              <span className="xflow-editor-statusbar__spacer" />
              {replayTraceUrl ? (
                <a
                  className="xflow-editor-replay-summary__link"
                  href={replayTraceUrl}
                  rel="noreferrer"
                  target="_blank"
                >
                  查看 trace
                </a>
              ) : null}
              <Button size="small" onClick={() => changeMode("edit")}>返回编辑</Button>
            </div>
          ) : null}
          <div
            className="xflow-editor-preview-frame"
            ref={canvasFrameRef}
            tabIndex={-1}
            onDoubleClick={handleCanvasDoubleClick}
          >
            <XFlowPreview
              key={`${viewMode}-${canvasEpoch}`}
              workflow={canvasWorkflow}
              runtime={runsMode ? executionSnapshotRuntime : localRuntime}
              className="xflow-editor-preview"
              editable={editMode}
              interactionMode={runsMode ? "select" : canvasTool}
              // §6.2: the workbench opens with the minimap on (baseline #wb),
              // except on an empty canvas, where there is nothing to shrink and
              // EL-14 hides the empty thumbnail frame. The zoom bar's
              // 显示缩略图 key and ⇧M stay the local override.
              minimap={(canvasWorkflow.nodes ?? []).length > 0}
              // §6.2: rulers are on by default once there are nodes to measure;
              // an empty canvas has nothing to measure and keeps them off. The
              // zoom bar's ⇧R stays the local toggle with per-mount memory.
              ruler={(canvasWorkflow.nodes ?? []).length > 0}
              // "" rather than undefined: an empty editor selection must not
              // fall back to the preview's own uncontrolled selection.
              selectedNodeId={selectedKey ?? ""}
              // The full selection set; `selectedNodeId` above stays the primary
              // the Inspector follows. Both come from one state object.
              selectedNodeIds={selectedKeys}
              onSelectNode={setSelectedKey}
              onSelectionChange={applyCanvasSelection}
              onPaneClick={clearSelection}
              onNodePositionsChange={runsMode ? undefined : updateNodePositions}
              onConnect={runsMode ? undefined : addCanvasConnection}
              onDeleteConnection={runsMode ? undefined : removeCanvasConnection}
              // The preview's window Delete / Backspace listener acts only on keys
              // aimed at the canvas or the body: with the workbench inert behind an
              // expanded drawer, or covered by a dialog or the canvas menu, it must
              // not delete a node. One call for the whole
              // selection, so it lands as one undo step.
              onDeleteNodes={runsMode || dock === "expanded" || canvasDialogOpen ? undefined : deleteNodesByKeys}
              onDropNode={runsMode ? undefined : dropNode}
              danglingPorts={runsMode ? undefined : canvasDanglingPorts}
              // A remount takes `defaultViewport`; the way back reuses the
              // viewport captured from the edit canvas before entering the replay.
              defaultViewport={runsMode ? undefined : restoreViewport ?? defaultViewport}
              onViewportChange={runsMode ? undefined : handleViewportChange}
              // §6.2 / EL-11: section boxes are visual annotations of this
              // workflow; a replay draws them read-only over the snapshot so the
              // run keeps the same landmarks as the edit canvas.
              sections={editorSections}
              onSectionTitleChange={editMode ? renameSection : undefined}
              onSectionDelete={editMode ? requestSectionDelete : undefined}
              onSectionGeometryChange={editMode ? updateSectionGeometry : undefined}
              nodeNotes={approvalNotes}
              nodeCategories={nodeCategories}
              nodeTypeLabels={nodeTypeLabels}
              nodeIcon={canvasNodeIcon}
              nodeSummaries={canvasNodeSummaries}
              nodeMetaNotes={runsMode ? replayMetaNotes : undefined}
              // CP-01: a replay is a past run, so the current draft's form
              // findings would be a statement about a different document.
              nodeIssues={runsMode ? undefined : previewNodeIssues}
              onLocateParameter={runsMode ? undefined : locateSummaryField}
              // §6.12: a suspended approval card is the dialog's entry in both
              // modes. The replay is read-only for the graph, not for decisions.
              onNodeAction={!firstApprovalNode ? undefined : handlePreviewNodeAction}
              // Preview mode keeps the browser's own menu: the editor has
              // nothing to offer there.
              onNodeContextMenu={editMode ? openNodeContextMenu : undefined}
              onPaneContextMenu={editMode ? openPaneContextMenu : undefined}
              onReady={handlePreviewReady}
              // §6.2 / §7: the read-only canvas offers neither adding nor laying out.
              onAutoLayout={editMode ? autoLayoutWorkflow : undefined}
              canvasFloat={runsMode ? (
                <div className="xflow-editor-canvas-mode" data-replay="true" role="status">
                  <EyeIcon />
                  <strong>只读回放</strong>
                  <span>· 节点不可拖动、不可连线</span>
                </div>
              ) : editMode ? (
                <Tooltip classNames={editorTooltipClassNames} title="添加节点 (A)">
                  <Button
                    aria-label="添加节点 (A)"
                    className="xflow-editor-canvas-add"
                    icon={<PlusIcon />}
                    size="small"
                    type="text"
                    onClick={openNodeLibrary}
                  >
                    添加节点
                  </Button>
                </Tooltip>
              ) : readOnly ? undefined : (
                // The 只读 banner already says it; the preview notice would repeat it.
                <div className="xflow-editor-canvas-mode" role="status">
                  <EyeIcon />
                  <strong>预览模式</strong>
                  <span>画布为只读；切换到编辑模式后才能修改工作流</span>
                </div>
              )}
              canvasFloatEndCompact
              canvasFloatEnd={desktopRightCollapsed ? (
                <Tooltip classNames={editorTooltipClassNames} title="展开属性面板 ⌥⌘B">
                  <Button
                    aria-label="展开属性面板"
                    className="xflow-editor-canvas-reopen"
                    icon={<SideRightIcon />}
                    size="small"
                    type="text"
                    onClick={() => setRightCollapsed(false)}
                  >
                    {selectedNode ? `属性 · ${nodeLabel(selectedNode, selectedIndex)}` : "属性"}
                  </Button>
                </Tooltip>
              ) : undefined}
              emptyState={runsMode ? (
                <div className="xflow-editor-replay-empty">
                  <h2 className="xflow-editor-empty-canvas__title">从左侧选择一条执行</h2>
                  <p className="xflow-editor-empty-canvas__text">选中后在这里回放当次运行的画布与节点状态。</p>
                </div>
              ) : (
                <EmptyCanvasCard
                  editable={editMode}
                  onPickTemplate={pickStarterTemplate}
                  onPickTrigger={openNodeLibrary}
                />
              )}
            />
          </div>
        </section>

        {layout !== "c" ? (
          <aside className="xflow-editor-right" ref={rightPanelRef}>
            {/* §6.0: the edge is the inspector's left border, docked only. */}
            {desktopRightCollapsed ? null : (
              <PanelResizeHandle
                defaultValue={PANEL_WIDTH_LIMITS.right.defaultValue}
                label="调整属性面板宽度"
                max={rightPanelMax}
                min={PANEL_WIDTH_LIMITS.right.min}
                onChange={(next) => resizePanel("right", next)}
                onResizeEnd={() => setResizingPanel((current) => (current === "right" ? undefined : current))}
                onResizeStart={() => setResizingPanel("right")}
                side="right"
                value={panelWidths.right}
              />
            )}
            {desktopRightCollapsed ? null : editMode || runsMode ? (
              inspectorElement
            ) : (
              previewInspectorElement
            )}
          </aside>
        ) : null}

        {/* Inside the workbench body, so it starts under the top bar and ends above the status bar (baseline). */}
        {layout !== "a" ? (
          <Drawer
            destroyOnHidden
            focusable={{ trap: true, focusTriggerAfterClose: true }}
            afterOpenChange={(open) => {
              if (open && leftDrawerTab === "library" && editMode) {
                focusNodeLibrarySearchControl();
              }
            }}
            getContainer={false}
            keyboard
            mask={false}
            // No visible title (the panel's own title bar names it), but the dialog
            // still needs an accessible name.
            aria-label={leftDrawerSection === "library" ? "节点与大纲" : leftDrawerSection === "executions" ? "执行列表" : "变量"}
            open={compactDrawer === "left"}
            placement="left"
            classNames={editorCompactDrawerClassNamesStart}
            rootClassName="xflow-editor-compact-drawer"
            closable={false}
            rootStyle={{ left: 60, position: "absolute" }}
            // §6.0: the compact drawer keeps the default content width (it has
            // no resize handle), so a library card is the same size in the
            // drawer and at the docked default.
            size={PANEL_WIDTH_LIMITS.left.defaultValue}
            onClose={() => setCompactDrawer(undefined)}
          >
            {/* The drawer carries the same density tier as the docked column. */}
            <ConfigProvider theme={editorDensityTheme}>
            {leftDrawerSection === "executions" ? (
              <ExecutionListPanel
                selectedId={selectedExecution?.executionId}
                state={executionList}
                onLoad={onLoadExecutions}
                onSelect={onSelectExecution ? selectExecutionFromDrawer : undefined}
              />
            ) : leftDrawerSection === "library" ? (
              renderNodeZones(undefined)
            ) : (
              <VariablesPanel
                readOnly={!editMode}
                workflow={draftWorkflow}
                workflowJsonDrafts={workflowJsonDrafts}
                onChangeWith={commitWorkflowWith}
                onWorkflowJsonText={updateWorkflowJsonText}
              />
            )}
            </ConfigProvider>
          </Drawer>
        ) : null}

        {/* Inside the workbench body like the left drawer, so it also starts under the top bar. */}
        {layout === "c" ? (
          <Drawer
            destroyOnHidden
            focusable={{ trap: true, focusTriggerAfterClose: true }}
            getContainer={false}
            keyboard
            mask={false}
            aria-label="属性"
            open={compactDrawer === "right"}
            placement="right"
            classNames={editorCompactDrawerClassNamesEnd}
            rootClassName="xflow-editor-compact-drawer"
            rootStyle={{ position: "absolute" }}
            closable={false}
            // §6.0: the compact drawer keeps the default width; no handle.
            size={PANEL_WIDTH_LIMITS.right.defaultValue}
            onClose={() => setCompactDrawer(undefined)}
          >
            {editMode || runsMode ? (
              inspectorElement
            ) : (
              previewInspectorElement
            )}
          </Drawer>
        ) : null}
      </div>

      <CanvasContextMenu
        items={contextMenu?.kind === "pane" ? paneContextMenuItems : nodeContextMenuItems}
        request={contextMenu}
        onClose={closeContextMenu}
        onSelect={handleContextMenuSelect}
      />
      {runsMode ? (
        <div aria-label="执行状态栏" className="xflow-editor-runs-statusbar" role="group">
          <span className="xflow-editor-runs-statusbar__item">
            执行{" "}
            <span className="xflow-editor-runs-statusbar__id">
              {selectedExecution?.executionId ?? "未选择"}
            </span>
          </span>
          {selectedExecution ? (
            <>
              <span aria-hidden="true" className="xflow-editor-statusbar__sep" />
              <span className="xflow-editor-runs-statusbar__item" data-tone="faint">
                创建 {selectedExecution.createdAt ? executionClock(selectedExecution.createdAt) : "—"}
                {" · "}更新 {selectedExecution.updatedAt ? executionClock(selectedExecution.updatedAt) : "—"}
              </span>
            </>
          ) : null}
          <span className="xflow-editor-statusbar__spacer" />
          {selectedExecution ? (
            <span className="xflow-editor-runs-statusbar__item">
              {(selectedExecution.nodes ?? []).length} 节点{runsCounts ? ` · ${runsCounts}` : ""}
            </span>
          ) : null}
          <span className="xflow-editor-runs-statusbar__item" data-tone="faint">
            {executionDefinitionStale ? "无法确认该次运行的定义，回放使用当前定义" : "只读回放 · 定义为当次运行版本"}
          </span>
        </div>
      ) : (
        <DiagnosticsDock
          workflow={draftWorkflow}
          runtime={localRuntime}
          diagnostics={diagnostics}
          errorCount={definitionErrorCount}
          blockedDraftNodes={operationError ? blockedDraftNodes : undefined}
          nodeCategories={nodeCategories}
          latestExecution={execution}
          onRevealJson={revealParameterJson}
          onLocateField={locateParameterField}
          operationError={operationError}
          selectedNode={selectedNode}
          selectedNodeName={selectedName}
          traceHref={traceHref}
          unsavedCount={unsavedChanges}
          versionLabel={versionChip.label}
          controllerRef={dockControllerRef}
          dock={dock}
          onDockChange={setDock}
          onLocateNode={locateDiagnosticNode}
        />
      )}
      <Modal
        centered={false}
        className="xflow-editor-locate"
        classNames={{
          body: "xflow-editor-locate__body",
          container: "xflow-editor-locate__content",
          header: "xflow-editor-locate__header"
        }}
        footer={null}
        focusable={{ focusTriggerAfterClose: false }}
        getContainer={() => editorRootRef.current ?? document.body}
        open={nodeSearchOpen}
        style={{ top: 64 }}
        title="定位节点"
        width={480}
        afterOpenChange={(open) => {
          if (open) nodeSearchRef.current?.focus();
        }}
        onCancel={closeNodeSearch}
      >
        <NodeSearch
          key={nodeSearchNonce}
          nodes={nodeSearchOptions}
          ref={nodeSearchRef}
          onSelect={(key) => {
            locateNode(key);
            closeNodeSearch();
          }}
        />
      </Modal>
      <Modal
        cancelText="取消"
        centered
        getContainer={() => editorRootRef.current ?? document.body}
        okButtonProps={{ danger: true }}
        okText="删除"
        open={sectionPendingDelete !== undefined}
        title={`删除分区${sectionPendingDeleteTitle ? `「${sectionPendingDeleteTitle}」` : ""}？`}
        onCancel={() => setSectionPendingDelete(undefined)}
        onOk={confirmSectionDelete}
      >
        只移除分区框，分区内的节点保持原样。分区编辑不进入撤销历史，因此需要确认。
      </Modal>
      <PublishDialog
        changes={changes}
        error={publishError}
        errorCount={publishDiagnostics.errors}
        getContainer={() => editorRootRef.current ?? document.body}
        onlineHash={onlineVersionRow?.definitionHash}
        onlineVersion={onlineVersion}
        open={publishOpen}
        publishing={publishing}
        suggestedVersion={suggestedVersion}
        usedVersions={usedVersions}
        version={publishVersion}
        versionsError={versionsState.error}
        warningCount={publishDiagnostics.warnings}
        workflow={draftWorkflow}
        onCancel={() => setPublishOpen(false)}
        onPublish={() => void publishWorkflow()}
        onReloadVersions={() => setVersionLoadNonce((nonce) => nonce + 1)}
        onVersionChange={(next) => {
          setPublishVersion(next);
          setPublishError(undefined);
        }}
      />
      <ShortcutsHelp open={shortcutsOpen} onClose={() => setShortcutsOpen(false)} />
      {/* Keyed remount: closing or retargeting discards the previous node's
          pending signal, choice and comment instead of carrying them across. */}
      <ApprovalDialog
        capabilities={capabilities}
        currentUserSubject={currentUserSubject}
        executionId={approvalTarget?.executionId ?? ""}
        executionNode={approvalExecutionNode}
        executionStatus={trackedExecution?.status ?? "running"}
        getContainer={() => editorRootRef.current ?? document.body}
        key={`${approvalTarget?.executionId ?? ""}:${approvalTarget?.nodeName ?? ""}`}
        node={approvalDefinitionNode}
        open={approvalOpen}
        onClose={() => setApprovalTarget(undefined)}
        onRevokeSignal={onRevokeSignal}
        onSignal={onSignal}
      />
      {/* Run parameters: a workflow that declares `params` is started from here.
          The values stay in the dialog until the host's run resolves. */}
      <RunParamsDialog
        getContainer={() => editorRootRef.current ?? document.body}
        request={runParamsRequest}
        submitting={running && runParamsRequest !== undefined}
        workflowName={draftWorkflow.name}
        onCancel={() => setRunParamsRequest(undefined)}
        onEdit={() => setRunParamsRequest((current) => (current?.error ? { ...current, error: undefined } : current))}
        onSubmit={(options) => void submitRunParams(options)}
      />
      {/* §6.9 rerun dialog, opened from the run bar, the 运行 tab footer and the
          run-record top bar. The host owns the API call and the new execution. */}
      <RerunDialog
        execution={rerunExecution}
        getContainer={() => editorRootRef.current ?? document.body}
        initialNode={rerunTarget?.node}
        open={rerunTarget !== undefined}
        onCancel={() => setRerunTarget(undefined)}
        onSubmit={onRerun}
      />
      </section>
    </ConfigProvider>
  );
}

export { XFlowPreview };
