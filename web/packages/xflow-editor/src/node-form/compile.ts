// compileNodeForm (Doc C, deliverable C1): NodeFormSchema → composer/v1 Spec.
//
// Pure TypeScript, no React. The output binds JSON Pointers from the
// WorkflowNode root, so the host mounts it as <Composer value={node}>.
// Component names and props are the contract in ./components.ts; host check
// types are in ./checks.ts and must be registered by the host.

import type { CheckDef, ComposerSpec, Cond, ElementDef } from "@xflow/composer/core";
import {
  EXPRESSION_LITERAL_SLOT,
  NODE_FORM_COMPONENT_TYPES,
  type Expr,
  type NodeFormComponentType,
  type NoticeCode,
  type OptionItem,
  type PortItem,
  type ShapeExpectation
} from "./components";
import {
  COMMON_WIDGET_DURATION_MS,
  COMMON_WIDGET_DURATION_NS,
  COMMON_WIDGET_NODE_NAME,
  commonSchema
} from "./commonSchema";
import { deriveExpressionMode } from "./expressionMode";
import type {
  Condition,
  EnumOption,
  ExpressionModeName,
  FieldRule,
  FieldType,
  NodeFormField,
  NodeFormItem,
  NodeFormSchema
} from "./schema";

export interface CompileNodeFormOptions {
  /** Common fields placed before the type schema (Doc C §4.2). Defaults to `commonSchema`; `null` omits them. */
  common?: NodeFormSchema | null;
  /** The node's current `parameters`, used only to count undeclared keys (Doc C §3.2). */
  parameters?: unknown;
  /** The node has `template`, or the workflow has `node_templates` (Doc C §5.3). */
  hasTemplate?: boolean;
  /**
   * Component types the host registry provides. Defaults to every type in
   * components.ts. A widget whose component is missing degrades (Doc C §3.2).
   */
  registeredTypes?: Iterable<string>;
  /**
   * Which part of the form to emit (§6.1). Every path lands in exactly one
   * section, so one writer per path holds across independently mounted forms:
   * - "identity": only the common identity group (/name).
   * - "parameters": the notices and the type schema's groups, plus its root
   *   checks; no common field.
   * - "settings": only the common execution group.
   * - "notes": only the common notes group.
   * - "all": everything, ordered identity → notices/type → execution → notes.
   * Defaults to "all".
   */
  section?: NodeFormSection;
}

export type NodeFormSection = "all" | "parameters" | "settings" | "identity" | "notes";

/** Common-schema groups each explicit section renders (identity leads "all"). */
const SECTION_GROUPS: Readonly<Record<"identity" | "settings" | "notes", ReadonlySet<string>>> = {
  identity: new Set(["identity"]),
  settings: new Set(["execution"]),
  notes: new Set(["notes"])
};

export interface CompiledNodeForm {
  spec: ComposerSpec;
  warnings: string[];
}

export const ROOT_ID = "form";

/** Parameters rendered with JsonEditor on purpose in v1 (Doc C §3.1). */
export const JSON_EDITOR_PARAMS: Readonly<Record<string, readonly string[]>> = {
  "xflow.http": ["body", "options"],
  "xflow.grpc": ["request", "metadata", "options"],
  "xflow.database": ["where", "data"],
  "xflow.notification": ["data"],
  "xflow.function": ["params"],
  "xflow.browser.cdp": ["seed_cookies", "ttl", "plan", "harvest"],
  "xflow.transform.set": ["fields"],
  "xflow.map": ["body"]
};

const WIDGET_COMPONENTS: Readonly<Record<string, NodeFormComponentType>> = {
  text: "Input",
  textarea: "TextArea",
  password: "Password",
  number: "InputNumber",
  switch: "Switch",
  select: "Select",
  radio: "Radio",
  "multi-select": "MultiSelect",
  tags: "Tags",
  "key-value": "KeyValue",
  "key-expression": "KeyValue",
  "object-group": "ObjectGroup",
  "array-table": "ArrayTable",
  json: "JsonEditor",
  code: "CodeEditor",
  base64: "Base64Input",
  duration: "DurationInput",
  datetime: "DateTimeInput",
  cron: "CronInput",
  expression: "ExpressionInput",
  "credential-select": "CredentialSelect",
  "port-select": "PortSelect",
  [COMMON_WIDGET_NODE_NAME]: "NodeNameInput",
  [COMMON_WIDGET_DURATION_NS]: "DurationInput",
  [COMMON_WIDGET_DURATION_MS]: "DurationInput"
};

/**
 * Controls that take the whole row in a horizontal form (§6.4 D2). A template
 * field whose literal control is one of these must put the outer
 * ExpressionInput's label on top too; otherwise the literal is squeezed into
 * the 96px label column's neighbour.
 */
const FULL_ROW_CONTROLS: ReadonlySet<string> = new Set([
  "TextArea",
  "CodeEditor",
  "JsonEditor",
  "KeyValue",
  "ArrayTable",
  "ObjectGroup"
]);

const MSG = {
  required: "必填",
  requiredWhen: "当前配置下必填",
  notEvaluated: "此参数不会被求值，其中的 ${{ }} 会按原文使用",
  noTemplateInCode: "代码中的 ${{ }} 不会被渲染",
  secretLike: "值看起来像凭证，请改用凭证引用",
  unregistered: "该节点类型未在 server 注册，参数按 JSON 编辑",
  template: "该节点引用节点模板：编译时先展开 node_templates，表单只显示节点自身覆盖的参数"
} as const;

const FORMAT_MESSAGES: Readonly<Record<string, string>> = {
  duration: "需要 Go duration，例如 30s、5m",
  cron: "需要合法的 cron 表达式",
  "sha256-digest": "需要 sha256:<64 位十六进制>",
  url: "需要完整的 URL",
  "host-port": "需要 host:port",
  json: "需要合法 JSON"
};

/** Formats the backend does not enforce (Doc A §2.2); always warnings. */
const ADVISORY_FORMATS: ReadonlySet<string> = new Set(["url", "host-port", "code"]);
/** Formats composer core can check (core/formats.ts). */
const CORE_FORMATS: ReadonlySet<string> = new Set(["duration", "cron", "json", "expression", "sha256-digest", "url", "host-port"]);

// ------------------------------------------------------------------ scopes

/** Where sibling params live: an absolute object pointer, or a repeat row. */
type Scope =
  | { kind: "absolute"; base: string; segs: readonly string[]; idBase: string }
  | { kind: "row"; prefix: string; segs: readonly string[]; idBase: string };

function escapeSegment(segment: string): string {
  return segment.replace(/~/g, "~0").replace(/\//g, "~1");
}

function joinPointer(base: string, segment: string): string {
  return `${base}/${escapeSegment(segment)}`;
}

function pointerSegments(pointer: string): string[] {
  return pointer
    .split("/")
    .slice(1)
    .map((segment) => segment.replace(/~1/g, "/").replace(/~0/g, "~"));
}

function rowField(scope: Extract<Scope, { kind: "row" }>, name: string): string {
  return scope.prefix === "" ? name : `${scope.prefix}/${escapeSegment(name)}`;
}

function fieldPointer(field: { name?: string; path?: string }, scope: Extract<Scope, { kind: "absolute" }>): string {
  if (field.path && field.path.startsWith(`${scope.base}/`)) return field.path;
  return joinPointer(scope.base, field.name ?? "");
}

function readExpr(field: NodeFormField, scope: Scope): Expr {
  return scope.kind === "absolute" ? { $state: fieldPointer(field, scope) } : { $item: rowField(scope, field.name) };
}

function bindExpr(field: NodeFormField, scope: Scope): Expr {
  return scope.kind === "absolute" ? { $bindState: fieldPointer(field, scope) } : { $bindItem: rowField(scope, field.name) };
}

function siblingRef(scope: Scope, param: string): { $state: string } | { $item: string } {
  return scope.kind === "absolute" ? { $state: joinPointer(scope.base, param) } : { $item: rowField(scope, param) };
}

// -------------------------------------------------------------- conditions

function compileCondition(cond: Condition, scope: Scope, warn: (message: string) => void): Cond {
  const parts: Cond[] = [];
  const hasLeafClause = (cond.eq !== undefined) || cond.in !== undefined || cond.truthy !== undefined;
  if (cond.param !== undefined && cond.param !== "") {
    const leaf = siblingRef(scope, cond.param);
    // `eq: null` is a real clause (Doc B §3.3: missing compares as null).
    if (cond.eq !== undefined) parts.push({ ...leaf, eq: cond.eq } as Cond);
    if (cond.in !== undefined) parts.push({ ...leaf, in: cond.in } as Cond);
    if (cond.truthy !== undefined) parts.push({ ...leaf, truthy: cond.truthy } as Cond);
  } else if (hasLeafClause) {
    warn("condition has eq/in/truthy but no param; clause ignored");
  }
  if (cond.all_of && cond.all_of.length > 0) parts.push({ $and: cond.all_of.map((c) => compileCondition(c, scope, warn)) });
  // Go (engine/graph evalCondition): a present-but-empty any_of holds for
  // nothing (JS [].some), while an empty all_of always holds. The wire keeps
  // empty any_of on purpose, so it must compile to false, not be dropped.
  if (cond.any_of) parts.push(cond.any_of.length > 0 ? { $or: cond.any_of.map((c) => compileCondition(c, scope, warn)) } : false);
  if (cond.not) parts.push({ $not: compileCondition(cond.not, scope, warn) });
  if (parts.length === 0) return true; // Go: a Condition with no clauses holds.
  return parts.length === 1 ? parts[0] : { $and: parts };
}

/** Evaluates a condition that has no state leaves; undefined when it depends on values. */
function staticValue(cond: Cond): boolean | undefined {
  if (typeof cond === "boolean") return cond;
  const all = (list: Cond[]): boolean | undefined => {
    const values = list.map(staticValue);
    if (values.some((v) => v === false)) return false;
    return values.every((v) => v === true) ? true : undefined;
  };
  if (Array.isArray(cond)) return all(cond);
  if ("$and" in cond) return all(cond.$and);
  if ("$or" in cond) {
    const values = cond.$or.map(staticValue);
    if (values.some((v) => v === true)) return true;
    return values.every((v) => v === false) ? false : undefined;
  }
  if ("$not" in cond) {
    const inner = staticValue(cond.$not);
    return inner === undefined ? undefined : !inner;
  }
  return undefined;
}

// ----------------------------------------------------------------- helpers

function normalizeType(type: string, warn: (message: string) => void): FieldType {
  if (type === "bool") return "boolean";
  if (type === "string" || type === "number" || type === "boolean" || type === "array" || type === "object" || type === "any") return type;
  warn(`unknown field type ${JSON.stringify(type)}; treated as string`);
  return "string";
}

function humanize(name: string): string {
  return name.replace(/_/g, " ").replace(/^./, (c) => c.toUpperCase());
}

function isOptionValue(value: unknown): value is OptionItem["value"] {
  return typeof value === "string" || typeof value === "boolean" || (typeof value === "number" && Number.isFinite(value));
}

/**
 * composer/form options take primitive values, so non-primitive enum values
 * are skipped with a warning. Descriptions are carried through (a second line
 * in a Select popup, a Radio tooltip).
 */
function toOptions(options: readonly EnumOption[], warn: (message: string) => void): OptionItem[] {
  const out: OptionItem[] = [];
  for (const option of options) {
    if (!isOptionValue(option.value)) {
      warn(`enum value ${JSON.stringify(option.value)} is not a primitive; option skipped`);
      continue;
    }
    out.push({
      value: option.value,
      label: option.label ?? String(option.value),
      ...(option.description ? { description: option.description } : {})
    });
  }
  return out;
}

function sortFields<T extends { order?: number }>(fields: readonly T[]): T[] {
  return fields
    .map((field, index) => ({ field, index }))
    .sort((a, b) => (a.field.order ?? 0) - (b.field.order ?? 0) || a.index - b.index)
    .map(({ field }) => field);
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function sanitizeId(id: string): string {
  return id.replace(/[@#]/g, "_");
}

// ---------------------------------------------------------------- compiler

interface Target {
  kind: NodeFormSchema["kind"];
  nodeType: string;
  ports: PortItem[] | Expr;
}

type HeaderStatus = "errors" | "validity";
/** What a group's fields demand: an always-required field, and/or conditional ones. */
interface GroupRequired {
  unconditional: boolean;
  /** Compiled `required_when` conditions of the group's emitted fields. */
  conditional: Cond[];
}
/**
 * A `headerStatus` value. The `$cond` form is a prop value expression
 * (composer's `$cond`), not a {@link Cond}: composer evaluates props before
 * the FieldGroup's props schema sees the enum.
 */
type HeaderStatusValue = HeaderStatus | { $cond: Cond; then: HeaderStatus; else: HeaderStatus };
type GroupStatusFor = (key: string, required: GroupRequired) => HeaderStatusValue | undefined;

/**
 * Type schemas: a group holding an unconditionally `required: true` field
 * claims 「有效」 when clean. A group whose required fields are all
 * conditionally required (`required_when`) carries a `$cond` instead:
 * composer resolves it against the current values before the card reads
 * `headerStatus`, so the claim holds exactly while one of those conditions
 * holds. Any other group only speaks up on errors.
 */
const defaultGroupStatus: GroupStatusFor = (_key, required) => {
  if (required.unconditional) return "validity";
  if (required.conditional.length === 0) return "errors";
  const cond: Cond = required.conditional.length === 1 ? required.conditional[0] : { $or: required.conditional };
  return { $cond: cond, then: "validity", else: "errors" };
};
/** Common groups: 基础信息 stays quiet; 执行策略 and 备注 only report errors. */
const commonGroupStatus: GroupStatusFor = (key) => (key === "identity" ? undefined : "errors");

class Compiler {
  readonly elements: Record<string, ElementDef> = {};
  readonly warnings: string[] = [];
  private readonly registered: ReadonlySet<string>;

  constructor(registered: ReadonlySet<string>) {
    this.registered = registered;
  }

  has(type: string): boolean {
    return this.registered.has(type);
  }

  warn(message: string): void {
    this.warnings.push(message);
  }

  add(base: string, element: ElementDef): string {
    let id = sanitizeId(base);
    for (let n = 2; Object.prototype.hasOwnProperty.call(this.elements, id); n++) id = sanitizeId(`${base}~${n}`);
    this.elements[id] = element;
    return id;
  }

  /** Compiles one field; returns the ids its parent lists as children (empty when statically hidden). */
  field(field: NodeFormField, scope: Scope, target: Target): string[] {
    const where = `${target.nodeType}:${scope.kind === "absolute" ? fieldPointer(field, scope) : `${scope.idBase}[].${field.name}`}`;
    const warn = (message: string) => this.warn(`${where}: ${message}`);
    const type = normalizeType(field.type, warn);
    const visible = field.visible_when ? compileCondition(field.visible_when, scope, warn) : undefined;
    if (visible !== undefined && staticValue(visible) === false) return [];

    const segs = scope.kind === "absolute" ? pointerSegments(fieldPointer(field, scope)) : [...scope.segs, field.name];
    const mode: ExpressionModeName =
      field.expression?.mode ?? (segs[0] === "parameters" ? deriveExpressionMode(target.kind, target.nodeType, segs.slice(1)) : "none");
    const idBase = scope.kind === "absolute" ? `f.${segs.join(".")}` : `${scope.idBase}.${field.name}`;

    const chrome = this.chrome(field, scope, warn);
    const hint = field.secret ? undefined : (field.default ?? field.fallback ?? undefined);
    const expect = this.expectation(field, type);
    const checks = this.checks(field, type, mode, scope, warn);

    // Doc C §3 note: script.code's widget follows `language`. ParamSpec has a
    // single Widget, so v1 special-cases it here: two elements bound to the
    // same path, switched by `visible` (0 patches on toggle, Doc B §7.3).
    if (target.nodeType === "xflow.script" && field.name === "code" && scope.kind === "absolute" && scope.base === "/parameters") {
      return this.scriptCode(field, scope, { idBase, chrome, hint, expect, checks, visible, mode, target });
    }

    let control = this.control(field, type, scope, target, idBase, warn);
    const controlChecks = [...checks];
    if (control.type === "KeyValue") controlChecks.push({ type: "secretLike", severity: "warning", message: MSG.secretLike });

    if (control.type === "NodeNameInput") {
      // `required` is chrome only: this host component validates through the
      // rename callback, so the computed checks are deliberately not attached.
      const { label, description, required } = chrome;
      control.props = {
        ...control.props,
        ...(label !== undefined && { label }),
        ...(description !== undefined && { description }),
        ...(required === true && { required: true })
      };
      return [this.add(idBase, withVisible(control, visible))];
    }

    // ---- expression mode (Doc C §4.1)
    if (mode === "pure") {
      const freeMap = type === "object" && control.type === "KeyValue";
      if (freeMap) {
        if (this.has("ExpressionInput")) control.props = { ...control.props, ...expressionValueEditor() };
        else warn("ExpressionInput is not registered; key-expression values edited as plain text");
      } else if (this.has("ExpressionInput")) {
        control = { type: "ExpressionInput", props: { value: bindExpr(field, scope), mode: "pure", fxToggle: false, expect } };
      } else {
        warn("ExpressionInput is not registered; pure expression edited as plain text");
      }
    } else if (mode === "literal") {
      // B4 CodeEditor never highlights `${{ }}`, so no highlight flag is needed.
      const isCode = control.type === "CodeEditor" || field.widget === "base64";
      if (!isCode) control = this.degradable({ type: "CodeEditor", props: { value: bindExpr(field, scope) } }, type, field, scope, warn);
      controlChecks.push({ type: "noTemplateInCode", severity: "warning", message: MSG.noTemplateInCode });
    } else if (mode === "none") {
      if (control.type === "ExpressionInput") {
        warn("expression widget on a param that is never evaluated; rendered as Input");
        control = this.degradable({ type: "Input", props: { value: bindExpr(field, scope) } }, type, field, scope, warn);
      }
      // Doc C §4.1 warns about templates in params; common node fields
      // (/notes, /timeout, …) are configuration, not params, so no warning.
      if (segs[0] === "parameters") controlChecks.push({ type: "notEvaluated", severity: "warning", message: MSG.notEvaluated });
    }

    if (control.type === "ExpressionInput") {
      // pure mode, or an `expression` widget in template mode: a single element.
      control.props = { ...control.props, ...chrome, ...(hint !== undefined && { defaultHint: hint }), mode: mode === "pure" ? "pure" : "template", fxToggle: false, expect };
      return [this.add(idBase, withVisible(withChecks(control, controlChecks), visible))];
    }

    if (mode === "template" && this.has("ExpressionInput")) {
      // The plain control sits in ExpressionInput's literal slot, bound to the
      // same path; ExpressionInput owns chrome, checks and the fx toggle. The
      // control keeps its label (+ required) as its accessible name only; the
      // ExpressionInput hides it visually. ObjectGroup would repeat the title.
      const a11y = control.type === "ObjectGroup" ? {} : pick(chrome, ["label", "required"]);
      control.props = { ...control.props, ...a11y, ...(hint !== undefined && { defaultHint: hint }) };
      const literalId = this.add(`${idBase}:control`, control);
      const outer: ElementDef = {
        type: "ExpressionInput",
        props: {
          ...chrome,
          ...(FULL_ROW_CONTROLS.has(control.type) && { labelPlacement: "top" }),
          value: bindExpr(field, scope),
          mode: "template",
          fxToggle: true,
          expect
        },
        slots: { [EXPRESSION_LITERAL_SLOT]: [literalId] }
      };
      return [this.add(idBase, withVisible(withChecks(outer, controlChecks), visible))];
    }
    if (mode === "template") warn("ExpressionInput is not registered; template field has no fx toggle");

    // B4 ObjectGroup takes neither `required` nor `disabled`.
    const own = control.type === "ObjectGroup" ? pick(chrome, ["label", "description"]) : chrome;
    control.props = { ...control.props, ...own, ...(hint !== undefined && { defaultHint: hint }) };
    return [this.guard(field, scope, idBase, withChecks(control, controlChecks), { expect, mode, visible, label: chrome.label })];
  }

  private scriptCode(
    field: NodeFormField,
    scope: Extract<Scope, { kind: "absolute" }>,
    c: {
      idBase: string;
      chrome: Record<string, unknown>;
      hint: unknown;
      expect: ShapeExpectation;
      checks: CheckDef[];
      visible: Cond | undefined;
      mode: ExpressionModeName;
      target: Target;
    }
  ): string[] {
    const language = joinPointer(scope.base, "language");
    const checks = [...c.checks];
    if (c.mode === "literal") checks.push({ type: "noTemplateInCode", severity: "warning", message: MSG.noTemplateInCode });
    const common = { ...c.chrome, ...(c.hint !== undefined && { defaultHint: c.hint }), value: bindExpr(field, scope) };
    const code: ElementDef = {
      type: "CodeEditor",
      props: { ...common, language: "javascript" },
      visible: { $state: language, neq: "wasm" },
      ...(checks.length > 0 && { checks })
    };
    const base64: ElementDef = {
      type: this.has("Base64Input") ? "Base64Input" : "TextArea",
      props: common,
      visible: { $state: language, eq: "wasm" },
      ...(checks.length > 0 && { checks: checks.map((check) => ({ ...check })) })
    };
    for (const element of [code, base64]) {
      if (!this.has(element.type)) this.warn(`${c.target.nodeType}:${field.path}: ${element.type} is not registered`);
    }
    const ids = [this.add(`${c.idBase}:code`, code), this.add(`${c.idBase}:base64`, base64)];
    if (!this.has("ShapeGuard")) {
      if (c.visible !== undefined) {
        for (const id of ids) this.elements[id].visible = [c.visible, this.elements[id].visible as Cond];
      }
      return ids;
    }
    const guard: ElementDef = {
      type: "ShapeGuard",
      props: { ...(c.chrome.label !== undefined && { label: c.chrome.label }), observed: readExpr(field, scope), expect: c.expect, mode: c.mode },
      children: ids
    };
    return [this.add(c.idBase, withVisible(guard, c.visible))];
  }

  private guard(
    field: NodeFormField,
    scope: Scope,
    idBase: string,
    control: ElementDef,
    g: { expect: ShapeExpectation; mode: ExpressionModeName; visible: Cond | undefined; label: unknown }
  ): string {
    if (!this.has("ShapeGuard")) return this.add(idBase, withVisible(control, g.visible));
    const controlId = this.add(`${idBase}:control`, control);
    const guard: ElementDef = {
      type: "ShapeGuard",
      props: { ...(g.label !== undefined && { label: g.label }), observed: readExpr(field, scope), expect: g.expect, mode: g.mode },
      children: [controlId]
    };
    return this.add(idBase, withVisible(guard, g.visible));
  }

  private chrome(field: NodeFormField, scope: Scope, warn: (message: string) => void): Record<string, unknown> {
    const out: Record<string, unknown> = { label: field.label || humanize(field.name) };
    const help = [field.deprecated ? `已弃用：${field.deprecated}` : undefined, field.help || undefined].filter(Boolean).join("\n");
    if (help) out.description = help;
    if (field.required) out.required = true;
    else if (field.required_when) {
      out.required = { $cond: compileCondition(field.required_when, scope, warn), then: true, else: false };
    }
    return out;
  }

  private expectation(field: NodeFormField | NodeFormItem, type: FieldType): ShapeExpectation {
    const expect: ShapeExpectation = { type };
    if (type === "array" && field.item) expect.item = normalizeType(field.item.type, () => undefined);
    if (type === "object" && (field.widget === "key-value" || field.widget === "key-expression")) expect.values = "string";
    return expect;
  }

  private checks(field: NodeFormField, type: FieldType, mode: ExpressionModeName, scope: Scope, warn: (m: string) => void): CheckDef[] {
    const checks: CheckDef[] = [];
    let required = false;
    if (field.required) {
      checks.push({ type: "required", message: MSG.required });
      required = true;
    } else if (field.required_when) {
      checks.push({ type: "required", when: compileCondition(field.required_when, scope, warn), message: MSG.requiredWhen });
      required = true;
    }
    for (const rule of field.rules ?? []) {
      if (rule.type === "required") {
        if (!required) checks.push({ type: "required", message: rule.message ?? MSG.required, ...(rule.advisory && { severity: "warning" as const }) });
        required = true;
        continue;
      }
      // The backend's `expression` format means "the raw text compiles as an
      // expr-lang expression" (engine/graph/param_validate.go); the composer
      // has no expr compiler, and its FORMATS.expression tests the opposite
      // `${{ }}` template form, which these params reject at run time. Emit no
      // check rather than a wrong one.
      if (rule.type === "format" && rule.format === "expression") continue;
      const compiled = compileRule(rule, type, warn);
      if (!compiled) continue;
      if (mode !== "template") {
        checks.push(compiled);
      } else if (compiled.type === "format") {
        // A template string never has the target shape; the backend skips
        // shape checks on expressions (Doc A §2.4), so allow them outright.
        checks.push({ ...compiled, args: { ...compiled.args, allowExpression: true } });
      } else {
        // Doc C §4.1: once switched to an expression, only `required` stays;
        // other rules degrade to warnings.
        const wrapped = { check: compiled.type, args: compiled.args ?? {} };
        checks.push({ type: "literalOnly", args: wrapped, message: compiled.message, ...(compiled.severity && { severity: compiled.severity }) });
        checks.push({ type: "expressionOnly", args: wrapped, message: compiled.message, severity: "warning" });
      }
    }
    // Item rules apply to every set, template-free element (Go
    // paramValidator.value recursing into Item); elements are never required.
    if (type === "array" && field.item) {
      const itemType = normalizeType(field.item.type, () => undefined);
      for (const rule of field.item.rules ?? []) {
        if (rule.type === "required") continue;
        const compiled = compileRule(rule, itemType, warn);
        if (!compiled) continue;
        checks.push({
          type: "eachItem",
          args: { check: compiled.type, args: compiled.args ?? {} },
          message: compiled.message,
          ...(compiled.severity && { severity: compiled.severity })
        });
      }
    }
    return checks;
  }

  /** Picks the control for a field (Doc C §3), before expression-mode wrapping. */
  private control(
    field: NodeFormField,
    type: FieldType,
    scope: Scope,
    target: Target,
    idBase: string,
    warn: (message: string) => void
  ): ElementDef {
    const value = bindExpr(field, scope);
    let widget = field.widget;
    if (widget !== undefined && !Object.prototype.hasOwnProperty.call(WIDGET_COMPONENTS, widget)) {
      warn(`unknown widget ${JSON.stringify(widget)}; degraded by type`);
      return this.fallback(type, value);
    }
    if (field.secret && type === "string") widget = "password"; // Doc C §4.5
    widget ??= inferWidget(field, type);

    const componentType = WIDGET_COMPONENTS[widget];
    const props: Record<string, unknown> = { value };
    const element: ElementDef = { type: componentType, props };

    switch (widget) {
      case "select":
      case "radio":
      case "multi-select": {
        const options = this.optionsProp(field, scope, warn);
        if (options === undefined) {
          warn(`${widget} widget without options; degraded by type`);
          return this.fallback(type, value);
        }
        props.options = options;
        break;
      }
      case "base64":
        // Doc C §3: read-only summary + replace. Without the host component
        // the text is edited directly in a TextArea.
        if (!this.has("Base64Input")) element.type = "TextArea";
        break;
      case "key-expression":
        if (this.has("ExpressionInput")) Object.assign(props, expressionValueEditor());
        break;
      case "duration":
        props.unit = "string";
        break;
      case COMMON_WIDGET_DURATION_NS:
        props.unit = "ns";
        break;
      case COMMON_WIDGET_DURATION_MS:
        props.unit = "ms";
        break;
      case COMMON_WIDGET_NODE_NAME:
        // Read, not bind: renaming is not a patch (Doc C §4.2).
        props.value = readExpr(field, scope);
        break;
      case "credential-select":
        props.multiple = type === "array";
        props.credentials = { $state: "/$ctx/credentials" };
        break;
      case "port-select":
        props.ports = target.ports;
        break;
      case "object-group": {
        const fields = field.fields ?? [];
        if (type !== "object" || fields.length === 0) {
          warn("object-group widget without known fields; degraded by type");
          return this.fallback(type, value);
        }
        const child: Scope =
          scope.kind === "absolute"
            ? { kind: "absolute", base: fieldPointer(field, scope), segs: [], idBase }
            : { kind: "row", prefix: rowField(scope, field.name), segs: [...scope.segs, field.name], idBase };
        element.children = sortFields(fields).flatMap((sub) => this.field(sub, child, target));
        break;
      }
      case "array-table": {
        const fields = field.item?.fields ?? [];
        if (type !== "array" || fields.length === 0) {
          warn("array-table widget without item fields; degraded by type");
          return this.fallback(type, value);
        }
        props.addText = "添加";
        element.repeat = { statePath: scope.kind === "absolute" ? fieldPointer(field, scope) : { $item: rowField(scope, field.name) } };
        const parentSegs = scope.kind === "absolute" ? pointerSegments(fieldPointer(field, scope)) : [...scope.segs, field.name];
        const row: Scope = { kind: "row", prefix: "", segs: [...parentSegs, "*"], idBase: `${idBase}[]` };
        // Row cells hide their labels, so the headers name the columns; a
        // statically hidden sub-field has no cell and no column. A column's
        // help shows once beside its header, never under every row (D-3).
        const columns: string[] = [];
        const columnDescriptions: string[] = [];
        element.children = sortFields(fields).flatMap((sub) => {
          const ids = this.field(sub, row, target);
          if (ids.length > 0) {
            columns.push(sub.label || humanize(sub.name));
            columnDescriptions.push(sub.help ?? "");
          }
          return ids;
        });
        props.columns = columns;
        props.columnDescriptions = columnDescriptions;
        break;
      }
      default:
        break;
    }
    return this.degradable(element, type, field, scope, warn);
  }

  /** Doc C §3.2 compile-time degrade: an unregistered component falls back by type. */
  private degradable(element: ElementDef, type: FieldType, field: NodeFormField, scope: Scope, warn: (m: string) => void): ElementDef {
    if (this.has(element.type)) return element;
    warn(`component ${element.type} is not registered; degraded by type`);
    this.dropChildren(element);
    return this.fallback(type, bindExpr(field, scope));
  }

  private dropChildren(element: ElementDef): void {
    for (const id of element.children ?? []) {
      const child = this.elements[id];
      delete this.elements[id];
      if (child) this.dropChildren(child);
    }
    for (const list of Object.values(element.slots ?? {})) {
      for (const id of list) {
        const child = this.elements[id];
        delete this.elements[id];
        if (child) this.dropChildren(child);
      }
    }
  }

  private fallback(type: FieldType, value: Expr): ElementDef {
    const fallbackType = type === "object" || type === "array" || type === "any" ? "JsonEditor" : "Input";
    if (!this.has(fallbackType)) this.warn(`fallback component ${fallbackType} is not registered`);
    return { type: fallbackType, props: { value } };
  }

  private optionsProp(field: NodeFormField, scope: Scope, warn: (m: string) => void): OptionItem[] | Expr | undefined {
    const base = field.options ?? field.item?.options ?? undefined;
    const when = field.options_when ?? [];
    if (!base && when.length === 0) return undefined;
    // EnumWhen: the first matching entry wins; none matching falls back to Enum.
    let out: OptionItem[] | Expr = toOptions(base ?? [], warn);
    for (const entry of [...when].reverse()) {
      out = { $cond: compileCondition(entry.when, scope, warn), then: toOptions(entry.options, warn), else: out };
    }
    return out;
  }

  /**
   * Compiles a schema's fields into FieldGroup elements; returns their ids and
   * a key → ids map so the caller can assemble sections in its own order.
   * `include` filters by group key ("" is the implicit default group),
   * `statusFor` decides each emitted group's header badge (§6.1), and `wrap`
   * false emits the fields directly (no FieldGroup card).
   */
  groups(
    schema: NodeFormSchema,
    prefix: string,
    implicitTitle: string,
    include: (key: string) => boolean = () => true,
    statusFor: GroupStatusFor = defaultGroupStatus,
    wrap = true
  ): { ids: string[]; hidden: Set<string>; byGroup: Map<string, string[]> } {
    const target: Target = { kind: schema.kind, nodeType: schema.node_type, ports: portsFor(schema) };
    const declared = schema.groups ?? [];
    const known = new Set(declared.map((group) => group.key));
    const buckets = new Map<string, NodeFormField[]>([["", []], ...declared.map((group) => [group.key, []] as [string, NodeFormField[]])]);
    for (const field of schema.fields) {
      let key = field.group ?? "";
      if (key !== "" && !known.has(key)) {
        this.warn(`${schema.node_type}:${field.path}: unknown group ${JSON.stringify(key)}; placed in the default group`);
        key = "";
      }
      buckets.get(key)?.push(field);
    }
    const scope: Scope = { kind: "absolute", base: "/parameters", segs: [], idBase: "f" };
    const hidden = new Set<string>();
    const ids: string[] = [];
    const byGroup = new Map<string, string[]>();
    const emit = (key: string, title: string, fields: NodeFormField[], extra: { description?: string; collapsed?: boolean }) => {
      if (!include(key)) return;
      const children: string[] = [];
      const required: GroupRequired = { unconditional: false, conditional: [] };
      for (const field of sortFields(fields)) {
        const fieldScope: Scope = field.path.startsWith("/parameters/") ? scope : { kind: "absolute", base: "", segs: [], idBase: "f" };
        const out = this.field(field, fieldScope, target);
        if (out.length === 0) hidden.add(field.name);
        else if (field.required === true) required.unconditional = true;
        else if (field.required_when) {
          // Compiled again on purpose: the card's status needs the same
          // condition the field's own `required` check used.
          required.conditional.push(
            compileCondition(field.required_when, fieldScope, (message) =>
              this.warn(`${target.nodeType}:${fieldPointer(field, fieldScope)}: ${message}`)
            )
          );
        }
        children.push(...out);
      }
      if (children.length === 0) return;
      if (!wrap) {
        // The Inspector's 基础信息 card draws its own title: a FieldGroup here
        // would put a second heading inside the card.
        ids.push(...children);
        byGroup.set(key, [...(byGroup.get(key) ?? []), ...children]);
        return;
      }
      const props: Record<string, unknown> = { title, collapsible: true };
      const headerStatus = statusFor(key, required);
      if (headerStatus) props.headerStatus = headerStatus;
      if (extra.description) props.description = extra.description;
      if (extra.collapsed) props.defaultCollapsed = true;
      const id = this.add(`g.${prefix}.${key || "default"}`, { type: "FieldGroup", props, children });
      ids.push(id);
      byGroup.set(key, [...(byGroup.get(key) ?? []), id]);
    };
    emit("", implicitTitle, buckets.get("") ?? [], {});
    for (const group of declared) {
      emit(group.key, group.display_name || group.key, buckets.get(group.key) ?? [], {
        description: group.description,
        collapsed: group.collapsed
      });
    }
    return { ids, hidden, byGroup };
  }

  notice(code: NoticeCode, tone: "info" | "warning", message: string, count?: number): string {
    return this.add(`n.${code}`, { type: "FormNotice", props: { tone, code, message, ...(count !== undefined && { count }) } });
  }
}

/** KeyValue value editor for `key-expression` maps (Doc C §3): a pure ExpressionInput. */
function expressionValueEditor(): Record<string, unknown> {
  return { valueType: "ExpressionInput", valueProps: { mode: "pure" } };
}

function pick(source: Record<string, unknown>, keys: readonly string[]): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const key of keys) if (source[key] !== undefined) out[key] = source[key];
  return out;
}

function withVisible(element: ElementDef, visible: Cond | undefined): ElementDef {
  return visible === undefined || visible === true ? element : { ...element, visible };
}

function withChecks(element: ElementDef, checks: CheckDef[]): ElementDef {
  return checks.length === 0 ? element : { ...element, checks: [...(element.checks ?? []), ...checks] };
}

function inferWidget(field: NodeFormField, type: FieldType): string {
  const hasOptions = (field.options?.length ?? 0) > 0 || (field.options_when?.length ?? 0) > 0;
  switch (type) {
    case "boolean":
      return "switch";
    case "number":
      return hasOptions ? "select" : "number";
    case "string":
      return hasOptions ? "select" : "text";
    case "array": {
      const item = field.item;
      if (hasOptions || (item?.options?.length ?? 0) > 0) return "multi-select";
      if ((item?.fields?.length ?? 0) > 0) return "array-table";
      if (item && (item.type === "string" || item.type === undefined)) return "tags";
      return "json";
    }
    case "object":
      return (field.fields?.length ?? 0) > 0 ? "object-group" : "json";
    case "any":
      return "json";
  }
}

function portsFor(schema: NodeFormSchema): PortItem[] | Expr {
  if (schema.ports?.dynamic_outputs) return { $state: "/$ctx/ports" };
  return (schema.ports?.outputs ?? []).map((port) => ({ name: port.name, ...(port.display_name && { display_name: port.display_name }) }));
}

const RULE_CHECKS: Readonly<Record<string, string>> = {
  min: "min",
  max: "max",
  min_length: "minLength",
  max_length: "maxLength",
  pattern: "pattern",
  format: "format",
  min_items: "minItems",
  max_items: "maxItems",
  unique_items: "uniqueItems",
  json_parsable: "json"
};

function compileRule(rule: FieldRule, _type: FieldType, warn: (message: string) => void): CheckDef | undefined {
  const checkType = RULE_CHECKS[rule.type];
  if (!checkType) {
    warn(`unknown rule ${JSON.stringify(rule.type)}; skipped`);
    return undefined;
  }
  let advisory = rule.advisory === true || rule.type === "json_parsable"; // json_parsable has no backend check (Doc C §2.2)
  let args: Record<string, unknown> | undefined;
  let message: string;
  switch (rule.type) {
    case "min":
    case "max":
    case "min_length":
    case "max_length":
    case "min_items":
    case "max_items": {
      if (typeof rule.value !== "number") {
        warn(`rule ${rule.type} without a numeric value; skipped`);
        return undefined;
      }
      args = { value: rule.value };
      message =
        {
          min: `不能小于 ${rule.value}`,
          max: `不能大于 ${rule.value}`,
          min_length: `长度不能少于 ${rule.value}`,
          max_length: `长度不能超过 ${rule.value}`,
          min_items: `至少 ${rule.value} 项`,
          max_items: `最多 ${rule.value} 项`
        }[rule.type];
      break;
    }
    case "pattern": {
      if (typeof rule.pattern !== "string") {
        warn("pattern rule without a pattern; skipped");
        return undefined;
      }
      const translated = toJsPattern(rule.pattern);
      if (typeof translated === "string") {
        warn(`pattern ${JSON.stringify(rule.pattern)} ${translated}; skipped`);
        return undefined;
      }
      args = { pattern: translated.source, ...(translated.flags && { flags: translated.flags }) };
      message = `需要匹配 ${rule.pattern}`;
      break;
    }
    case "format": {
      const format = rule.format ?? "";
      if (ADVISORY_FORMATS.has(format)) advisory = true;
      if (!CORE_FORMATS.has(format)) {
        warn(`format ${JSON.stringify(format)} has no frontend check; skipped`);
        return undefined;
      }
      args = { format };
      message = FORMAT_MESSAGES[format] ?? `格式应为 ${format}`;
      break;
    }
    case "unique_items":
      message = "不能有重复项";
      break;
    case "json_parsable":
      message = FORMAT_MESSAGES.json;
      break;
    default:
      return undefined;
  }
  return {
    type: checkType,
    ...(args && { args }),
    message: rule.message ?? message,
    ...(advisory && { severity: "warning" as const })
  };
}

/**
 * Rewrites an RE2 pattern (Go Constraints.Pattern) for JS RegExp: a leading
 * inline flag group `(?ims)` becomes RegExp flags. Returns a reason string
 * when the result still does not compile in JS (e.g. `(?U)`, mid-pattern
 * flags), so the rule is dropped instead of breaking the field.
 */
function toJsPattern(pattern: string): { source: string; flags: string } | string {
  let source = pattern;
  let flags = "";
  const leading = /^\(\?([a-zA-Z]+)\)/.exec(pattern);
  if (leading) {
    if (!/^[ims]+$/.test(leading[1])) return `uses RE2 flags (?${leading[1]}) JavaScript lacks`;
    source = pattern.slice(leading[0].length);
    flags = [...new Set(leading[1])].sort().join("");
  }
  try {
    new RegExp(source, flags);
  } catch {
    return "is not a valid JavaScript regular expression";
  }
  return { source, flags };
}

function oneOfMessage(labels: string[], mode: string): string {
  const list = labels.join("、");
  if (mode === "at_most") return `${list} 最多只能设置一个`;
  if (mode === "at_least") return `${list} 至少需要设置一个`;
  return `${list} 必须且只能设置一个`;
}

/**
 * Compiles a NodeFormSchema (or `null` for a type the server does not know,
 * Doc C §2.1) into a composer/v1 Spec rooted at the WorkflowNode.
 */
export function compileNodeForm(schema: NodeFormSchema | null | undefined, options: CompileNodeFormOptions = {}): CompiledNodeForm {
  const registered = new Set<string>(options.registeredTypes ?? NODE_FORM_COMPONENT_TYPES);
  const compiler = new Compiler(registered);
  if (!registered.has("Form") || !registered.has("FieldGroup")) compiler.warn("Form / FieldGroup are not registered");
  const section = options.section ?? "all";
  // The notices and the type schema belong to the parameters section.
  const withType = section === "all" || section === "parameters";
  const children: string[] = [];

  // Common groups: identity leads, execution and notes follow the type schema
  // (§6.1). Every section but parameters compiles common groups.
  const common = options.common === undefined ? commonSchema : options.common;
  let commonByGroup: Map<string, string[]> | undefined;
  if (common && section !== "parameters") {
    const only = section === "all" ? undefined : SECTION_GROUPS[section];
    const include = (key: string) => only === undefined || only.has(key);
    // 基础信息 stays unwrapped: the Inspector's SectionCard is its card (§6.1).
    commonByGroup = compiler.groups(
      common,
      "common",
      "通用",
      include,
      commonGroupStatus,
      section !== "identity"
    ).byGroup;
    children.push(...(commonByGroup.get("identity") ?? []));
  }

  if (withType && !schema) {
    if (registered.has("FormNotice")) children.push(compiler.notice("unregistered-type", "warning", MSG.unregistered));
  } else if (withType && schema) {
    if (schema.spec !== "node-form/v1") compiler.warn(`${schema.node_type}: unexpected schema spec ${JSON.stringify(schema.spec)}`);
    if (options.hasTemplate && registered.has("FormNotice")) children.push(compiler.notice("node-template", "warning", MSG.template));
    if (isPlainObject(options.parameters) && registered.has("FormNotice")) {
      const declared = new Set(schema.fields.map((field) => field.name));
      const undeclared = Object.keys(options.parameters).filter((key) => !declared.has(key));
      if (undeclared.length > 0) {
        children.push(compiler.notice("undeclared-params", "info", `${undeclared.length} 个未声明参数，见 JSON 页签`, undeclared.length));
      }
    }
  }

  const rootChecks: CheckDef[] = [];
  if (schema && withType) {
    const { ids, hidden } = compiler.groups(schema, "type", "参数");
    children.push(...ids);
    for (const group of schema.one_of ?? []) {
      const members = group.params.map((param) => {
        const field = schema.fields.find((candidate) => candidate.name === param);
        return { param, path: field?.path ?? joinPointer("/parameters", param), label: field?.label || param };
      });
      // Every member counts (hidden ones too, Doc A §2.2); issues land only on
      // members the panel can show (e.g. not script.__artifact_file_path).
      const paths = members.map((member) => member.path);
      const shown = members.filter((member) => !hidden.has(member.param));
      const targets = shown.map((member) => member.path);
      const labels = shown.map((member) => member.label);
      const mode = group.mode ?? "exactly";
      rootChecks.push({
        type: "oneOf",
        args: { paths, mode },
        ...(targets.length > 0 && { targets }),
        message: oneOfMessage(labels, mode)
      });
    }
  }

  // The remaining common groups (执行策略、备注, plus any extra declared group)
  // keep their declared order after the type groups.
  if (commonByGroup) {
    for (const [key, ids] of commonByGroup) if (key !== "identity") children.push(...ids);
  }

  // D-3: no description is permanent. Every field keeps it behind the label's
  // help glyph and shows it under the control only while focused or in error.
  const root: ElementDef = {
    type: "Form",
    props: { layout: "horizontal", descriptionPlacement: "auto" },
    children
  };
  if (rootChecks.length > 0) root.checks = rootChecks;
  const elements = { [ROOT_ID]: root, ...compiler.elements };
  return { spec: { spec: "composer/v1", minor: 0, root: ROOT_ID, elements }, warnings: compiler.warnings };
}
