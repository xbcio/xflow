

/**
 * Which keystrokes survive focus landing in a text field. Canvas bindings defer
 * to the field — ⌘Z there means undo typing and V means the letter V — and so
 * does any printable key without a primary modifier, whatever its scope (the
 * `?` of the shortcut reference is the character the user typed). The modifier
 * chords still fire, because the browser's own ⌘S and ⌘Enter are no use to
 * anyone editing a workflow.
 */
export type ShortcutScope = "global" | "canvas";

interface EditorShortcut {
  id: string;
  label: string;
  /** Rendered in the tooltip and the shortcut reference, hence a display string. */
  keys: string;
  scope: ShortcutScope;
  /** Escape leaves the key's default alone so it can still cancel a live drag. */
  preventDefault?: boolean;
  /**
   * A printable-key binding is only acted on (and only has its browser default
   * swallowed) while the event comes from this editor: the host page keeps its
   * own keyboard behavior everywhere else.
   */
  inEditorOnly?: boolean;
  match: (event: KeyboardEvent) => boolean;
}

export const isPrimaryModifier = (event: KeyboardEvent): boolean => event.metaKey || event.ctrlKey;
const isBareKey = (event: KeyboardEvent): boolean =>
  !event.metaKey && !event.ctrlKey && !event.altKey && !event.shiftKey;
const isModifiedKey = (event: KeyboardEvent, key: string): boolean =>
  isPrimaryModifier(event) && !event.altKey && !event.shiftKey && event.key.toLowerCase() === key;

/**
 * The single declaration of every binding: the window handler dispatches from
 * this list and the shortcut reference renders from it, so the advertised keys
 * and the live behavior cannot drift apart.
 */
export const editorShortcuts: EditorShortcut[] = [
  {
    id: "undo",
    label: "撤销",
    keys: "⌘ / Ctrl + Z",
    scope: "canvas",
    match: (event) => isModifiedKey(event, "z")
  },
  {
    id: "redo",
    label: "重做",
    keys: "⌘ / Ctrl + ⇧ + Z 或 ⌘ / Ctrl + Y",
    scope: "canvas",
    match: (event) => isPrimaryModifier(event) && !event.altKey
      && (event.shiftKey ? event.key.toLowerCase() === "z" : event.key.toLowerCase() === "y")
  },
  {
    id: "save",
    label: "保存工作流",
    keys: "⌘ / Ctrl + S",
    scope: "global",
    match: (event) => isModifiedKey(event, "s")
  },
  {
    id: "run",
    label: "运行工作流",
    keys: "⌘ / Ctrl + Enter",
    scope: "global",
    match: (event) => isPrimaryModifier(event) && !event.altKey && event.key === "Enter"
  },
  {
    id: "duplicate",
    label: "复制选中节点",
    keys: "⌘ / Ctrl + D",
    scope: "canvas",
    match: (event) => isModifiedKey(event, "d")
  },
  {
    id: "findNode",
    label: "定位节点",
    keys: "⌘ / Ctrl + K",
    scope: "global",
    match: (event) => isModifiedKey(event, "k")
  },
  {
    id: "toggleLeftPanel",
    label: "收起 / 展开左栏",
    keys: "⌘ / Ctrl + B",
    scope: "canvas",
    match: (event) => isModifiedKey(event, "b")
  },
  {
    id: "toggleDiagnostics",
    label: "收起 / 展开诊断台",
    keys: "⌘ / Ctrl + J",
    // Global like ⌘K: J has no text-editing meaning, and the browser's own
    // ⌘J (downloads) is no use inside a workflow editor.
    scope: "global",
    // The physical key, so a layout that composes another character still hits.
    match: (event) => isPrimaryModifier(event) && !event.altKey && !event.shiftKey && event.code === "KeyJ"
  },
  {
    id: "toggleDiagnosticsSummary",
    label: "切换诊断台摘要 / 展开",
    keys: "⇧ + P",
    // A printable key: only outside text fields (canvas scope does that) and
    // only while the event belongs to this editor (inEditorOnly), so the host
    // page keeps its own ⇧P behavior.
    scope: "canvas",
    inEditorOnly: true,
    // ⇧P produces "P" on most layouts; the physical key covers the rest.
    match: (event) =>
      event.shiftKey && !event.metaKey && !event.ctrlKey && !event.altKey
      && (event.code === "KeyP" || event.key.toLowerCase() === "p")
  },
  {
    id: "toggleRightPanel",
    label: "收起 / 展开属性面板",
    keys: "⌥⌘B / Ctrl + Alt + B",
    scope: "canvas",
    // Option composes the produced character on macOS (⌥B reports "∫"), so the
    // physical key is the reliable discriminator; `key` stays as the fallback
    // for layouts that report "b" with Alt held.
    match: (event) =>
      isPrimaryModifier(event) && event.altKey && !event.shiftKey
      && (event.code === "KeyB" || event.key.toLowerCase() === "b")
  },
  {
    id: "selectTool",
    label: "选择工具",
    keys: "V",
    scope: "canvas",
    match: (event) => isBareKey(event) && event.key.toLowerCase() === "v"
  },
  {
    id: "connectTool",
    label: "连线工具",
    keys: "L",
    scope: "canvas",
    match: (event) => isBareKey(event) && event.key.toLowerCase() === "l"
  },
  {
    id: "addNode",
    label: "添加节点",
    keys: "A",
    scope: "canvas",
    match: (event) => isBareKey(event) && event.key.toLowerCase() === "a"
  },
  {
    id: "searchLibrary",
    label: "搜索节点库",
    keys: "/",
    scope: "canvas",
    match: (event) => isBareKey(event) && event.key === "/"
  },
  {
    id: "escape",
    label: "关闭抽屉 / 退出连线工具",
    keys: "Esc",
    scope: "canvas",
    preventDefault: false,
    match: (event) => event.key === "Escape"
  },
  {
    id: "shortcutsHelp",
    label: "快捷键速查",
    keys: "?",
    scope: "global",
    match: (event) => event.key === "?"
  }
];

/** Whether the key event came from inside an open popup that owns its own Esc. */
export const isInsidePopup = (target: EventTarget | null): boolean =>
  target instanceof Element && target.closest('[role="menu"], [role="listbox"], [role="dialog"], [role="tooltip"]') !== null;

/** The shortcuts that stay live while an expanded diagnostics drawer covers the workbench. */
export const expandedDockShortcuts: ReadonlySet<string> = new Set([
  "save",
  "run",
  "findNode",
  "toggleDiagnostics",
  "toggleDiagnosticsSummary",
  "escape",
  "shortcutsHelp"
]);
