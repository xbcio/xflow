

/**
 * Panel collapse is a workflow-level view preference (§6.0): remembered per
 * workflow id in localStorage. An unsaved workflow has no id and therefore no
 * stored state; a browser that denies storage simply starts expanded every time.
 */
const PANEL_STORAGE_PREFIX = "xflow-editor:panels:";

interface PanelCollapseState {
  leftCollapsed: boolean;
  rightCollapsed: boolean;
}

export function readPanelCollapse(id: string | undefined): PanelCollapseState | undefined {
  if (!id || typeof window === "undefined") return undefined;
  try {
    const raw = window.localStorage.getItem(`${PANEL_STORAGE_PREFIX}${id}`);
    if (!raw) return undefined;
    const parsed = JSON.parse(raw) as Record<string, unknown> | null;
    if (!parsed || typeof parsed !== "object") return undefined;
    if (typeof parsed.leftCollapsed !== "boolean" || typeof parsed.rightCollapsed !== "boolean") return undefined;
    return { leftCollapsed: parsed.leftCollapsed, rightCollapsed: parsed.rightCollapsed };
  } catch {
    return undefined;
  }
}

export function writePanelCollapse(id: string | undefined, state: PanelCollapseState): void {
  if (!id || typeof window === "undefined") return;
  try {
    window.localStorage.setItem(`${PANEL_STORAGE_PREFIX}${id}`, JSON.stringify(state));
  } catch {
    // Storage can be full or blocked; the in-memory state still works.
  }
}
