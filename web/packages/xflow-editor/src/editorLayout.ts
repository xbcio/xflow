import * as React from "react";
import { breakpoints } from "@xflow/core";

export type LayoutPolicy = "auto" | "compact";
/** a = both panels docked, c = at or below 1280 both panes are rails with drawers. */
export type EditorLayout = "a" | "c";

/** Content-box inline size: the same box an `@container` size query reads. */
function contentInlineSize(element: HTMLElement): number {
  const rect = element.getBoundingClientRect();
  const style = window.getComputedStyle(element);
  const px = (value: string) => Number.parseFloat(value) || 0;
  return Math.max(
    0,
    rect.width -
      px(style.borderLeftWidth) -
      px(style.borderRightWidth) -
      px(style.paddingLeft) -
      px(style.paddingRight)
  );
}

/**
 * Border-box inline size, the unit the §6.3 fold thresholds are stated in: the
 * header's own 24px padding and 16px of gaps are part of its budget, so feeding
 * the content box here would fold 24px early. `borderBoxSize` is the RO-native
 * value; the content-box fallback keeps mocked/older observers on the same
 * number the caller passed in.
 */
function borderInlineSize(element: HTMLElement, entry?: ResizeObserverEntry): number {
  const size = entry?.borderBoxSize as ResizeObserverSize | ReadonlyArray<ResizeObserverSize> | undefined;
  const first = Array.isArray(size) ? size[0] : size;
  if (first && typeof first.inlineSize === "number" && first.inlineSize > 0) {
    return first.inlineSize;
  }
  if (entry) {
    const style = window.getComputedStyle(element);
    const px = (value: string) => Number.parseFloat(value) || 0;
    return (
      entry.contentRect.width +
      px(style.paddingLeft) +
      px(style.paddingRight) +
      px(style.borderLeftWidth) +
      px(style.borderRightWidth)
    );
  }
  return element.getBoundingClientRect().width;
}

/**
 * Inline size of the editor's own box (the `.xflow-editor` root, which is the
 * named inline-size container). The breakpoints are measured here rather than
 * on the window, so an editor embedded in a narrow host collapses with the box
 * it was given. The size is the content box, the same measurement `@container`
 * uses, so JS and CSS compare identical numbers (no rounding). 0 means "not
 * measured yet": SSR and hosts without ResizeObserver stay on the wide layout
 * instead of guessing.
 */
export function useEditorWidth(
  ref: React.RefObject<HTMLElement | null>,
  box: "content" | "border" = "content"
): number {
  const [width, setWidth] = React.useState(0);

  React.useLayoutEffect(() => {
    const element = ref.current;
    if (!element || typeof ResizeObserver === "undefined") {
      return undefined;
    }
    const read = (entry?: ResizeObserverEntry) =>
      box === "border"
        ? borderInlineSize(element, entry)
        : entry
          ? entry.contentRect.width
          : contentInlineSize(element);
    const commit = (next: number) => setWidth((current) => (current === next ? current : next));
    // Seed before the first paint: a ResizeObserver callback lands after it, so
    // a narrow editor would otherwise paint one frame of the wide layout.
    commit(read());
    const observer = new ResizeObserver(([entry]) => commit(read(entry)));
    observer.observe(element);
    return () => observer.disconnect();
  }, [box, ref]);

  return width;
}

/**
 * Top bar fold thresholds (§6.3, re-measured 2026-11-07 after the save key
 * gained its icon): measured in a real browser on the
 * header itself, not copied from the baseline. The bar is
 * `minmax(0, 1fr) auto minmax(0, 1fr)`, so both side tracks are equal and
 * whichever cluster is wider sets both. Widths below are border-box (the unit
 * `useEditorWidth(toolbarRef, "border")` reports). Per tier:
 *
 *   header = 24px padding + two 12px column gaps + tools + 2 × max(right, left)
 *          = 48 + tools + 2 × max(right natural, left width)
 *
 * The column gap is the same 12px at every width (§6.3): the compact
 * `@container` rule no longer rewrites it, so 48 is a constant, not a stair.
 *
 * Left is the logo plus the 8px gap plus the title row's natural width (the
 * strong name plus the chips); the subtitle ellipsizes and is not counted. The
 * title only gives way below the supported minimum, so the whole title row is
 * part of the measured width, not just the chips. Measured on the real 52px bar
 * (headless Chromium, name 客户同步, dirty after one node drag so the version
 * and draft chips are both present):
 *   tools 298 (8 keys, same as the ui-preview baseline) / 265 (7, no onRunNode)
 *         / 139 (3 at tier 3+)
 *   right 533.36 (tier 0) / 412.36 (tiers 1–3, 校验 + 主题 folded into ⋯)
 *         / 297 (tier 4, mode switch icon-only, ⌘S keycap hidden). The cluster's
 *         screen-reader span is absolutely positioned and not counted. The save
 *         key is 110.36 with the icon (89.36 without) and 73 at tier 4, so the
 *         icon and its 8px gap widened tiers 0–3 by 21px.
 *   left 409.08 (tiers 0–1, spec chip present) / 340.67 (tiers 2+; the chips
 *         alone are 256.67, the 84px name is still counted). The right cluster
 *         decides tiers 0–3; tier 4 is the one tier the left cluster decides.
 *
 *   tier 0 fits: 48 + 298 + 2 × 533.36 = 1412.72 → 1413
 *   tier 1 fits: 48 + 298 + 2 × 412.36 = 1170.72 → 1171 (the right cluster wins
 *   by 3.28px over the 409.08 left).
 *   tier 2 hides the subtitle and the spec chip; the left drops to 340.67 but
 *   the right and the tools do not change, so the fit stays 1170.72 → 1171.
 *   Tiers 1 and 2 therefore share one boundary: fold 2 buys no width, and the
 *   cumulative ladder never reports it (below 1171 the bar goes straight to
 *   fold 3, which also hides the subtitle). The equal steps encode that.
 *   tier 3 folds the canvas extras into ⋯:
 *   48 + 139 + 2 × 412.36 = 1011.72 → 1012.
 *   tier 4 makes the mode switch icon-only (names move to tooltips) and drops
 *   the ⌘S keycap. The left cluster is now the wider one (340.67 > 297), so
 *   48 + 139 + 2 × 340.67 = 868.34 → 869 is the bottom of the supported range;
 *   below it the title itself is squeezed, and there is no further fold step.
 *   At 969 the left row is the 47.19 version chip + the 157.48 draft chip + the
 *   84px name + two 8px row gaps + the 36px logo and its 8px gap = 340.67; the
 *   spec chip is not rendered at this tier (it leaves at tier 2). The draft chip
 *   carries the change count, so this bottom follows its copy.
 *
 * 1280 (the §6.3 hard case) sits in tier 1: all 8 keys stay on the bar,
 * centred, with 校验 / 主题 in ⋯. 1600 stays at tier 0.
 */
const TOOLBAR_FOLD_STEPS = [1413, 1171, 1171, 1012] as const;

/**
 * 0 while unmeasured, so the first paint shows everything the bar can hold.
 * STEPS[1] === STEPS[2]: hiding the subtitle / spec chip buys no width, so the
 * ladder returns fold 3 below 1171 and the fold-2 state is never reported.
 */
export function toolbarFoldLevel(width: number): number {
  if (width <= 0) return 0;
  if (width >= TOOLBAR_FOLD_STEPS[0]) return 0;
  if (width >= TOOLBAR_FOLD_STEPS[1]) return 1;
  if (width >= TOOLBAR_FOLD_STEPS[2]) return 2;
  if (width >= TOOLBAR_FOLD_STEPS[3]) return 3;
  return 4;
}

/**
 * Layout tier from the container width; `xflow-core`'s `breakpoints` is the
 * single source shared with the stylesheet's `@container` rules. §6.0: at or
 * below `compact` both panes collapse to rails/drawers, so compact and narrow
 * share layout "c"; there is no docked middle band. The comparison is inclusive
 * so a 1280-wide host is compact: at that width the docked 700px of panels left
 * the canvas under half the screen (EL-02).
 */
export function layoutTier(width: number): "wide" | "compact" {
  if (width <= 0) return "wide";
  if (width <= breakpoints.compact) return "compact";
  return "wide";
}

const editorCompactDrawerClassNames = {
  body: "xflow-editor-compact-drawer__body",
  close: "xflow-editor-compact-drawer__close",
  header: "xflow-editor-compact-drawer__header",
  section: "xflow-editor-compact-drawer__section",
  title: "xflow-editor-compact-drawer__title",
  wrapper: "xflow-editor-compact-drawer__wrapper"
};

// The side modifier carries the divider on the canvas side, as the baseline's
// floating panes draw it (border-right on the left pane, border-left on the right).
export const editorCompactDrawerClassNamesStart = {
  ...editorCompactDrawerClassNames,
  wrapper: "xflow-editor-compact-drawer__wrapper xflow-editor-compact-drawer__wrapper--start"
};
export const editorCompactDrawerClassNamesEnd = {
  ...editorCompactDrawerClassNames,
  wrapper: "xflow-editor-compact-drawer__wrapper xflow-editor-compact-drawer__wrapper--end"
};
