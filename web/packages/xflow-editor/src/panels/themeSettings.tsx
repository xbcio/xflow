import { GearIcon, ThemeIcon } from "@xflow/icons";
import type { LayoutPolicy } from "../editorLayout";
import * as React from "react";
import { Segmented } from "antd";
import type { XFlowEditorAppearance } from "../theme";

/**
 * The baseline's theme trigger (#i-theme) is a half-filled circle. AntD has no
 * contrast glyph, and its paint-bucket icon reads as a colour picker rather
 * than the light/dark switch this trigger opens.
 */
export function ThemeContrastIcon(): React.ReactElement {
  return (
    <svg aria-hidden="true" className="xflow-editor-theme-glyph" viewBox="0 0 24 24">
      <circle cx="12" cy="12" r="8.5" />
      <path d="M12 3.5v17a8.5 8.5 0 0 0 0-17z" fill="currentColor" />
    </svg>
  );
}

export function ThemeSettings({
  appearance,
  layoutPolicy,
  onAppearanceChange,
  onLayoutPolicyChange
}: {
  appearance: XFlowEditorAppearance;
  layoutPolicy: LayoutPolicy;
  onAppearanceChange: (appearance: XFlowEditorAppearance) => void;
  onLayoutPolicyChange: (policy: LayoutPolicy) => void;
}): React.ReactElement {
  const segmentedClassNames = {
    icon: "xflow-editor-theme-segmented__icon",
    item: "xflow-editor-theme-segmented__item",
    label: "xflow-editor-theme-segmented__label",
    root: "xflow-editor-theme-segmented__root"
  };
  return (
    <div className="xflow-editor-theme-settings">
      <div className="xflow-editor-theme-settings__row">
        <div>
          <span className="xflow-editor-theme-settings__label">颜色模式</span>
          <span className="xflow-editor-theme-settings__hint">仅在当前编辑器会话生效</span>
        </div>
        <Segmented
          aria-label="颜色模式"
          classNames={segmentedClassNames}
          rootClassName="xflow-editor-theme-segmented"
          options={[
            { icon: <ThemeIcon />, label: "浅色", value: "light" },
            { icon: <ThemeIcon style={{ transform: "rotate(180deg)" }} />, label: "深色", value: "dark" },
            { icon: <GearIcon />, label: "跟随系统", value: "system" }
          ]}
          value={appearance}
          onChange={(nextAppearance) => onAppearanceChange(nextAppearance as XFlowEditorAppearance)}
        />
      </div>
      <div className="xflow-editor-theme-settings__row">
        <div>
          <span className="xflow-editor-theme-settings__label">布局</span>
          <span className="xflow-editor-theme-settings__hint">自动布局随宽度适配，沉浸布局固定为紧凑工作台</span>
        </div>
        {/* Same Segmented contract as 颜色模式: a radiogroup of one choice. */}
        <Segmented
          aria-label="布局"
          classNames={segmentedClassNames}
          rootClassName="xflow-editor-theme-segmented"
          options={[
            { label: "自动布局", value: "auto" },
            { label: "沉浸布局", value: "compact" }
          ]}
          value={layoutPolicy}
          onChange={(nextLayout) => onLayoutPolicyChange(nextLayout as LayoutPolicy)}
        />
      </div>
    </div>
  );
}
