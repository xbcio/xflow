import { Button, Tooltip } from "antd";
import { LinkIcon } from "@xflow/icons";
import { NodeCategoryIcon } from "./categoryIcon";
import * as React from "react";
import { STARTER_TEMPLATES, type StarterTemplate } from "./emptyTemplates";
import { editorTooltipClassNames } from "./shared";

/**
 * §6.2 empty canvas: shown only while the workflow has no nodes, centred on the
 * canvas (the preview places it and keeps the pane a drop target around it).
 * EL-14: besides the trigger pick, three starter templates insert a small
 * definition through the ordinary draft commit (one undo entry), plus the
 * keyboard path and the (unwired) DSL import.
 */
export function EmptyCanvasCard({ editable, onPickTemplate, onPickTrigger }: {
  editable: boolean;
  onPickTemplate: (template: StarterTemplate) => void;
  onPickTrigger: () => void;
}): React.ReactElement {
  return (
    <div className="xflow-editor-empty-canvas">
      <span className="xflow-editor-empty-canvas__icon" data-cat="trigger"><LinkIcon /></span>
      <h2 className="xflow-editor-empty-canvas__title">添加触发器开始</h2>
      <p className="xflow-editor-empty-canvas__text">从 Webhook、Cron、Kafka 等入口开始，或导入已有 DSL。</p>
      {editable ? (
        <>
          <div className="xflow-editor-empty-canvas__actions">
            <Button size="small" type="primary" onClick={onPickTrigger}>选择触发器</Button>
            <Tooltip classNames={editorTooltipClassNames} title="未接入">
              <span className="xflow-editor-disabled-control">
                <Button disabled size="small">导入 DSL</Button>
              </span>
            </Tooltip>
          </div>
          <div aria-label="起步模板" className="xflow-editor-empty-canvas__templates">
            {STARTER_TEMPLATES.map((template) => (
              <button
                className="xflow-editor-empty-canvas__template"
                key={template.id}
                type="button"
                onClick={() => onPickTemplate(template)}
              >
                <span className="xflow-editor-empty-canvas__template-head">
                  <NodeCategoryIcon size="sm" type={template.nodes[0]?.type} />
                  <span className="xflow-editor-empty-canvas__template-title">{template.title}</span>
                </span>
                <span className="xflow-editor-empty-canvas__template-text">{template.description}</span>
              </button>
            ))}
          </div>
          <p className="xflow-editor-empty-canvas__hint">从左侧节点库拖入，或按 A 添加节点 · ⌘K 搜索</p>
        </>
      ) : null}
    </div>
  );
}
