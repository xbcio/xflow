import type { PlacementRect } from "./panels/placement";
import type { WorkflowNode } from "@xflow/core";
import { defaultNodeBox } from "./panels/autoLayout";
import { nodeKey } from "./panels/workflowOps";

/** The rendered size of one node's card, or undefined while it has not been laid out. */
export function measuredNodeSize(node: WorkflowNode, index: number): { width: number; height: number } | undefined {
  const key = nodeKey(node, index).replace(/["\\]/g, "\\$&");
  const element = document.querySelector<HTMLElement>(`.xflow-editor .react-flow__node[data-id="${key}"]`);
  const width = element?.offsetWidth ?? 0;
  const height = element?.offsetHeight ?? 0;
  return width > 0 && height > 0 ? { width, height } : undefined;
}

/** The canvas box of one node: its draft position plus the rendered card's own size. */
export function measuredNodeBox(node: WorkflowNode, index: number): PlacementRect {
  return {
    x: node.position?.x ?? 0,
    y: node.position?.y ?? 0,
    ...(measuredNodeSize(node, index) ?? defaultNodeBox)
  };
}
