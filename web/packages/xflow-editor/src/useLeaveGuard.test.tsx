import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { WorkflowDef } from "@xflow/core";
import { XFlowEditor } from "./index";

const workflow: WorkflowDef = {
  id: "wf-guard",
  name: "Guard",
  nodes: [
    { name: "start", type: "xflow.start", kind: "trigger" },
    { name: "worker", type: "xflow.function", parameters: { a: 1 } }
  ],
  connections: { start: { main: [{ node: "worker" }] } }
};

/** Fires beforeunload and reports whether a listener asked to block it. */
const unloadPrevented = (): boolean => {
  const event = new Event("beforeunload", { cancelable: true });
  window.dispatchEvent(event);
  return event.defaultPrevented;
};

const inspector = () => screen.getByRole("region", { name: /^(属性|工作流设置)$/ });

const renameWorker = (name: string, from = "worker") => {
  const node = document.querySelector<HTMLElement>(`.xflow-preview-node__select[aria-label^="${from} 节点 "]`);
  if (!node) throw new Error("worker node not found");
  fireEvent.click(node);
  const field = within(inspector()).getByLabelText(/^节点名称/);
  fireEvent.change(field, { target: { value: name } });
  fireEvent.blur(field);
};

const undo = () =>
  fireEvent.click(within(screen.getByRole("toolbar", { name: "画布工具" })).getByRole("button", { name: "撤销" }));

afterEach(() => vi.restoreAllMocks());

describe("browser leave guard", () => {
  it("does not block unload without edits", () => {
    render(<XFlowEditor value={workflow} onSave={vi.fn()} />);
    expect(unloadPrevented()).toBe(false);
  });

  it("blocks unload after an edit and sets the legacy returnValue", () => {
    render(<XFlowEditor value={workflow} onSave={vi.fn()} />);
    renameWorker("executor");
    const event = new Event("beforeunload", { cancelable: true });
    // jsdom's legacy Event.returnValue coerces to boolean, so observe the assignment itself.
    const assigned = vi.fn();
    Object.defineProperty(event, "returnValue", { set: assigned, get: () => true, configurable: true });
    window.dispatchEvent(event);
    expect(event.defaultPrevented).toBe(true);
    expect(assigned).toHaveBeenCalledWith("");
  });

  it("stops blocking once undo returns to the baseline", () => {
    render(<XFlowEditor value={workflow} onSave={vi.fn()} />);
    renameWorker("executor");
    expect(unloadPrevented()).toBe(true);
    undo();
    expect(unloadPrevented()).toBe(false);
  });

  it("stops blocking after a successful save", async () => {
    const onSave = vi.fn(async (next: WorkflowDef) => next);
    render(<XFlowEditor value={workflow} onSave={onSave} />);
    renameWorker("executor");
    expect(unloadPrevented()).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "保存" }));
    await waitFor(() => expect(onSave).toHaveBeenCalledTimes(1));
    await waitFor(() => expect(unloadPrevented()).toBe(false));
  });

  it("blocks for an unparseable parameters draft the change count has not seen", () => {
    render(<XFlowEditor value={workflow} onSave={vi.fn()} />);
    const node = document.querySelector<HTMLElement>('.xflow-preview-node__select[aria-label^="worker 节点 "]');
    fireEvent.click(node as HTMLElement);
    const panel = inspector();
    const toggle = within(panel).getByRole("button", { name: "以 JSON 编辑参数" });
    if (toggle.getAttribute("aria-pressed") !== "true") fireEvent.click(toggle);
    fireEvent.change(within(panel).getByLabelText("参数 JSON"), { target: { value: "{ broken" } });
    expect(unloadPrevented()).toBe(true);
  });

  it("does not block in read-only mode", () => {
    render(<XFlowEditor value={workflow} readOnlyReason="无写权限" />);
    expect(unloadPrevented()).toBe(false);
  });

  it("does not block in a historical version", () => {
    const { rerender } = render(<XFlowEditor value={workflow} onSave={vi.fn()} />);
    renameWorker("executor");
    expect(unloadPrevented()).toBe(true);
    rerender(<XFlowEditor value={{ ...workflow, version: "1" }} historicalVersion="1" />);
    expect(unloadPrevented()).toBe(false);
  });

  it("keeps blocking in the runs view", () => {
    const { rerender } = render(<XFlowEditor value={workflow} onSave={vi.fn()} />);
    renameWorker("executor");
    rerender(<XFlowEditor value={workflow} mode="runs" onSave={vi.fn()} />);
    expect(unloadPrevented()).toBe(true);
  });

  it("registers once across edits and removes the listener on unmount", () => {
    const add = vi.spyOn(window, "addEventListener");
    const remove = vi.spyOn(window, "removeEventListener");
    const { unmount } = render(<XFlowEditor value={workflow} onSave={vi.fn()} />);
    renameWorker("executor");
    renameWorker("executor2", "executor");
    const adds = add.mock.calls.filter(([type]) => type === "beforeunload").length;
    expect(adds).toBe(1);
    unmount();
    expect(remove.mock.calls.filter(([type]) => type === "beforeunload").length).toBe(1);
    expect(unloadPrevented()).toBe(false);
  });
});
