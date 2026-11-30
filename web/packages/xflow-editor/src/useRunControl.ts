import * as React from "react";
import type { RuntimeSnapshot, WorkflowDef } from "@xflow/core";
import { errorMessage } from "./errorMessage";
import { operationStatusFromRuntime } from "./operationStatus";
import { nodeKey, nodeName } from "./panels/workflowOps";
import type { XFlowRunOptions } from "./panels/runParamsDialog";

interface UseRunControlParams {
  onRun?: (value: WorkflowDef, options?: XFlowRunOptions) => Promise<RuntimeSnapshot> | RuntimeSnapshot;
  onRunNode?: (
    value: WorkflowDef,
    options: { node: string; mode: "from" | "to" }
  ) => Promise<RuntimeSnapshot> | RuntimeSnapshot;
  latestDraftRef: React.MutableRefObject<WorkflowDef>;
  valueEpochRef: React.MutableRefObject<number>;
  blockedByParameterDraft: (action: "保存" | "运行" | "发布") => boolean;
  revealDock: () => void;
  setLocalRuntime: React.Dispatch<React.SetStateAction<RuntimeSnapshot | undefined>>;
  setOperationStatus: React.Dispatch<React.SetStateAction<string>>;
  setOperationError: React.Dispatch<React.SetStateAction<string | undefined>>;
}

/**
 * The in-flight run guard plus the two run entry points (whole workflow and
 * one node's slice). Both read the draft through `latestDraftRef` and drop a
 * result whose `valueEpochRef` moved while it was in flight.
 */
export function useRunControl({
  onRun,
  onRunNode,
  latestDraftRef,
  valueEpochRef,
  blockedByParameterDraft,
  revealDock,
  setLocalRuntime,
  setOperationStatus,
  setOperationError
}: UseRunControlParams) {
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
  }, [latestDraftRef, onRun, revealDock, setLocalRuntime, setOperationError, setOperationStatus, valueEpochRef]);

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
  }, [blockedByParameterDraft, latestDraftRef, onRunNode, revealDock, setLocalRuntime, setOperationError, setOperationStatus, valueEpochRef]);

  return { running, startRun, runNode };
}
