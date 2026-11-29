package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/sdk/xflow"
	"github.com/xbcio/xflow/types"
)

func newRunCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Inspect and control execution instances",
		Long: `Inspect and control execution instances by execution ID.

Use "xflow workflow run <wf-id>" to create an execution; every command here
addresses an existing <run-id>.`,
	}
	cmd.AddCommand(newRunListCommand(a))
	cmd.AddCommand(newRunGetCommand(a))
	cmd.AddCommand(newRunStatsCommand(a))
	cmd.AddCommand(newRunWaitCommand(a))
	cmd.AddCommand(newRunWatchCommand(a))
	cmd.AddCommand(newRunSignalCommand(a))
	cmd.AddCommand(newRunRevokeCommand(a))
	cmd.AddCommand(newRunCancelCommand(a))
	cmd.AddCommand(newRunPauseCommand(a))
	cmd.AddCommand(newRunResumeCommand(a))
	cmd.AddCommand(newRunRerunCommand(a))
	cmd.AddCommand(newRunChildrenCommand(a))
	cmd.AddCommand(newRunCallbackCommand(a))
	return cmd
}

func newRunCallbackCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "callback",
		Short: "Manage one-time resume callback URLs",
	}
	cmd.AddCommand(newRunCallbackCreateCommand(a))
	return cmd
}

func newRunCallbackCreateCommand(a *app) *cobra.Command {
	var node, signalName string
	var ttl time.Duration
	cmd := &cobra.Command{
		Use:   "create <run-id> --node <node>",
		Short: "Mint a one-time signed resume callback URL",
		Long: `Mint a signed URL that delivers one signal to a waiting node.

The URL is single-use: the first successful POST consumes its nonce, and every
replay is refused. The token is a credential — do not log it or share it beyond
the callback sender.`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if node == "" {
				return usageError("--node is required", "Pass the waiting node's name, e.g. --node wait_approval.")
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			res, err := remote.CreateResumeCallback(cmd.Context(), types.ExecutionID(args[0]), node, signalName, ttl)
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(res)
		},
	}
	cmd.Flags().StringVar(&node, "node", "", "Waiting node the callback resumes (required)")
	cmd.Flags().StringVar(&signalName, "signal", "", "Signal name (default: resolve the node's own signal)")
	cmd.Flags().DurationVar(&ttl, "ttl", time.Hour, "Token lifetime (maximum 168h)")
	return cmd
}

func newRunChildrenCommand(a *app) *cobra.Command {
	var limit, page int
	cmd := &cobra.Command{
		Use:   "children <run-id>",
		Short: "List an execution's child executions",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			q := url.Values{}
			if limit > 0 {
				q.Set("page_size", fmt.Sprint(limit))
			}
			if page > 0 {
				q.Set("page", fmt.Sprint(page))
			}
			out, err := client.get(cmd.Context(), "/v1/executions/"+url.PathEscape(args[0])+"/children", q)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().IntVar(&limit, "limit", 0, "Page size")
	cmd.Flags().IntVar(&page, "page", 0, "1-based page number")
	return cmd
}

func newRunListCommand(a *app) *cobra.Command {
	var workflow string
	var statuses []string
	var limit, page int
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List executions",
		Args:    noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			q := url.Values{}
			if workflow != "" {
				q.Set("workflow_id", workflow)
			}
			for _, status := range statuses {
				for _, part := range strings.Split(status, ",") {
					part = strings.TrimSpace(part)
					if part != "" {
						q.Add("status", part)
					}
				}
			}
			if limit > 0 {
				q.Set("page_size", fmt.Sprint(limit))
			}
			if page > 0 {
				q.Set("page", fmt.Sprint(page))
			}
			out, err := client.get(cmd.Context(), "/v1/executions", q)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().StringVar(&workflow, "workflow", "", "Filter by workflow ID")
	cmd.Flags().StringArrayVar(&statuses, "status", nil, "Filter by lifecycle status (repeatable or comma-separated)")
	cmd.Flags().IntVar(&limit, "limit", 0, "Page size")
	cmd.Flags().IntVar(&page, "page", 0, "1-based page number")
	return cmd
}

func newRunGetCommand(a *app) *cobra.Command {
	var nodes, include string
	var onlyFailed bool
	cmd := &cobra.Command{
		Use:   "get <run-id>",
		Short: "Inspect one execution and its nodes",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			q := url.Values{}
			if nodes != "" {
				q.Set("nodes", nodes)
			}
			if include != "" {
				q.Set("include", include)
			}
			out, err := client.get(cmd.Context(), "/v1/executions/"+url.PathEscape(args[0]), q)
			if err != nil {
				return err
			}
			if onlyFailed {
				out = filterFailedNodes(out)
			}
			return a.emit(out)
		},
	}
	cmd.Flags().StringVar(&nodes, "nodes", "", "Comma-separated node names to include")
	cmd.Flags().StringVar(&include, "include", "", "Extra projections (comma-separated, e.g. inputs,history)")
	cmd.Flags().BoolVar(&onlyFailed, "only-failed", false, "Keep only failed node rows")
	return cmd
}

func filterFailedNodes(value any) any {
	m, ok := value.(map[string]any)
	if !ok {
		return value
	}
	nodes, ok := m["nodes"].([]any)
	if !ok {
		return value
	}
	filtered := make([]any, 0, len(nodes))
	for _, item := range nodes {
		n, ok := item.(map[string]any)
		if !ok {
			continue
		}
		status, _ := n["status"].(string)
		if status == string(types.NodeStatusFailed) || status == string(types.NodeStatusCanceled) {
			filtered = append(filtered, item)
		}
	}
	m["nodes"] = filtered
	return m
}

func newRunStatsCommand(a *app) *cobra.Command {
	var since, until, bucket, workflow string
	cmd := &cobra.Command{
		Use:   "stats",
		Short: "Aggregate executions by status over a time window",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			now := time.Now().UTC()
			start := now.Add(-24 * time.Hour)
			end := now
			var err error
			if since != "" {
				start, err = time.Parse(time.RFC3339, since)
				if err != nil {
					return usageError("--since must be RFC3339", "Example: 2026-11-26T00:00:00Z")
				}
			}
			if until != "" {
				end, err = time.Parse(time.RFC3339, until)
				if err != nil {
					return usageError("--until must be RFC3339", "Example: 2026-11-27T00:00:00Z")
				}
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			stats, err := remote.GetExecutionStats(cmd.Context(), xflow.RemoteExecutionStatsQuery{
				CreatedAfter: start, CreatedBefore: end,
				WorkflowID: types.WorkflowID(workflow), Bucket: bucket,
			})
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(stats)
		},
	}
	cmd.Flags().StringVar(&since, "since", "", "RFC3339 lower bound (default: 24h ago)")
	cmd.Flags().StringVar(&until, "until", "", "RFC3339 upper bound (default: now)")
	cmd.Flags().StringVar(&bucket, "bucket", "", "Histogram bucket: 5m, 1h or 1d")
	cmd.Flags().StringVar(&workflow, "workflow", "", "Filter by workflow ID")
	return cmd
}

func newRunWaitCommand(a *app) *cobra.Command {
	var timeout time.Duration
	var until string
	var exitStatus bool
	cmd := &cobra.Command{
		Use:   "wait <run-id>",
		Short: "Wait for a terminal or suspended state",
		Long: `Wait for an execution to reach a terminal state, or any node to suspend.

The HTTP client timeout is raised automatically above the wait duration and
long waits are chunked into server holds of at most 10 minutes. A timeout
still prints the execution id and exits 6.`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if timeout <= 0 {
				return usageError("--timeout must be positive", "Example: --timeout 60s")
			}
			if until == "" {
				until = "terminal"
			}
			if until != "terminal" && until != "suspended" {
				return usageError("--until must be terminal or suspended", "")
			}
			detail, timedOut, err := a.waitForRun(cmd, args[0], timeout, until)
			if err != nil {
				return err
			}
			if timedOut {
				if err := a.emit(map[string]any{"execution_id": args[0], "timed_out": true}); err != nil {
					return err
				}
				return exitErrorf(exitWaitTimeout, "wait_timeout", "execution %s did not reach %s within %s", args[0], until, timeout)
			}
			if err := a.emit(detail); err != nil {
				return err
			}
			if exitStatus {
				return exitStatusError(args[0], detail)
			}
			return nil
		},
	}
	cmd.Flags().DurationVar(&timeout, "timeout", 60*time.Second, "Total wait budget")
	cmd.Flags().StringVar(&until, "until", "terminal", "Return condition: terminal or suspended")
	cmd.Flags().BoolVar(&exitStatus, "exit-status", false, exitStatusHelp)
	return cmd
}

// exitStatusHelp is the shared --exit-status help text.
const exitStatusHelp = "Exit 9 when the execution ended in a terminal non-success status (failed, canceled, timeout)"

// exitStatusError implements --exit-status for run wait and workflow run
// --wait. Only a terminal non-success status is a failure: a non-terminal
// status, such as a suspended run returned by --until suspended, is not.
func exitStatusError(runID string, detail any) error {
	m, ok := detail.(map[string]any)
	if !ok {
		return nil
	}
	status, _ := m["status"].(string)
	st := types.ExecutionStatus(status)
	if !types.IsTerminalExecutionStatus(st) || st == types.ExecutionStatusSuccess {
		return nil
	}
	return exitErrorf(exitRunFailed, "execution_not_successful", "execution %s finished with status %s", runID, status)
}

// waitRetryBackoff is the initial and maximum sleep between retries of a
// transient wait failure. Tests shorten it.
var (
	waitRetryInitial = time.Second
	waitRetryMax     = 10 * time.Second
)

// waitForRun long-polls the wait route. Each request is bounded by the
// remaining budget and at most the server's 10-minute hold cap.
func (a *app) waitForRun(cmd *cobra.Command, runID string, timeout time.Duration, until string) (any, bool, error) {
	client, err := a.api()
	if err != nil {
		return nil, false, err
	}
	client.requestTimeout = 0 // this helper owns the budget
	deadline := time.Now().Add(timeout)
	backoff := waitRetryInitial
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, true, nil
		}
		hold := remaining
		if hold > 10*time.Minute {
			hold = 10 * time.Minute
		}
		reqCtx, cancel := context.WithTimeout(cmd.Context(), hold+10*time.Second)
		q := url.Values{}
		q.Set("timeout", hold.Round(time.Second).String())
		q.Set("until", until)
		raw, status, err := client.callRaw(reqCtx, "GET", "/v1/executions/"+url.PathEscape(runID)+"/wait", q, nil, nil)
		cancel()
		if err != nil {
			if cmd.Context().Err() != nil {
				return nil, false, fromRemoteError(cmd.Context().Err())
			}
			if time.Now().After(deadline) {
				return nil, true, nil
			}
			// A transient failure (5xx, network) must not forfeit the rest of
			// the wait budget: back off and poll again until the deadline.
			var cliErr *cliError
			if !errors.As(err, &cliErr) || !cliErr.Retryable {
				return nil, false, err
			}
			sleep := backoff
			if left := time.Until(deadline); sleep > left {
				sleep = left
			}
			if sleep > 0 {
				timer := time.NewTimer(sleep)
				select {
				case <-cmd.Context().Done():
					timer.Stop()
					return nil, false, fromRemoteError(cmd.Context().Err())
				case <-timer.C:
				}
			}
			if backoff *= 2; backoff > waitRetryMax {
				backoff = waitRetryMax
			}
			continue
		}
		backoff = waitRetryInitial
		if status == 202 {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.UseNumber()
		var detail any
		if err := dec.Decode(&detail); err != nil {
			return nil, false, &cliError{Code: exitServer, Kind: "decode_error", Message: "decode wait response: " + err.Error()}
		}
		return detail, false, nil
	}
}

func newRunWatchCommand(a *app) *cobra.Command {
	var lastEventID string
	cmd := &cobra.Command{
		Use:   "watch <run-id>",
		Short: "Stream an execution's node and lifecycle events",
		Long: `Stream node and execution events as they happen (Server-Sent Events).

Each event is written as one JSON line. The command exits when the execution
reaches a terminal status or on SIGINT. Reconnect after a disconnect with
--last-event-id <id> to resume strictly after the last event you received.

Output is always JSONL: -o auto (the default) and -o jsonl are accepted; another
explicit output format is a usage error.`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			switch a.outputFormat {
			case "auto", "jsonl":
			default:
				return usageError(fmt.Sprintf("run watch streams JSONL, not %q", a.outputFormat), "Use -o jsonl or -o auto.")
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()

			// SIGINT ends the stream cleanly (exit 0), the same way a terminal
			// execution event does.
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			events, err := remote.StreamExecutionEvents(ctx, types.ExecutionID(args[0]), lastEventID)
			if err != nil {
				return fromRemoteError(err)
			}
			encoder := json.NewEncoder(a.stdout)
			var lastID string
			terminal := false
			for event := range events {
				lastID = event.ID
				if err := encoder.Encode(event); err != nil {
					return &cliError{Code: exitServer, Kind: "output_error", Message: "write event: " + err.Error(), Cause: err}
				}
				if event.IsTerminalExecution() {
					terminal = true
					break
				}
			}
			// A closed channel with no terminal event and no signal means the
			// stream dropped; exiting 0 would read as "execution finished".
			if !terminal && ctx.Err() == nil {
				return &cliError{
					Code: exitServer, Kind: "stream_interrupted", Retryable: true,
					Message: "event stream ended before the execution reached a terminal status",
					Details: map[string]any{"last_event_id": lastID},
					Hint:    "Reconnect with `xflow run watch <id> --last-event-id <last_event_id>`.",
				}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&lastEventID, "last-event-id", "", "Resume strictly after this stream event id")
	return cmd
}

func newRunSignalCommand(a *app) *cobra.Command {
	var dataFlags []string
	var dataFile, idempotencyKey string
	cmd := &cobra.Command{
		Use:   "signal <run-id> <name>",
		Short: "Deliver a named signal to a suspended execution",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			data := map[string]any{}
			if dataFile != "" {
				source := dataFile
				if source != "-" {
					source = "@" + source
				}
				doc, err := a.readDocumentArg("--data-file", source)
				if err != nil {
					return err
				}
				for k, v := range doc {
					data[k] = v
				}
			}
			inline, err := parseAssignments(dataFlags)
			if err != nil {
				return err
			}
			for k, v := range inline {
				data[k] = v
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			res, err := remote.SignalWithIdempotencyKey(cmd.Context(), types.ExecutionID(args[0]), args[1], data, idempotencyKey)
			if err != nil {
				return fromRemoteError(err)
			}
			if a.outputFormat == "quiet" {
				return nil
			}
			return a.emit(res)
		},
	}
	cmd.Flags().StringArrayVarP(&dataFlags, "data", "d", nil, "Signal data k=v or k:=<json> (repeatable)")
	cmd.Flags().StringVar(&dataFile, "data-file", "", "Signal data object file, or '-' for stdin")
	cmd.Flags().StringVar(&idempotencyKey, "idempotency-key", "", "Idempotency key for safe retries")
	return cmd
}

func newRunRevokeCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "revoke <run-id> <name>",
		Short: "Revoke a buffered signal that has not been consumed",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			if err := remote.RevokeSignal(cmd.Context(), types.ExecutionID(args[0]), args[1]); err != nil {
				return fromRemoteError(err)
			}
			if a.outputFormat == "quiet" {
				return nil
			}
			return a.emit(map[string]any{"execution_id": args[0], "signal": args[1], "revoked": true})
		},
	}
}

func newRunCancelCommand(a *app) *cobra.Command {
	return newRunControlCommand(a, "cancel", "canceled")
}

func newRunPauseCommand(a *app) *cobra.Command {
	return newRunControlCommand(a, "pause", "paused")
}

func newRunResumeCommand(a *app) *cobra.Command {
	return newRunControlCommand(a, "resume", "resumed")
}

func newRunControlCommand(a *app, verb, resultStatus string) *cobra.Command {
	return &cobra.Command{
		Use:   verb + " <run-id>",
		Short: capitalize(verb) + " one execution",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			var runErr error
			id := types.ExecutionID(args[0])
			switch verb {
			case "cancel":
				runErr = remote.Cancel(cmd.Context(), id)
			case "pause":
				runErr = remote.Pause(cmd.Context(), id)
			case "resume":
				runErr = remote.Resume(cmd.Context(), id)
			}
			if runErr != nil {
				return fromRemoteError(runErr)
			}
			if a.outputFormat == "quiet" {
				return nil
			}
			return a.emit(map[string]any{"execution_id": args[0], "status": resultStatus})
		},
	}
}

func newRunRerunCommand(a *app) *cobra.Command {
	var from, idempotencyKey, workflowVersion, overrideParams string
	var includeSuccess bool
	var overrideParamsKV, patchNodes []string
	cmd := &cobra.Command{
		Use:   "rerun <run-id> --from <node>",
		Short: "Derive a new execution starting at a node",
		Long: `Derive a new execution from a terminal one, starting at a node.

Everything upstream of --from is copied from the source execution; the node and
everything downstream run again. The source execution is never modified.

Supplying ancestor results (--patch-node), overriding params (--override-param /
--override-params) or running another version (--workflow-version) requires the
execution.rerun.patch scope; approval, wait, trigger and private-output nodes can
never be patched.`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if from == "" {
				return usageError("--from is required", "Pass the node the new execution starts at, e.g. --from call_payment.")
			}
			overrides := map[string]any{}
			if overrideParams != "" {
				doc, err := a.readDocumentArg("--override-params", overrideParams)
				if err != nil {
					return err
				}
				for k, v := range doc {
					overrides[k] = v
				}
			}
			if len(overrideParamsKV) > 0 {
				kv, err := parseAssignments(overrideParamsKV)
				if err != nil {
					return err
				}
				for k, v := range kv {
					overrides[k] = v
				}
			}
			patches := map[string]engine.PatchedNodeOutput{}
			for _, raw := range patchNodes {
				node, patch, err := a.parsePatchNode(raw)
				if err != nil {
					return err
				}
				patches[node] = patch
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			var opts []xflow.RerunOption
			if includeSuccess {
				opts = append(opts, xflow.RerunIncludeSuccess())
			}
			if idempotencyKey != "" {
				opts = append(opts, xflow.RerunIdempotencyKey(idempotencyKey))
			}
			if len(patches) > 0 {
				opts = append(opts, xflow.RerunPatchNodeOutputs(patches))
			}
			if len(overrides) > 0 {
				opts = append(opts, xflow.RerunOverrideParams(overrides))
			}
			if workflowVersion != "" {
				opts = append(opts, xflow.RerunWorkflowVersion(workflowVersion))
			}
			res, err := remote.Rerun(cmd.Context(), types.ExecutionID(args[0]), from, opts...)
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(map[string]any{
				"execution_id":   res.ExecutionID,
				"queued":         res.Queued,
				"queue_position": res.QueuePosition,
				"duplicate":      res.Duplicate,
				"patched_nodes":  res.PatchedNodes,
			})
		},
	}
	cmd.Flags().StringVar(&from, "from", "", "Node the new execution starts at (required)")
	cmd.Flags().BoolVar(&includeSuccess, "include-success", false, "Accept a successful execution as the rerun source")
	cmd.Flags().StringVar(&idempotencyKey, "idempotency-key", "", "Idempotency key for safe retries")
	cmd.Flags().StringVar(&workflowVersion, "workflow-version", "", "Rerun against this published version of the parent's workflow")
	cmd.Flags().StringArrayVar(&overrideParamsKV, "override-param", nil, "Override one param: key=value or key:=<json> (repeatable)")
	cmd.Flags().StringVar(&overrideParams, "override-params", "", "Override params as a JSON/YAML object, @file or - for stdin")
	cmd.Flags().StringArrayVar(&patchNodes, "patch-node", nil, "Supply an ancestor result: node=<json|@file> (repeatable; object may carry port/output)")
	return cmd
}

// parsePatchNode parses one --patch-node assignment. The value is a JSON/YAML
// document (inline, @file, or a literal after :=) that is either a bare output
// object or a {"port": "...", "output": {...}} envelope. A bare object that
// happens to contain a "port" key uses that key as the port and treats the rest
// as output, matching the envelope without forcing callers to nest.
func (a *app) parsePatchNode(raw string) (string, engine.PatchedNodeOutput, error) {
	node, value, err := splitKV(raw)
	if err != nil {
		return "", engine.PatchedNodeOutput{}, err
	}
	var doc map[string]any
	switch typed := value.(type) {
	case string:
		data, err := a.readRawArg("--patch-node", typed)
		if err != nil {
			return "", engine.PatchedNodeOutput{}, err
		}
		decoded, err := decodeDocument(data)
		if err != nil {
			return "", engine.PatchedNodeOutput{}, usageWithCause("parse --patch-node", err)
		}
		m, ok := decoded.(map[string]any)
		if !ok {
			return "", engine.PatchedNodeOutput{}, usageError("--patch-node must be a JSON/YAML object", "")
		}
		doc = m
	case map[string]any:
		doc = typed
	default:
		return "", engine.PatchedNodeOutput{}, usageError(
			fmt.Sprintf("--patch-node %s must be a JSON/YAML object", node), "")
	}
	patch := engine.PatchedNodeOutput{}
	if out, ok := doc["output"]; ok {
		output, ok := out.(map[string]any)
		if !ok {
			return "", engine.PatchedNodeOutput{}, usageError("--patch-node output must be an object", "")
		}
		patch.Output = output
		if port, ok := doc["port"].(string); ok {
			patch.Port = port
		}
		return node, patch, nil
	}
	output := make(map[string]any, len(doc))
	for k, v := range doc {
		if k == "port" {
			if port, ok := v.(string); ok {
				patch.Port = port
				continue
			}
		}
		output[k] = v
	}
	patch.Output = output
	return node, patch, nil
}

func newOverviewCommand(a *app) *cobra.Command {
	var window string
	cmd := &cobra.Command{
		Use:   "overview",
		Short: "Show the tenant dashboard KPI overview",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			raw, err := remote.GetOverview(cmd.Context(), window)
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(raw)
		},
	}
	cmd.Flags().StringVar(&window, "window", "", "Window: 24h (default) or 7d")
	return cmd
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
