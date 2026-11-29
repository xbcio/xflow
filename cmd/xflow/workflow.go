package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/xbcio/xflow/sdk/xflow"
	"github.com/xbcio/xflow/types"
)

func newWorkflowCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "workflow",
		Aliases: []string{"wf"},
		Short:   "Manage workflow definitions and run them",
		Long: `Manage workflow definitions by workflow ID.

Subcommands that address a workflow take a <wf-id>, never an execution ID.
Use "xflow run ..." to control an execution instance and "xflow workflow run"
to trigger one.`,
	}
	cmd.AddCommand(newWorkflowListCommand(a))
	cmd.AddCommand(newWorkflowGetCommand(a))
	cmd.AddCommand(newWorkflowValidateCommand(a))
	cmd.AddCommand(newWorkflowApplyCommand(a))
	cmd.AddCommand(newWorkflowDeleteCommand(a))
	cmd.AddCommand(newWorkflowVersionsCommand(a))
	cmd.AddCommand(newWorkflowRollbackCommand(a))
	cmd.AddCommand(newWorkflowDraftCommand(a))
	cmd.AddCommand(newWorkflowRunCommand(a))
	cmd.AddCommand(newWorkflowScheduleCommand(a))
	return cmd
}

func newWorkflowListCommand(a *app) *cobra.Command {
	var query string
	var limit, page int
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List workflow definitions",
		Args:    noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			pageData, err := remote.ListWorkflows(cmd.Context(), xflow.RemoteWorkflowQuery{
				Q: query, Page: page, PageSize: limit,
			})
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(map[string]any{"list": pageData.Workflows, "total": pageData.Total})
		},
	}
	cmd.Flags().StringVar(&query, "query", "", "Search query")
	cmd.Flags().IntVar(&limit, "limit", 0, "Page size")
	cmd.Flags().IntVar(&page, "page", 0, "1-based page number")
	return cmd
}

func newWorkflowGetCommand(a *app) *cobra.Command {
	var view, version string
	cmd := &cobra.Command{
		Use:   "get <wf-id>",
		Short: "Read one workflow (default: lightweight summary)",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			switch view {
			case "summary", "def", "full":
			default:
				return usageError(fmt.Sprintf("invalid --view %q", view), "Use summary, def or full.")
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			var raw json.RawMessage
			if version != "" {
				raw, err = remote.GetWorkflowVersion(cmd.Context(), types.WorkflowID(args[0]), version)
			} else {
				raw, err = remote.GetWorkflow(cmd.Context(), types.WorkflowID(args[0]), view)
			}
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(raw)
		},
	}
	cmd.Flags().StringVar(&view, "view", "summary", "Projection: summary, def or full")
	cmd.Flags().StringVar(&version, "version", "", "Read a specific published version")
	return cmd
}

func newWorkflowValidateCommand(a *app) *cobra.Command {
	var file string
	var strict bool
	cmd := &cobra.Command{
		Use:   "validate [<file|->]",
		Short: "Validate a workflow definition without saving it",
		Long: `Validate a workflow definition through POST /v1/workflows/validate.

Nothing is written: no registry record, no execution. The response carries
compile diagnostics, ParamSpec findings and warnings; an invalid definition
exits with code 2 and the full report is available in the error details.

The file may be YAML or JSON. Pass - as the path (or using -f -) to read from
stdin. --strict defaults to true and adds closed-object checks.`,
		Args: rangeArgs(0, 1),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := file
			if len(args) == 1 {
				if target != "" && target != args[0] {
					return usageError("positional file and -f/--file disagree", "Pass the file once.")
				}
				target = args[0]
			}
			if target == "" {
				return usageError("a workflow file is required", "Use `xflow workflow validate -f <file|->` or `xflow workflow validate <file|->`.")
			}
			docMap, err := a.readDocumentFile("workflow definition", target)
			if err != nil {
				return err
			}
			def, err := mapToWorkflowDef(docMap)
			if err != nil {
				return usageWithCause("parse workflow definition", err)
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			raw, err := remote.ValidateWorkflowStrict(cmd.Context(), def, strict)
			if err != nil {
				return fromRemoteError(err)
			}
			payload, err := decodeJSONValue(raw)
			if err != nil {
				return &cliError{Code: exitServer, Kind: "decode_error", Message: "decode validation response: " + err.Error(), Cause: err}
			}
			valid, _ := payload.(map[string]any)["valid"].(bool)
			if !valid {
				return &cliError{
					Code:    exitUsage,
					Kind:    "workflow_invalid",
					Message: "workflow is invalid",
					Details: payload,
					Hint:    "Fix the reported compile_errors/param_issues; run `xflow schema workflow` or `xflow node get <type>` for the contract.",
				}
			}
			return a.emit(payload)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Workflow definition path, or - for stdin")
	cmd.Flags().BoolVar(&strict, "strict", true, "Run closed-object and strict type checks")
	return cmd
}

func newWorkflowApplyCommand(a *app) *cobra.Command {
	var file, id string
	var expectedRevision uint64
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "apply -f <file|-> [--id <wf-id>]",
		Short: "Create or replace a workflow definition from YAML or JSON",
		Long: `Create or replace a workflow from YAML or JSON.

No id (neither --id nor a non-empty top-level "id") creates a workflow with
POST /v1/workflows. An explicit --id, or a non-empty id in the document,
replaces it with PUT /v1/workflows/{id}. YAML is parsed with the repository's
existing yaml.v3 decoder and normalized through JSON, so both syntaxes work.

--dry-run validates the document locally and prints the request it would make;
it never calls the server. --expected-revision is an optimistic precondition
checked against the current registry revision before the PUT.`,
		Args: noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if file == "" {
				return usageError("-f/--file is required", "Use -f path, or -f - to read the definition from stdin.")
			}
			docMap, err := a.readDocumentFile("workflow definition", file)
			if err != nil {
				return err
			}
			fileID, _ := docMap["id"].(string)
			if id != "" && fileID != "" && id != fileID {
				return usageError("--id does not match the definition's top-level id", "Remove one of them, or make them identical.")
			}
			target := id
			if target == "" {
				target = fileID
			}
			if expectedRevision > 0 && target == "" {
				return usageError("--expected-revision requires an existing workflow id", "Pass --id or include a non-empty id in the definition.")
			}
			action := "create"
			if target != "" {
				action = "replace"
			}
			if dryRun {
				return a.emit(map[string]any{
					"dry_run": true,
					"action":  action,
					"id":      target,
					"name":    docMap["name"],
					"version": docMap["version"],
				})
			}
			def, err := mapToWorkflowDef(docMap)
			if err != nil {
				return usageWithCause("definition is not a valid WorkflowDef", err)
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			if target == "" {
				workflowID, err := remote.AddWorkflowDef(cmd.Context(), def)
				if err != nil {
					return fromRemoteError(err)
				}
				return a.emit(map[string]any{"workflow_id": workflowID, "action": "created"})
			}
			if expectedRevision > 0 {
				current, err := remote.GetWorkflow(cmd.Context(), types.WorkflowID(target), "full")
				if err != nil {
					return fromRemoteError(err)
				}
				revision, err := registryRevision(current)
				if err != nil {
					return err
				}
				if revision != expectedRevision {
					return exitErrorf(exitConflict, "revision_conflict",
						"workflow %s is at revision %d, not the expected %d", target, revision, expectedRevision)
				}
			}
			def.ID = target
			workflowID, err := remote.ReplaceWorkflowDef(cmd.Context(), types.WorkflowID(target), def)
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(map[string]any{"workflow_id": workflowID, "action": "replaced"})
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Definition file, or '-' for stdin")
	cmd.Flags().StringVar(&id, "id", "", "Workflow ID to replace")
	cmd.Flags().Uint64Var(&expectedRevision, "expected-revision", 0, "Fail with exit 5 unless the current registry revision equals this value")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Validate and print the planned request without calling the server")
	return cmd
}

func registryRevision(raw json.RawMessage) (uint64, error) {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return 0, fmt.Errorf("decode workflow revision: %w", err)
	}
	switch v := m["registry_revision"].(type) {
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return 0, err
		}
		return uint64(n), nil
	case float64:
		return uint64(v), nil
	default:
		return 0, fmt.Errorf("workflow response has no registry_revision")
	}
}

func newWorkflowDeleteCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "delete <wf-id>",
		Aliases: []string{"rm"},
		Short:   "Delete a workflow definition",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.requireYes(args[0], "xflow workflow delete "+args[0]); err != nil {
				return err
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			if err := remote.RemoveWorkflow(cmd.Context(), types.WorkflowID(args[0])); err != nil {
				return fromRemoteError(err)
			}
			return a.emit(map[string]any{"workflow_id": args[0], "deleted": true})
		},
	}
}

func newWorkflowVersionsCommand(a *app) *cobra.Command {
	var limit, page int
	cmd := &cobra.Command{
		Use:   "versions <wf-id>",
		Short: "List a workflow's version history",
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
			out, err := client.get(cmd.Context(), "/v1/workflows/"+url.PathEscape(args[0])+"/versions", q)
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

func newWorkflowRollbackCommand(a *app) *cobra.Command {
	var to string
	cmd := &cobra.Command{
		Use:   "rollback <wf-id> --to <version>",
		Short: "Install a published version as the current one",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if to == "" {
				return usageError("--to is required", "Pass the version label to install, e.g. --to 3.")
			}
			if err := a.requireYes(args[0], "xflow workflow rollback "+args[0]+" --to "+to); err != nil {
				return err
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			res, err := remote.RollbackWorkflow(cmd.Context(), types.WorkflowID(args[0]), to)
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(res)
		},
	}
	cmd.Flags().StringVar(&to, "to", "", "Version label to install (required)")
	return cmd
}

func newWorkflowDraftCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "draft",
		Short: "Propose, review and publish workflow definitions",
		Long: `Work through the draft approval flow.

A draft is a proposed definition: creation validates it strictly and parks it
in pending_review, approval/rejection records a human decision, and publishing
turns an approved draft into the live workflow. The three steps need different
grants (workflow.draft.write, workflow.draft.approve, workflow.write), so one
principal is not automatically allowed to perform all of them.`,
	}
	cmd.AddCommand(newWorkflowDraftCreateCommand(a))
	cmd.AddCommand(newWorkflowDraftListCommand(a))
	cmd.AddCommand(newWorkflowDraftGetCommand(a))
	cmd.AddCommand(newWorkflowDraftApproveCommand(a))
	cmd.AddCommand(newWorkflowDraftRejectCommand(a))
	cmd.AddCommand(newWorkflowDraftPublishCommand(a))
	return cmd
}

func newWorkflowDraftCreateCommand(a *app) *cobra.Command {
	var file, comment string
	cmd := &cobra.Command{
		Use:   "create <wf-id> -f <file|->",
		Short: "Submit a draft definition for review",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if file == "" {
				return usageError("-f/--file is required", "Use -f path, or -f - to read the definition from stdin.")
			}
			docMap, err := a.readDocumentFile("workflow definition", file)
			if err != nil {
				return err
			}
			defDoc := docMap
			if inner, ok := docMap["definition"].(map[string]any); ok {
				defDoc = inner
			}
			def, err := mapToWorkflowDef(defDoc)
			if err != nil {
				return usageWithCause("definition is not a valid WorkflowDef", err)
			}
			var metadata any
			if m, ok := docMap["editor_metadata"]; ok {
				metadata = m
			}
			if comment == "" {
				comment, _ = docMap["comment"].(string)
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			draft, err := remote.CreateWorkflowDraft(cmd.Context(), types.WorkflowID(args[0]), def, metadata, comment)
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(draft)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Definition file, or '-' for stdin")
	cmd.Flags().StringVar(&comment, "comment", "", "Submission note for the reviewer")
	return cmd
}

func newWorkflowDraftListCommand(a *app) *cobra.Command {
	var status string
	var limit, page int
	cmd := &cobra.Command{
		Use:     "list <wf-id>",
		Aliases: []string{"ls"},
		Short:   "List a workflow's drafts",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			res, err := remote.ListWorkflowDrafts(cmd.Context(), types.WorkflowID(args[0]), status, page, limit)
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(map[string]any{
				"drafts": res.Drafts, "total": res.Total, "page": res.Page, "page_size": res.PageSize,
			})
		},
	}
	cmd.Flags().StringVar(&status, "status", "", "Filter: pending_review, approved, rejected or published")
	cmd.Flags().IntVar(&limit, "limit", 0, "Page size")
	cmd.Flags().IntVar(&page, "page", 0, "1-based page number")
	return cmd
}

func newWorkflowDraftGetCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "get <wf-id> <draft-id>",
		Short: "Read one draft",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			draft, err := remote.GetWorkflowDraft(cmd.Context(), types.WorkflowID(args[0]), args[1])
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(draft)
		},
	}
}

func newWorkflowDraftApproveCommand(a *app) *cobra.Command {
	return newWorkflowDraftReviewCommand(a, "approve")
}

func newWorkflowDraftRejectCommand(a *app) *cobra.Command {
	return newWorkflowDraftReviewCommand(a, "reject")
}

func newWorkflowDraftReviewCommand(a *app, action string) *cobra.Command {
	var comment string
	cmd := &cobra.Command{
		Use:   action + " <wf-id> <draft-id>",
		Short: strings.ToUpper(action[:1]) + action[1:] + " a pending draft",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			actionCmd := "xflow workflow draft " + action + " " + args[0] + " " + args[1]
			if err := a.requireYes(args[1], actionCmd); err != nil {
				return err
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			var draft xflow.RemoteWorkflowDraft
			if action == "approve" {
				draft, err = remote.ApproveWorkflowDraft(cmd.Context(), types.WorkflowID(args[0]), args[1], comment)
			} else {
				draft, err = remote.RejectWorkflowDraft(cmd.Context(), types.WorkflowID(args[0]), args[1], comment)
			}
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(draft)
		},
	}
	cmd.Flags().StringVar(&comment, "comment", "", "Review comment")
	return cmd
}

func newWorkflowDraftPublishCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "publish <wf-id> <draft-id>",
		Short: "Publish an approved draft as the live workflow",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.requireYes(args[1], "xflow workflow draft publish "+args[0]+" "+args[1]); err != nil {
				return err
			}
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			res, err := remote.PublishWorkflowDraft(cmd.Context(), types.WorkflowID(args[0]), args[1])
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(res)
		},
	}
}

func newWorkflowRunCommand(a *app) *cobra.Command {
	var entry, inputJSON, paramsJSON, file, version, idempotencyKey string
	var inputFields, paramFlags []string
	var testRun, exitStatus bool
	var wait time.Duration
	cmd := &cobra.Command{
		Use:   "run [<wf-id>]",
		Short: "Trigger a workflow (Submit by params, or Invoke at an entry node)",
		Long: `Trigger a registered workflow, or execute an inline definition with -f.

Submit mode (default) passes -p/--param and --params. Invoke mode requires
--entry and passes --input/--input-field. The two modes are mutually exclusive
and rejected on the client before a request is sent, because the server would
otherwise silently ignore the wrong parameter set.

--wait performs a bounded synchronous wait. On timeout the execution_id is
still printed and the command exits 6.`,
		Args: rangeArgs(0, 1),
		RunE: func(cmd *cobra.Command, args []string) error {
			hasEntry := entry != ""
			hasSubmitPayload := len(paramFlags) > 0 || paramsJSON != ""
			hasInvokePayload := inputJSON != "" || len(inputFields) > 0
			if hasEntry && hasSubmitPayload {
				return usageError("--entry invokes a specific node and takes --input, not --param/--params",
					"Remove -p/--params, or remove --entry and use Submit mode.")
			}
			if !hasEntry && hasInvokePayload {
				return usageError("--input/--input-field require --entry",
					"Add --entry <node>, or use -p/--params for Submit mode.")
			}
			if file != "" && len(args) > 0 {
				return usageError("-f/--file cannot be combined with <wf-id>", "Pass either a workflow id or an inline definition file, not both.")
			}
			if file != "" && version != "" {
				return usageError("--version cannot be combined with -f/--file", "An inline definition has no published version label; register it first to pin a version.")
			}
			if file == "" && len(args) == 0 {
				return usageError("a workflow id or -f/--file is required", "Use `xflow workflow run <wf-id>` or `xflow workflow run -f flow.yaml`.")
			}

			if wait < 0 {
				return usageError("--wait must not be negative", "Omit it for asynchronous submission, or use a positive duration such as 30s.")
			}
			if exitStatus && wait <= 0 {
				return usageError("--exit-status requires a positive --wait", "Add --wait 30s, or use `xflow run wait <id> --exit-status` on an existing execution.")
			}
			params := map[string]any{}
			if paramsJSON != "" {
				doc, err := a.readDocumentArg("--params", paramsJSON)
				if err != nil {
					return err
				}
				params = doc
			}
			inlineParams, err := parseAssignments(paramFlags)
			if err != nil {
				return err
			}
			for k, v := range inlineParams {
				params[k] = v
			}
			input := map[string]any{}
			if inputJSON != "" {
				doc, err := a.readDocumentArg("--input", inputJSON)
				if err != nil {
					return err
				}
				input = doc
			}
			inlineInput, err := parseAssignments(inputFields)
			if err != nil {
				return err
			}
			for k, v := range inlineInput {
				input[k] = v
			}

			var opts []xflow.InvokeOption
			if version != "" {
				opts = append(opts, xflow.WithWorkflowVersion(version))
			}
			if testRun {
				opts = append(opts, xflow.WithTestRun())
			}
			if idempotencyKey != "" {
				opts = append(opts, xflow.WithIdempotencyKey(idempotencyKey))
			}

			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()

			var result xflow.InvokeResult
			if file != "" {
				docMap, err := a.readDocumentFile("workflow definition", file)
				if err != nil {
					return err
				}
				if id, _ := docMap["id"].(string); id != "" {
					return usageError("inline execution forbids a non-empty workflow id", "Remove the top-level id, or register the workflow first and run it by id.")
				}
				def, err := mapToWorkflowDef(docMap)
				if err != nil {
					return usageWithCause("definition is not a valid WorkflowDef", err)
				}
				result, err = remote.ExecuteInline(cmd.Context(), def, xflow.InlineExecuteRequest{
					Entry: entry, Input: input, Params: params, Test: testRun, IdempotencyKey: idempotencyKey,
				})
				if err != nil {
					return fromRemoteError(err)
				}
			} else if hasEntry {
				var res xflow.InvokeResult
				res, err = remote.InvokeWithResult(cmd.Context(), types.WorkflowID(args[0]), xflow.EntryNode(entry), input, opts...)
				if err != nil {
					return fromRemoteError(err)
				}
				result = res
			} else {
				var res xflow.InvokeResult
				res, err = remote.SubmitWithResult(cmd.Context(), types.WorkflowID(args[0]), params, opts...)
				if err != nil {
					return fromRemoteError(err)
				}
				result = res
			}

			submission := map[string]any{
				"execution_id":   result.ExecutionID,
				"status":         result.Status,
				"queue_position": result.QueuePosition,
				"duplicate":      result.Duplicate,
			}
			if wait <= 0 {
				return a.emit(submission)
			}
			detail, timedOut, err := a.waitForRun(cmd, string(result.ExecutionID), wait, "terminal")
			if err != nil {
				return err
			}
			if timedOut {
				submission["timed_out"] = true
				if err := a.emit(submission); err != nil {
					return err
				}
				return exitErrorf(exitWaitTimeout, "wait_timeout",
					"execution %s did not finish within %s", result.ExecutionID, wait)
			}
			if err := a.emit(detail); err != nil {
				return err
			}
			if exitStatus {
				return exitStatusError(string(result.ExecutionID), detail)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&entry, "entry", "", "Entry node name (Invoke mode)")
	cmd.Flags().StringVar(&inputJSON, "input", "", "Invoke input object: JSON, @file, or - for stdin")
	cmd.Flags().StringArrayVar(&inputFields, "input-field", nil, "Invoke input assignment k=v or k:=<json> (repeatable)")
	cmd.Flags().StringArrayVarP(&paramFlags, "param", "p", nil, "Submit parameter k=v or k:=<json> (repeatable)")
	cmd.Flags().StringVar(&paramsJSON, "params", "", "Complete Submit params object: JSON, @file, or - for stdin")
	cmd.Flags().StringVar(&version, "version", "", "Pin the workflow version label")
	cmd.Flags().StringVarP(&file, "file", "f", "", "Execute an inline definition from a file, or '-' for stdin")
	cmd.Flags().BoolVar(&testRun, "test", false, "Run with pinned test data")
	cmd.Flags().DurationVar(&wait, "wait", 0, "Wait up to this duration for a terminal result")
	cmd.Flags().BoolVar(&exitStatus, "exit-status", false, exitStatusHelp)
	cmd.Flags().StringVar(&idempotencyKey, "idempotency-key", "", "Idempotency key for safe retries")
	return cmd
}

func newWorkflowScheduleCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "schedule",
		Short: "Read and override a workflow's runtime schedule overlays",
	}
	cmd.AddCommand(newScheduleListCommand(a))
	cmd.AddCommand(newScheduleGetCommand(a))
	cmd.AddCommand(newScheduleSetCommand(a))
	cmd.AddCommand(newScheduleResetCommand(a))
	cmd.AddCommand(newSchedulePauseCommand(a))
	cmd.AddCommand(newScheduleResumeCommand(a))
	cmd.AddCommand(newScheduleBackfillCommand(a))
	return cmd
}

func schedulePath(wfID, node, suffix string) string {
	path := "/v1/workflows/" + url.PathEscape(wfID) + "/schedules"
	if node != "" {
		path += "/" + url.PathEscape(node)
	}
	if suffix != "" {
		path += "/" + suffix
	}
	return path
}

func newScheduleListCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "list <wf-id>",
		Aliases: []string{"ls"},
		Short:   "List every schedule of a workflow",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), schedulePath(args[0], "", ""), nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newScheduleGetCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "get <wf-id> <node>",
		Short: "Read one schedule with its overlay applied",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), schedulePath(args[0], args[1], ""), nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newScheduleSetCommand(a *app) *cobra.Command {
	var expression, timezone, misfire, overlap string
	var revision uint64
	cmd := &cobra.Command{
		Use:   "set <wf-id> <node>",
		Short: "Override a schedule's timing without publishing a new version",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			patch := map[string]any{}
			changed := cmd.Flags().Changed
			if changed("expression") {
				patch["expression"] = nullableString(expression)
			}
			if changed("timezone") {
				patch["timezone"] = nullableString(timezone)
			}
			if changed("misfire") {
				patch["misfire"] = nullableString(misfire)
			}
			if changed("overlap") {
				patch["overlap"] = nullableString(overlap)
			}
			if len(patch) == 0 {
				return usageError("set requires at least one field", "Pass --expression, --timezone, --misfire or --overlap (value null reverts a field).")
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			headers := ifMatchHeader(revision)
			out, err := client.patch(cmd.Context(), schedulePath(args[0], args[1], ""), patch, headers)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().StringVar(&expression, "expression", "", "Cron expression or timer interval; 'null' reverts to the definition")
	cmd.Flags().StringVar(&timezone, "timezone", "", "IANA timezone; 'null' reverts to the definition")
	cmd.Flags().StringVar(&misfire, "misfire", "", "skip, fire_once, fire_all; 'null' reverts to the definition")
	cmd.Flags().StringVar(&overlap, "overlap", "", "allow or skip; 'null' reverts to the definition")
	cmd.Flags().Uint64Var(&revision, "revision", 0, "If-Match revision from a previous read (0 = create-if-absent precondition)")
	return cmd
}

func nullableString(v string) any {
	if v == "null" {
		return nil
	}
	return v
}

func ifMatchHeader(revision uint64) map[string]string {
	if revision == 0 {
		return nil
	}
	return map[string]string{"If-Match": fmt.Sprint(revision)}
}

func newScheduleResetCommand(a *app) *cobra.Command {
	var revision uint64
	cmd := &cobra.Command{
		Use:   "reset <wf-id> <node>",
		Short: "Delete a schedule's runtime overlay",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.delete(cmd.Context(), schedulePath(args[0], args[1], "override"), ifMatchHeader(revision))
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().Uint64Var(&revision, "revision", 0, "If-Match revision from a previous read")
	return cmd
}

func newSchedulePauseCommand(a *app) *cobra.Command {
	return newScheduleActionCommand(a, "pause")
}

func newScheduleResumeCommand(a *app) *cobra.Command {
	return newScheduleActionCommand(a, "resume")
}

func newScheduleActionCommand(a *app, action string) *cobra.Command {
	var revision uint64
	cmd := &cobra.Command{
		Use:   action + " <wf-id> <node>",
		Short: strings.ToUpper(action[:1]) + action[1:] + " a schedule",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(cmd.Context(), schedulePath(args[0], args[1], action), nil, ifMatchHeader(revision))
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().Uint64Var(&revision, "revision", 0, "If-Match revision from a previous read")
	return cmd
}

func newScheduleBackfillCommand(a *app) *cobra.Command {
	var from, to string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "backfill <wf-id> <node> --from <rfc3339> --to <rfc3339>",
		Short: "Plan or run a schedule's past instants over a range",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if from == "" || to == "" {
				return usageError("--from and --to are required", "Both bounds are RFC3339 timestamps; the range is (from, to].")
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(cmd.Context(), schedulePath(args[0], args[1], "backfill"), map[string]any{
				"from": from, "to": to, "dry_run": dryRun,
			}, nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().StringVar(&from, "from", "", "Exclusive lower bound, RFC3339")
	cmd.Flags().StringVar(&to, "to", "", "Inclusive upper bound, RFC3339")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Plan without firing")
	return cmd
}
