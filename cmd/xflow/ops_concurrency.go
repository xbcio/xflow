package main

import (
	"net/url"

	"github.com/spf13/cobra"
)

func newOpsConcurrencyCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "concurrency",
		Short: "Inspect or reset a workflow's concurrency state",
	}
	cmd.AddCommand(newOpsConcurrencyResetCommand(a))
	return cmd
}

func newOpsConcurrencyResetCommand(a *app) *cobra.Command {
	var apply, includeLive bool
	var confirmWorkflow string
	cmd := &cobra.Command{
		Use:   "reset <wf-name>",
		Short: "Preview or apply a concurrency reset (dry-run by default)",
		Long: `Judge the concurrency slot holders and queue members of one workflow.

Without --apply this is a dry run. --apply --include-live can terminate work
whose graph still exists, so it additionally requires
--confirm-workflow <wf-name>, an exact echo of the target.`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if apply && includeLive && confirmWorkflow != args[0] {
				return usageError("--apply --include-live requires --confirm-workflow "+args[0],
					"The confirmation must exactly echo the workflow name.")
			}
			body := map[string]any{"apply": apply, "include_live": includeLive}
			if confirmWorkflow != "" {
				body["confirm_workflow"] = confirmWorkflow
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(cmd.Context(), "/v1/workflows/"+url.PathEscape(args[0])+"/concurrency/reset", body, nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().BoolVar(&apply, "apply", false, "Apply the reset (default is a dry run)")
	cmd.Flags().BoolVar(&includeLive, "include-live", false, "Include executions that still have a graph or live work")
	cmd.Flags().StringVar(&confirmWorkflow, "confirm-workflow", "", "Exact workflow-name echo required by --apply --include-live")
	return cmd
}
