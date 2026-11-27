package main

import (
	"net/url"

	"github.com/spf13/cobra"
)

func newOpsCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ops",
		Short: "Platform operations (API-backed and storage-direct)",
		Long: `Platform administration, deliberately separated from the agent-facing
workflow/execution commands.

API-backed ops use the server's protected /v1/management routes and the same
bearer credential. Storage-direct ops connect to Redis and/or MySQL and bypass
the server; they exist for maintenance windows and emergency repair.

Storage-direct mutation (a non-dry-run supply reseal or audit/dead-letter
reconcile) requires -y in non-TTY mode.`,
	}
	cmd.AddGroup(
		&cobra.Group{ID: "api", Title: "API-backed ops"},
		&cobra.Group{ID: "storage", Title: "Storage-direct ops"},
	)
	// API-backed.
	leader := newOpsLeaderCommand(a)
	leader.GroupID = "api"
	runCmd := &cobra.Command{Use: "run", Short: "Management-view execution reads", GroupID: "api"}
	runCmd.AddCommand(newOpsRunGetCommand(a))
	runner := newOpsRunnerCommand(a)
	runner.GroupID = "api"
	pool := newOpsPoolCommand(a)
	pool.GroupID = "api"
	deadLetter := newOpsDeadLetterCommand(a)
	deadLetter.GroupID = "api"
	concurrency := newOpsConcurrencyCommand(a)
	concurrency.GroupID = "api"
	cmd.AddCommand(leader, runCmd, runner, pool, deadLetter, concurrency)

	// Storage-direct.
	state := newOpsStateCommand(a)
	state.GroupID = "storage"
	supply := newOpsSupplyCommand(a)
	supply.GroupID = "storage"
	audit := newOpsAuditCommand(a)
	audit.GroupID = "storage"
	cmd.AddCommand(state, supply, audit)
	return cmd
}

func newOpsLeaderCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "leader",
		Short: "Report whether this replica holds leadership",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/management/leader", nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newOpsRunGetCommand(a *app) *cobra.Command {
	var nodes, include string
	cmd := &cobra.Command{
		Use:   "get <run-id>",
		Short: "Read one execution through the management view",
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
			out, err := client.get(cmd.Context(), "/v1/management/executions/"+url.PathEscape(args[0]), q)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().StringVar(&nodes, "nodes", "", "Comma-separated node names")
	cmd.Flags().StringVar(&include, "include", "", "Extra projections")
	return cmd
}
