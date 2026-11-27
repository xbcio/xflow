package main

import (
	"crypto/rand"
	"encoding/hex"
	"net/url"

	"github.com/spf13/cobra"
)

func newOpsRunnerCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "runner",
		Short: "Inspect and control the runner fleet",
	}
	cmd.AddCommand(newOpsRunnerListCommand(a))
	cmd.AddCommand(newOpsRunnerGetCommand(a))
	cmd.AddCommand(newOpsRunnerControlCommand(a, "drain"))
	cmd.AddCommand(newOpsRunnerControlCommand(a, "resume"))
	cmd.AddCommand(newOpsRunnerRevokeCommand(a))
	return cmd
}

func newOpsRunnerListCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List runners known to the directory",
		Args:    noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/management/runners", nil)
			if err != nil {
				return err
			}
			return a.emit(listEnvelope(out))
		},
	}
}

func newOpsRunnerGetCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "get <runner-id>",
		Short: "Inspect one runner's registration and control state",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/management/runners/"+url.PathEscape(args[0]), nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newOpsRunnerControlCommand(a *app, action string) *cobra.Command {
	var reason, idempotencyKey string
	cmd := &cobra.Command{
		Use:   action + " <runner-id>",
		Short: capitalize(action) + " a runner's new-work admission gate",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if reason == "" {
				return usageError("--reason is required", "Record why the runner's scheduling state is changing.")
			}
			key := idempotencyKey
			if key == "" {
				key = randomKey()
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(cmd.Context(), "/v1/management/runners/"+url.PathEscape(args[0])+"/"+action,
				map[string]string{"reason": reason}, map[string]string{"X-Request-Id": key})
			if err != nil {
				return err
			}
			data := bodyMap(out)
			data["idempotency_key"] = key
			data["runner_id"] = args[0]
			return a.emit(data)
		},
	}
	cmd.Flags().StringVar(&reason, "reason", "", "Reason for the transition (required)")
	cmd.Flags().StringVar(&idempotencyKey, "idempotency-key", "", "Idempotency key; generated when omitted and echoed")
	return cmd
}

func newOpsRunnerRevokeCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "revoke <runner-id>",
		Short: "Revoke a runner's enrollment-issued identity",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.requireYes(args[0], "xflow ops runner revoke "+args[0]); err != nil {
				return err
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(cmd.Context(), "/v1/management/runners/"+url.PathEscape(args[0])+"/revoke-identity", nil, nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func listEnvelope(out any) any {
	if arr, ok := out.([]any); ok {
		return map[string]any{"list": arr, "total": len(arr)}
	}
	return out
}

func randomKey() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "cli-fallback"
	}
	return "cli-" + hex.EncodeToString(b[:])
}
