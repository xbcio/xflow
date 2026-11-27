package main

import (
	"fmt"
	"net/url"

	"github.com/spf13/cobra"
)

func newOpsPoolCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "pool",
		Short: "Manage runner pools and their enrollment tokens",
	}
	cmd.AddCommand(newOpsPoolListCommand(a))
	cmd.AddCommand(newOpsPoolGetCommand(a))
	cmd.AddCommand(newOpsPoolCreateCommand(a))
	cmd.AddCommand(newOpsPoolUpdateCommand(a))
	cmd.AddCommand(newOpsPoolDeleteCommand(a))
	cmd.AddCommand(newOpsPoolRunnersCommand(a))
	cmd.AddCommand(newOpsPoolTokenCommand(a))
	return cmd
}

func newOpsPoolListCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List visible runner pools",
		Args:    noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/management/runner-pools", nil)
			if err != nil {
				return err
			}
			return a.emit(listEnvelope(out))
		},
	}
}

func newOpsPoolGetCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "get <pool-id>",
		Short: "Read one runner pool",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/management/runner-pools/"+url.PathEscape(args[0]), nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

type poolFlags struct {
	name              string
	ownerKind         string
	allowedNamespaces []string
	allowedNodeTypes  []string
	labels            []string
	maxInstances      int
	inheritNamespaces bool
	paused            bool
}

func addPoolFlags(cmd *cobra.Command, f *poolFlags, create bool) {
	cmd.Flags().StringVar(&f.name, "name", "", "Pool name")
	cmd.Flags().StringVar(&f.ownerKind, "owner-kind", "", "Owner kind: tenant or platform")
	cmd.Flags().StringArrayVar(&f.allowedNamespaces, "allowed-namespaces", nil, "Allowed namespace (repeatable)")
	cmd.Flags().StringArrayVar(&f.allowedNodeTypes, "allowed-node-types", nil, "Allowed node type (repeatable)")
	cmd.Flags().StringArrayVar(&f.labels, "label", nil, "Pool label k=v (repeatable)")
	cmd.Flags().IntVar(&f.maxInstances, "max-instances", 0, "Maximum instances (0 = unlimited)")
	cmd.Flags().BoolVar(&f.inheritNamespaces, "inherit-namespaces", false, "Inherit namespaces from the owner")
	cmd.Flags().BoolVar(&f.paused, "paused", false, "Pause the pool")
}

func poolBody(cmd *cobra.Command, f *poolFlags, create bool) (map[string]any, error) {
	body := map[string]any{}
	if create {
		body["name"] = f.name
	}
	changed := cmd.Flags().Changed
	if changed("name") && f.name != "" {
		body["name"] = f.name
	}
	if changed("owner-kind") {
		body["owner_kind"] = f.ownerKind
	}
	if changed("allowed-namespaces") {
		body["allowed_namespaces"] = f.allowedNamespaces
	}
	if changed("allowed-node-types") {
		body["allowed_node_types"] = f.allowedNodeTypes
	}
	if changed("label") {
		labels := map[string]string{}
		for _, item := range f.labels {
			key, value, err := splitKV(item)
			if err != nil {
				return nil, err
			}
			labels[key] = fmt.Sprint(value)
		}
		body["labels"] = labels
	}
	if changed("max-instances") {
		body["max_instances"] = f.maxInstances
	}
	if changed("inherit-namespaces") {
		body["inherit_namespaces"] = f.inheritNamespaces
	}
	if changed("paused") {
		body["paused"] = f.paused
	}
	return body, nil
}

func newOpsPoolCreateCommand(a *app) *cobra.Command {
	f := &poolFlags{}
	cmd := &cobra.Command{
		Use:   "create --name <name>",
		Short: "Create a runner pool",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if f.name == "" {
				return usageError("--name is required", "")
			}
			body, err := poolBody(cmd, f, true)
			if err != nil {
				return err
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(cmd.Context(), "/v1/management/runner-pools", body, nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	addPoolFlags(cmd, f, true)
	return cmd
}

func newOpsPoolUpdateCommand(a *app) *cobra.Command {
	f := &poolFlags{}
	cmd := &cobra.Command{
		Use:   "update <pool-id>",
		Short: "Update a runner pool (scope fields may only narrow)",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, err := poolBody(cmd, f, false)
			if err != nil {
				return err
			}
			if len(body) == 0 {
				return usageError("update requires at least one changed field", "")
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.patch(cmd.Context(), "/v1/management/runner-pools/"+url.PathEscape(args[0]), body, nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	addPoolFlags(cmd, f, false)
	return cmd
}

func newOpsPoolDeleteCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "delete <pool-id>",
		Aliases: []string{"rm"},
		Short:   "Soft-delete a runner pool",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := a.requireYes(args[0], "xflow ops pool delete "+args[0]); err != nil {
				return err
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.delete(cmd.Context(), "/v1/management/runner-pools/"+url.PathEscape(args[0]), nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newOpsPoolRunnersCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "runners <pool-id>",
		Short: "List enrolled runner instances in a pool",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/management/runner-pools/"+url.PathEscape(args[0])+"/runners", nil)
			if err != nil {
				return err
			}
			return a.emit(listEnvelope(out))
		},
	}
}

func newOpsPoolTokenCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "token",
		Short: "Manage a pool's enrollment tokens",
	}
	cmd.AddCommand(newOpsPoolTokenListCommand(a))
	cmd.AddCommand(newOpsPoolTokenCreateCommand(a))
	cmd.AddCommand(newOpsPoolTokenRevokeCommand(a))
	cmd.AddCommand(newOpsPoolTokenAuditCommand(a))
	return cmd
}

func newOpsPoolTokenListCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "list <pool-id>",
		Aliases: []string{"ls"},
		Short:   "List a pool's registration tokens (metadata only)",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/management/runner-pools/"+url.PathEscape(args[0])+"/tokens", nil)
			if err != nil {
				return err
			}
			return a.emit(listEnvelope(out))
		},
	}
}

func newOpsPoolTokenCreateCommand(a *app) *cobra.Command {
	var expiresIn int64
	cmd := &cobra.Command{
		Use:   "create <pool-id>",
		Short: "Mint a pool-bound registration token (plaintext returned once)",
		Args:  exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body := map[string]any{}
			if cmd.Flags().Changed("expires-in-seconds") {
				body["expires_in_seconds"] = expiresIn
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(cmd.Context(), "/v1/management/runner-pools/"+url.PathEscape(args[0])+"/tokens", body, nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().Int64Var(&expiresIn, "expires-in-seconds", 0, "Token lifetime in seconds (0 = no expiry)")
	return cmd
}

func newOpsPoolTokenRevokeCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "revoke <pool-id> <token-id>",
		Short: "Revoke one pool registration token",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			action := "xflow ops pool token revoke " + args[0] + " " + args[1]
			if err := a.requireYes(args[1], action); err != nil {
				return err
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.delete(cmd.Context(),
				"/v1/management/runner-pools/"+url.PathEscape(args[0])+"/tokens/"+url.PathEscape(args[1]), nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newOpsPoolTokenAuditCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "audit <pool-id> <token-id>",
		Short: "Read the enroll audit trail for a pool token",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(),
				"/v1/management/runner-pools/"+url.PathEscape(args[0])+"/tokens/"+url.PathEscape(args[1])+"/audit", nil)
			if err != nil {
				return err
			}
			return a.emit(listEnvelope(out))
		},
	}
}
