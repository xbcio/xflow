package main

import (
	"sort"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func newSchemaCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "schema",
		Short: "Emit machine-readable CLI contracts for agents",
	}
	cmd.AddCommand(newSchemaCLICommand(a))
	cmd.AddCommand(newSchemaWorkflowCommand(a))
	cmd.AddCommand(newSchemaExprCommand(a))
	return cmd
}

func newSchemaWorkflowCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "workflow",
		Short: "Export the WorkflowDef JSON Schema",
		Long: `Fetch GET /v1/schemas/workflow.json: a concise, LLM-friendly JSON Schema for
workflow definitions, including nodes, connections, settings, options,
credentials and node_templates.`,
		Args: noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/schemas/workflow.json", nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newSchemaExprCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "expr",
		Short: "Export the expression-language reference",
		Long: `Fetch GET /v1/expressions/reference: the ${{ ... }} syntax, every context
root ($input, $nodes, $vars, $config, $params, $runtime, $supplies,
$execution, $workflow, and the loop roots), and the callable functions.`,
		Args: noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.get(cmd.Context(), "/v1/expressions/reference", nil)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
}

func newSchemaCLICommand(a *app) *cobra.Command {
	var full bool
	cmd := &cobra.Command{
		Use:   "cli [<cmd...>]",
		Short: "Compact command index, or the full schema for a command subtree",
		Long: `With no arguments, prints a compact (1-2 KB) index of the command tree,
shared global flags and exit codes. With a command path, prints that command's
full JSON Schema. --full exports every command.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			root := cmd.Root()
			if len(args) > 0 {
				target := findCommand(root, args)
				if target == nil {
					return usageError("unknown command path: "+strings.Join(args, " "), "Run `xflow schema cli` to see the command index.")
				}
				return a.emit(commandSchema(target))
			}
			if full {
				return a.emit(map[string]any{"commands": allCommandSchemas(root)})
			}
			return a.emit(compactIndex(root))
		},
	}
	cmd.Flags().BoolVar(&full, "full", false, "Export the full command tree")
	return cmd
}

func findCommand(root *cobra.Command, path []string) *cobra.Command {
	cur := root
	for _, part := range path {
		var next *cobra.Command
		for _, child := range cur.Commands() {
			if child.Name() == part || child.HasAlias(part) {
				next = child
				break
			}
		}
		if next == nil {
			return nil
		}
		cur = next
	}
	return cur
}

func compactIndex(root *cobra.Command) map[string]any {
	commands := make([]any, 0, len(root.Commands()))
	for _, child := range root.Commands() {
		if child.Hidden || child.Name() == "help" {
			continue
		}
		commands = append(commands, compactCommand(child))
	}
	return map[string]any{
		"cli_version":  cliVersion,
		"global_flags": compactGlobalFlags(root),
		"exit_codes": map[string]string{
			"0": "ok", "1": "server_or_network", "2": "usage_or_validation",
			"3": "unauthenticated_or_forbidden", "4": "not_found",
			"5": "conflict_or_precondition", "6": "wait_timeout",
			"7": "rate_limited", "8": "state_drift",
		},
		"commands": commands,
	}
}

func compactCommand(cmd *cobra.Command) map[string]any {
	out := map[string]any{"name": cmd.Name()}
	if len(cmd.Aliases) > 0 {
		out["aliases"] = cmd.Aliases
	}
	if cmd.Short != "" {
		out["summary"] = cmd.Short
	}
	var subs []string
	for _, child := range cmd.Commands() {
		if child.Hidden || child.Name() == "help" {
			continue
		}
		subs = append(subs, child.Name())
	}
	if len(subs) > 0 {
		sort.Strings(subs)
		out["commands"] = subs
	}
	return out
}

func compactGlobalFlags(root *cobra.Command) []string {
	flags := []string{}
	root.PersistentFlags().VisitAll(func(f *pflag.Flag) {
		item := "--" + f.Name
		if f.Shorthand != "" {
			item = "-" + f.Shorthand + "," + item
		}
		if env := flagEnv(f.Name); env != "" {
			item += " env:" + env
		}
		flags = append(flags, item)
	})
	sort.Strings(flags)
	return flags
}

func flagEnv(name string) string {
	switch name {
	case "api":
		return "XFLOW_API|XFLOW_API_ADDR"
	case "token-file":
		return "XFLOW_TOKEN_FILE"
	case "profile":
		return "XFLOW_PROFILE"
	case "output":
		return "XFLOW_OUTPUT"
	case "max-bytes":
		return "XFLOW_MAX_BYTES"
	case "request-timeout":
		return "XFLOW_REQUEST_TIMEOUT"
	case "no-color":
		return "NO_COLOR|CLICOLOR"
	default:
		return ""
	}
}

func commandSchema(cmd *cobra.Command) map[string]any {
	properties := map[string]any{}
	var required []string
	collectFlags(cmd.Flags(), properties, &required)
	collectFlags(cmd.Root().PersistentFlags(), properties, &required)
	schema := map[string]any{
		"$schema":     "https://json-schema.org/draft/2020-12/schema",
		"title":       "xflow " + commandPath(cmd),
		"description": firstNonEmpty(cmd.Long, cmd.Short),
		"type":        "object",
		"properties":  properties,
	}
	if len(required) > 0 {
		sort.Strings(required)
		schema["required"] = required
	}
	var subs []string
	for _, child := range cmd.Commands() {
		if child.Hidden || child.Name() == "help" {
			continue
		}
		subs = append(subs, child.Name())
	}
	sort.Strings(subs)
	schema["x-cli"] = map[string]any{
		"path":         commandPath(cmd),
		"aliases":      cmd.Aliases,
		"use":          cmd.Use,
		"subcommands":  subs,
		"global_flags": compactGlobalFlags(cmd.Root()),
	}
	return schema
}

func commandPath(cmd *cobra.Command) string {
	var parts []string
	cur := cmd
	for cur != nil && cur.Name() != "" {
		parts = append([]string{cur.Name()}, parts...)
		cur = cur.Parent()
	}
	return strings.Join(parts, " ")
}

func collectFlags(flags *pflag.FlagSet, properties map[string]any, required *[]string) {
	flags.VisitAll(func(f *pflag.Flag) {
		if f.Hidden {
			return
		}
		prop := map[string]any{
			"type":        schemaType(f.Value.Type()),
			"description": f.Usage,
		}
		if f.DefValue != "" && f.DefValue != "false" && f.DefValue != "0" && f.DefValue != "0s" {
			prop["default"] = f.DefValue
		}
		if f.Shorthand != "" {
			prop["x-cli-shorthand"] = f.Shorthand
		}
		if value, ok := f.Annotations["required"]; ok && len(value) > 0 {
			*required = append(*required, f.Name)
		}
		properties[f.Name] = prop
	})
}

func schemaType(flagType string) string {
	switch flagType {
	case "int", "int32", "int64", "uint", "uint64":
		return "integer"
	case "bool":
		return "boolean"
	case "duration":
		return "string"
	case "stringSlice", "stringArray":
		return "array"
	default:
		return "string"
	}
}

func allCommandSchemas(root *cobra.Command) []any {
	var out []any
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		for _, child := range cmd.Commands() {
			if child.Hidden || child.Name() == "help" {
				continue
			}
			out = append(out, commandSchema(child))
			walk(child)
		}
	}
	walk(root)
	return out
}
