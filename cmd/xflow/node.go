package main

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/spf13/cobra"
)

func newNodeCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "node",
		Short: "Discover node types and their parameter schemas",
	}
	cmd.AddCommand(newNodeListCommand(a))
	cmd.AddCommand(newNodeGetCommand(a))
	return cmd
}

func newNodeListCommand(a *app) *cobra.Command {
	var namespace, category, query, format string
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List registered node types",
		Args:    noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateNodeFormat(format); err != nil {
				return err
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			q := url.Values{}
			if namespace != "" {
				q.Set("namespace", namespace)
			}
			if format == "jsonschema" {
				q.Set("format", "jsonschema")
			}

			// Filtering by category or text needs the form projection: the
			// jsonschema payload carries only node_type, node_version and the
			// parameter schema. Fetch the form list once to resolve the names,
			// then keep only those entries.
			matched := map[string]bool(nil)
			if category != "" || strings.TrimSpace(query) != "" {
				formQ := url.Values{}
				if namespace != "" {
					formQ.Set("namespace", namespace)
				}
				formOut, err := client.get(cmd.Context(), "/v1/node-types", formQ)
				if err != nil {
					return err
				}
				matched = map[string]bool{}
				if m, ok := formOut.(map[string]any); ok {
					raw, _ := m["node_types"].([]any)
					qtext := strings.ToLower(strings.TrimSpace(query))
					for _, item := range raw {
						node, ok := item.(map[string]any)
						if !ok {
							continue
						}
						nodeCategory, _ := node["category"].(string)
						if category != "" && nodeCategory != category {
							continue
						}
						if qtext != "" {
							haystack := strings.ToLower(strings.Join([]string{
								stringField(node, "node_type"), stringField(node, "display_name"), stringField(node, "description"),
							}, " "))
							if !strings.Contains(haystack, qtext) {
								continue
							}
						}
						matched[stringField(node, "node_type")] = true
					}
				}
			}

			out, err := client.get(cmd.Context(), "/v1/node-types", q)
			if err != nil {
				return err
			}
			m, ok := out.(map[string]any)
			if !ok {
				return a.emit(out)
			}
			raw, _ := m["node_types"].([]any)
			filtered := make([]any, 0, len(raw))
			for _, item := range raw {
				node, ok := item.(map[string]any)
				if !ok {
					continue
				}
				if matched != nil && !matched[stringField(node, "node_type")] {
					continue
				}
				filtered = append(filtered, item)
			}
			return a.emit(map[string]any{
				"list":                  filtered,
				"total":                 len(filtered),
				"param_validation_mode": m["param_validation_mode"],
			})
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "Merge runner-reported types visible to this namespace")
	cmd.Flags().StringVar(&category, "category", "", "Filter by category")
	cmd.Flags().StringVar(&query, "query", "", "Case-insensitive text filter")
	cmd.Flags().StringVar(&format, "format", "form", "Output form: form or jsonschema")
	return cmd
}

func validateNodeFormat(format string) error {
	switch format {
	case "form", "jsonschema":
		return nil
	default:
		return usageError(fmt.Sprintf("invalid --format %q", format), "Use form or jsonschema.")
	}
}

func stringField(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func newNodeGetCommand(a *app) *cobra.Command {
	var namespace string
	var version int
	var format string
	cmd := &cobra.Command{
		Use:   "get <type> [type...]",
		Short: "Read one or more node parameter schemas",
		Args:  rangeArgs(1, 100),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := validateNodeFormat(format); err != nil {
				return err
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			results := make([]any, 0, len(args))
			for _, nodeType := range args {
				q := url.Values{}
				if namespace != "" {
					q.Set("namespace", namespace)
				}
				if version > 0 {
					q.Set("version", fmt.Sprint(version))
				}
				if format == "jsonschema" {
					q.Set("format", "jsonschema")
				}
				out, err := client.get(cmd.Context(), "/v1/node-types/"+url.PathEscape(nodeType), q)
				if err != nil {
					return err
				}
				results = append(results, out)
			}
			if len(results) == 1 {
				return a.emit(results[0])
			}
			return a.emit(map[string]any{"list": results, "total": len(results)})
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "Include runner-reported types for this namespace")
	cmd.Flags().IntVar(&version, "version", 0, "Registered version (0 = latest)")
	cmd.Flags().StringVar(&format, "format", "form", "Output form: form or jsonschema")
	return cmd
}

// formToJSONSchema projects the server's NodeFormSchema into a conventional
// JSON Schema object. It is a thin, deterministic projection: the node form is
// the authoritative editor contract, and this is the shape model-facing tools
// can feed to a JSON Schema validator.
func formToJSONSchema(form map[string]any) map[string]any {
	schema := map[string]any{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"title":   stringField(form, "node_type"),
		"type":    "object",
	}
	if desc := stringField(form, "description"); desc != "" {
		schema["description"] = desc
	}
	fields, _ := form["fields"].([]any)
	properties := map[string]any{}
	var required []string
	for _, raw := range fields {
		field, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		name := stringField(field, "name")
		if name == "" {
			continue
		}
		properties[name] = formItemToSchema(field)
		if requiredBool(field, "required") {
			required = append(required, name)
		}
	}
	schema["properties"] = properties
	if len(required) > 0 {
		sort.Strings(required)
		schema["required"] = required
	}
	return schema
}

func requiredBool(m map[string]any, key string) bool {
	b, _ := m[key].(bool)
	return b
}

func formItemToSchema(item map[string]any) map[string]any {
	schema := map[string]any{}
	typ := firstNonEmpty(stringField(item, "type"), "string")
	schema["type"] = typ
	if desc := firstNonEmpty(stringField(item, "help"), stringField(item, "label")); desc != "" {
		schema["description"] = desc
	}
	if def, ok := item["default"]; ok {
		schema["default"] = def
	}
	if options, ok := item["options"].([]any); ok && len(options) > 0 {
		values := make([]any, 0, len(options))
		for _, opt := range options {
			if m, ok := opt.(map[string]any); ok {
				values = append(values, m["value"])
			}
		}
		if len(values) > 0 {
			schema["enum"] = values
		}
	}
	if typ == "array" {
		if child, ok := item["item"].(map[string]any); ok {
			schema["items"] = formItemToSchema(child)
		}
	}
	if typ == "object" {
		if fields, ok := item["fields"].([]any); ok {
			props := map[string]any{}
			var required []string
			for _, raw := range fields {
				field, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				name := stringField(field, "name")
				if name == "" {
					continue
				}
				props[name] = formItemToSchema(field)
				if requiredBool(field, "required") {
					required = append(required, name)
				}
			}
			schema["properties"] = props
			if len(required) > 0 {
				schema["required"] = required
			}
		}
	}
	return schema
}
