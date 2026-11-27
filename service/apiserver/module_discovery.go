package apiserver

import (
	"net/http"

	"github.com/xbcio/xflow/exprx"
)

// Discovery endpoints: static, read-only contracts an agent or LLM host reads
// before authoring. They are recomputed per request (cheap) and carry the same
// strong ETag a node-types read does, so a client can revalidate.

// handleGetWorkflowSchema serves GET /v1/schemas/workflow.json: a concise
// JSON Schema for types.WorkflowDef in the same clean subset the node-type
// export uses. Conditional and dual-encoded details (a flexDuration accepts a
// Go duration string or integer nanoseconds; settings.concurrency accepts a
// bare int shorthand) are stated in `description`, because the subset cannot
// express them portably. POST /v1/workflows/validate remains authoritative.
func (m *workflowControlModule) handleGetWorkflowSchema(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	writeNodeTypesData(w, r, workflowDefJSONSchema())
}

// handleGetExpressionReference serves GET /v1/expressions/reference: the
// expression language's syntax, context roots, and callable functions.
func (m *workflowControlModule) handleGetExpressionReference(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	writeNodeTypesData(w, r, expressionReference())
}

func workflowDefJSONSchema() map[string]any {
	stringProp := func(desc string) map[string]any {
		p := map[string]any{"type": "string"}
		if desc != "" {
			p["description"] = desc
		}
		return p
	}
	boolProp := func(desc string) map[string]any {
		p := map[string]any{"type": "boolean"}
		if desc != "" {
			p["description"] = desc
		}
		return p
	}
	intProp := func(desc string) map[string]any {
		p := map[string]any{"type": "integer"}
		if desc != "" {
			p["description"] = desc
		}
		return p
	}
	openObject := func(desc string) map[string]any {
		return map[string]any{"type": "object", "additionalProperties": true, "description": desc}
	}
	durationProp := func(desc string) map[string]any {
		return stringProp(desc + " Accepts a Go duration string (\"30m\") or an integer nanosecond count; definitions are emitted as integer nanoseconds.")
	}

	retrySchema := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"description":          "Automatic retry policy. max_attempts > 0 enables retries unless enabled is false.",
		"properties": map[string]any{
			"enabled":          boolProp("Tri-state: omitted means enabled when max_attempts > 0."),
			"max_attempts":     intProp(""),
			"strategy":         map[string]any{"type": "string", "enum": []any{"fixed", "exponential"}, "description": "Defaults to exponential."},
			"initial_interval": intProp("Milliseconds."),
			"max_interval":     intProp("Milliseconds."),
			"multiplier":       map[string]any{"type": "number"},
		},
	}
	runnerSelectorSchema := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"mode":         map[string]any{"type": "string", "enum": []any{"default", "required"}},
			"match_labels": map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
		},
	}
	nodeSchema := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"name", "type"},
		"properties": map[string]any{
			"id":              stringProp("Editor metadata key; not the execution identity."),
			"name":            stringProp("Node name, unique within the workflow. Referenced as $nodes['name']."),
			"type":            stringProp("Node type, e.g. xflow.http, xflow.if, xflow.supply.static."),
			"kind":            map[string]any{"type": "string", "enum": []any{"action", "trigger", "supply"}},
			"version":         intProp("Pinned registered version; 0 selects the latest."),
			"template":        stringProp("Node template name to expand."),
			"disabled":        boolProp("A disabled node is skipped."),
			"on_error":        map[string]any{"type": "string", "enum": []any{"stop", "error_output", "main_output", "continue"}},
			"runner_selector": runnerSelectorSchema,
			"inputs": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"properties": map[string]any{
						"name":     map[string]any{"type": "string"},
						"required": map[string]any{"type": "boolean"},
					},
				},
			},
			"output_schema": map[string]any{
				"type":                 "object",
				"additionalProperties": true,
				"description":          "JSON Schema of this node's main output object. When omitted, the type's descriptor schema is used.",
			},
			"output": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"private": boolProp("Withhold this node's output from public inspection."),
				},
			},
			"parameters":          openObject("Node parameters, keyed by the type's descriptor params. Expressions use ${{ ... }} templates."),
			"retry":               retrySchema,
			"timeout":             durationProp("One attempt's budget. Zero inherits the engine default; a negative value means no limit."),
			"activation_replicas": intProp("Trigger hosting replicas; 0 or 1 is single-activation."),
		},
	}

	connectionTargetSchema := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"node"},
		"properties": map[string]any{
			"node":  map[string]any{"type": "string"},
			"input": stringProp("Target input port; defaults to \"main\"."),
		},
	}
	portConnectionsSchema := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"targets"},
		"properties": map[string]any{
			"type": map[string]any{"type": "string", "enum": []any{"data", "dependency"}, "description": "data carries output downstream; dependency is a supply read."},
			"targets": map[string]any{
				"type":  "array",
				"items": connectionTargetSchema,
			},
		},
	}

	return map[string]any{
		"title":                "XFlow WorkflowDef",
		"description":          "An XFlow workflow definition. Supply declarations are ordinary nodes with type xflow.supply.static, xflow.supply.external, or xflow.supply.http plus a dependency edge (dependency_edges or a connection port of type dependency); there is no top-level supplies field. Credentials are named references, never secret values; variables live in context.vars. Validate before registering.",
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"name", "nodes"},
		"properties": map[string]any{
			"id":              stringProp("Server-assigned workflow id; omit on create."),
			"namespace":       stringProp("Server-authoritative isolation scope; omit (it comes from the token)."),
			"name":            stringProp("Workflow name, unique per namespace and version."),
			"version":         stringProp("Definition version label."),
			"description":     stringProp(""),
			"spec":            stringProp("Optional DSL spec label."),
			"runner_selector": runnerSelectorSchema,
			"context": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"description":          "Vars ($vars) and config ($config) available to every node.",
				"properties": map[string]any{
					"vars":   openObject("Mutable workflow variables."),
					"config": openObject("Immutable workflow configuration."),
				},
			},
			"settings": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"concurrency": map[string]any{
						"type":                 "object",
						"additionalProperties": false,
						"description":          "Limits in-flight executions. The bare-int shorthand concurrency: N means {limit: N, mode: queue}. limit 0 means unlimited.",
						"properties": map[string]any{
							"limit":         intProp(""),
							"mode":          map[string]any{"type": "string", "enum": []any{"queue", "reject"}},
							"max_queued":    intProp("Queue-mode backlog cap."),
							"queue_timeout": durationProp("How long a queued execution may wait."),
						},
					},
					"timezone":      stringProp("IANA time zone used by cron/timer schedules."),
					"on_error":      map[string]any{"type": "string", "enum": []any{"stop", "error_output", "main_output", "continue"}, "description": "Workflow-level default error strategy."},
					"pin_data_mode": map[string]any{"type": "string", "enum": []any{"test_only", "always", "disabled"}},
					"retry":         retrySchema,
					"timeout":       durationProp("Whole-execution budget from admission, including queueing and suspension. 0 means no budget."),
				},
			},
			"options": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"allow_cycles":             boolProp("Opt into cyclic execution; requires exactly one xflow.start."),
					"max_auto_depth":           intProp("Cap on one uninterrupted scheduling chain in cyclic mode."),
					"experimental_node_group":  boolProp("Opt into group co-location."),
					"transient":                boolProp("Fire-and-forget mode; skips the SQL audit projection."),
					"transient_ttl":            durationProp("Retention TTL for transient execution keys."),
					"transient_completion_ttl": durationProp("Retention TTL after a transient execution completes."),
					"faf":                      boolProp("Best-effort non-persistent fire-and-forget."),
				},
			},
			"credentials": map[string]any{
				"type": "object",
				"additionalProperties": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"properties": map[string]any{
						"name": stringProp(""),
						"type": stringProp(""),
					},
				},
				"description": "Named credential references. The credential VALUES are never part of the definition.",
			},
			"params": map[string]any{
				"type": "object",
				"additionalProperties": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"properties": map[string]any{
						"type":         stringProp(""),
						"required":     boolProp(""),
						"display_name": stringProp(""),
						"default":      map[string]any{"description": "Any JSON value."},
						"validation":   openObject("Validation rules."),
					},
				},
				"description": "Workflow submission parameters ($params).",
			},
			"node_templates": map[string]any{
				"type": "object",
				"additionalProperties": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"required":             []string{"type"},
					"properties": map[string]any{
						"type":       stringProp(""),
						"parameters": openObject(""),
					},
				},
			},
			"nodes": map[string]any{
				"type":        "array",
				"description": "The workflow's nodes, including trigger and supply declarations.",
				"items":       nodeSchema,
			},
			"connections": map[string]any{
				"type":                 "object",
				"additionalProperties": map[string]any{"type": "object", "additionalProperties": portConnectionsSchema},
				"description":          "source node name -> output port -> edges leaving that port.",
			},
			"dependency_edges": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"required":             []string{"node", "supply"},
					"properties": map[string]any{
						"node":   stringProp(""),
						"supply": stringProp("Supply node name."),
					},
				},
				"description": "Explicit data-free supply reads; a data connection to a supply also declares one.",
			},
			"pin_data": map[string]any{
				"type":                 "object",
				"additionalProperties": true,
				"description":          "Per-node mock outputs keyed by node name, applied according to settings.pin_data_mode.",
			},
		},
	}
}

func expressionReference() map[string]any {
	roots := []map[string]any{
		{"name": "$input", "scope": "node", "description": "The merged output of upstream nodes on the node's input port."},
		{"name": "$inputs", "scope": "node", "description": "Multi-port inputs keyed by port name."},
		{"name": "$nodes", "scope": "node", "description": "Outputs of nodes referenced with $nodes['name'], as declared by the node's parameters."},
		{"name": "$vars", "scope": "workflow", "description": "context.vars, mutable workflow variables."},
		{"name": "$config", "scope": "workflow", "description": "context.config, immutable workflow configuration."},
		{"name": "$params", "scope": "execution", "description": "The submission parameters (and the node's evaluated parameters inside handlers)."},
		{"name": "$runtime", "scope": "execution", "description": "Runtime state; $runtime.vars carries runtime variables."},
		{"name": "$supplies", "scope": "workflow", "description": "Decoded supply content by supply name. A secret supply is omitted."},
		{"name": "$execution", "scope": "execution", "description": "$execution.id is the current execution id."},
		{"name": "$workflow", "scope": "workflow", "description": "$workflow.name and $workflow.version identify the compiled graph."},
	}
	loopRoots := []map[string]any{
		{"name": "$item", "scope": "xflow.map", "description": "The current item, for an xflow.map expression."},
		{"name": "$index", "scope": "xflow.map", "description": "The current item's zero-based index."},
		{"name": "$items", "scope": "xflow.map", "description": "The full array being mapped."},
		{"name": "$child", "scope": "xflow.subworkflow output map", "description": "The child execution's public node outputs, inside a subworkflow's output expressions."},
	}

	return map[string]any{
		"title":       "XFlow expression reference",
		"description": "The expression language is expr-lang. A pure expression param carries the expression itself; a templated string embeds one or more ${{ ... }} expressions.",
		"syntax": map[string]any{
			"expression": "${{ expression }}",
			"template":   "literal text with {{ expression }} or ${{ expression }} substitutions",
			"notes": []string{
				"A pure expression parameter carries the bare expression, e.g. \"$input.amount >= 100\", never a ${{ }} template.",
				"On_error and other string params that document expression mode use the bare form.",
				"Use toJSON (capital JSON), not toJson; the null literal is nil, not null.",
				"Static $nodes['name'].field references are checked against the target node's output_schema.",
			},
		},
		"context_roots": roots,
		"loop_roots":    loopRoots,
		"functions":     exprx.RegisteredFunctionNames(),
	}
}
