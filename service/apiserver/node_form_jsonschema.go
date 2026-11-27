package apiserver

import (
	"fmt"
	"sort"
	"strings"
)

// nodeFormJSONSchema projects a NodeFormSchema into the clean JSON Schema
// subset mainstream LLM Structured Outputs accept (OpenAI, Gemini, Anthropic):
// `type`, `properties`, `required`, `enum`, `items`, `additionalProperties`,
// and `description`. Conditional editor rules (visible_when, required_when,
// one_of, options_when) have no portable representation there, so they are
// rendered into the relevant `description` instead; the authoritative
// enforcement stays in POST /v1/workflows/validate.
//
// Deliberately absent: `default`, `format`, `pattern`, numeric bounds, and
// `oneOf`/`anyOf` composition. Those are either unsupported by strict
// structured-output validators or change the accepted-instance set in a way an
// author should confirm through /validate.
func nodeFormJSONSchema(s nodeFormSchema) map[string]any {
	schema := map[string]any{
		"type": "object",
	}
	desc := strings.TrimSpace(s.Description)
	if s.Deprecated != "" {
		desc = joinSentence(desc, "Deprecated: "+s.Deprecated)
	}
	if len(s.OneOf) > 0 {
		desc = joinSentence(desc, nodeFormOneOfText(s.OneOf))
	}
	if desc != "" {
		schema["description"] = desc
	}

	properties := make(map[string]any, len(s.Fields))
	required := make([]string, 0, len(s.Fields))
	for _, f := range s.Fields {
		properties[f.Name] = nodeFormItemSchema(f.nodeFormItem)
		if f.Required {
			required = append(required, f.Name)
		}
	}
	schema["properties"] = properties
	if len(required) > 0 {
		sort.Strings(required)
		schema["required"] = required
	}
	schema["additionalProperties"] = s.AdditionalProperties
	return schema
}

// nodeFormItemSchema projects one param (or array element) schema.
func nodeFormItemSchema(it nodeFormItem) map[string]any {
	schema := map[string]any{}
	if desc := nodeFormItemDescription(it); desc != "" {
		schema["description"] = desc
	}

	switch it.Type {
	case "boolean":
		schema["type"] = "boolean"
	case "number":
		schema["type"] = "number"
	case "integer":
		schema["type"] = "integer"
	case "array":
		schema["type"] = "array"
		if it.Item != nil {
			schema["items"] = nodeFormItemSchema(*it.Item)
		} else {
			schema["items"] = map[string]any{}
		}
	case "object":
		schema["type"] = "object"
		props := map[string]any{}
		var required []string
		for _, f := range it.Fields {
			props[f.Name] = nodeFormItemSchema(f.nodeFormItem)
			if f.Required {
				required = append(required, f.Name)
			}
		}
		schema["properties"] = props
		if len(required) > 0 {
			sort.Strings(required)
			schema["required"] = required
		}
		// An object with no declared fields is free-form by definition.
		schema["additionalProperties"] = it.AdditionalProperties || len(it.Fields) == 0
	case "any":
		// A polymorphic value: no type constraint, described in prose. Strict
		// structured-output validators accept a schema with only a description.
	default:
		// Unknown editor type degrades to string, matching the editor.
		schema["type"] = "string"
	}

	if len(it.Options) > 0 {
		values := make([]any, 0, len(it.Options))
		for _, opt := range it.Options {
			values = append(values, opt.Value)
		}
		schema["enum"] = values
	}
	return schema
}

// nodeFormItemDescription folds the param help and every conditional editor
// rule into the one free-text channel the clean subset carries.
func nodeFormItemDescription(it nodeFormItem) string {
	desc := strings.TrimSpace(it.Help)
	if it.Type == "any" && desc == "" {
		desc = "Any JSON value."
	}
	if it.Deprecated != "" {
		desc = joinSentence(desc, "Deprecated: "+it.Deprecated)
	}
	if it.VisibleWhen != nil {
		desc = joinSentence(desc, "Shown when "+nodeFormConditionText(*it.VisibleWhen)+".")
	}
	if it.RequiredWhen != nil {
		desc = joinSentence(desc, "Required when "+nodeFormConditionText(*it.RequiredWhen)+".")
	}
	for _, ce := range it.OptionsWhen {
		var values []string
		for _, opt := range ce.Options {
			values = append(values, fmt.Sprint(opt.Value))
		}
		desc = joinSentence(desc, fmt.Sprintf("When %s, the allowed values are: %s.",
			nodeFormConditionText(ce.When), strings.Join(values, ", ")))
	}
	return desc
}

// nodeFormConditionText renders a projected condition as a readable clause.
func nodeFormConditionText(c nodeFormCondition) string {
	switch {
	case len(c.AllOf) > 0:
		parts := make([]string, 0, len(c.AllOf))
		for _, child := range c.AllOf {
			parts = append(parts, nodeFormConditionText(child))
		}
		return strings.Join(parts, " and ")
	case c.AnyOf != nil && len(*c.AnyOf) > 0:
		parts := make([]string, 0, len(*c.AnyOf))
		for _, child := range *c.AnyOf {
			parts = append(parts, nodeFormConditionText(child))
		}
		return "(" + strings.Join(parts, " or ") + ")"
	case c.Not != nil:
		return "not (" + nodeFormConditionText(*c.Not) + ")"
	case c.Param == "":
		return "the condition holds"
	}

	var clauses []string
	if c.Eq != nil {
		clauses = append(clauses, fmt.Sprintf("%s = %s", c.Param, nodeFormValueText(c.Eq)))
	}
	if c.In != nil {
		values := make([]string, 0, len(*c.In))
		for _, v := range *c.In {
			values = append(values, nodeFormValueText(v))
		}
		clauses = append(clauses, fmt.Sprintf("%s is one of (%s)", c.Param, strings.Join(values, ", ")))
	}
	if c.Truthy != nil {
		if *c.Truthy {
			clauses = append(clauses, c.Param+" is set")
		} else {
			clauses = append(clauses, c.Param+" is unset")
		}
	}
	if len(clauses) == 0 {
		return "the condition holds"
	}
	return strings.Join(clauses, " and ")
}

func nodeFormValueText(v any) string {
	if v == nil {
		return "null"
	}
	if s, ok := v.(string); ok {
		return fmt.Sprintf("%q", s)
	}
	return fmt.Sprint(v)
}

// nodeFormOneOfText renders the descriptor's cross-parameter cardinality rules
// as prose, since the clean subset has no oneOf keyword.
func nodeFormOneOfText(groups []nodeFormOneOf) string {
	parts := make([]string, 0, len(groups))
	for _, g := range groups {
		names := strings.Join(g.Params, ", ")
		switch g.Mode {
		case "at_most":
			parts = append(parts, fmt.Sprintf("At most one of %s may be set.", names))
		case "at_least":
			parts = append(parts, fmt.Sprintf("At least one of %s must be set.", names))
		default:
			parts = append(parts, fmt.Sprintf("Exactly one of %s must be set.", names))
		}
	}
	return strings.Join(parts, " ")
}

// joinSentence appends b to a with exactly one sentence break.
func joinSentence(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	case strings.HasSuffix(a, ".") || strings.HasSuffix(a, "!") || strings.HasSuffix(a, "?"):
		return a + " " + b
	default:
		return a + ". " + b
	}
}
