package main

import (
	"strings"
)

// objectShape is the merged property view of a schema, including allOf bases.
type objectShape struct {
	Bases        []string
	Props        map[string]map[string]any
	Required     map[string]bool
	BaseRequired map[string]bool
	BaseProps    map[string]map[string]any
}

// shapeOf merges an object schema's own properties with every inline allOf
// member. Referenced members become bases and are not expanded into Props.
func shapeOf(schema map[string]any) objectShape {
	shape := objectShape{
		Props:        map[string]map[string]any{},
		Required:     map[string]bool{},
		BaseRequired: map[string]bool{},
		BaseProps:    map[string]map[string]any{},
	}
	mergeObject(&shape, schema, true)
	return shape
}

func mergeObject(shape *objectShape, schema map[string]any, top bool) {
	if schema == nil {
		return
	}
	for _, member := range asSlice(schema["allOf"]) {
		m := asMap(member)
		if m == nil {
			continue
		}
		if ref := asString(m["$ref"]); ref != "" {
			name := refName(ref)
			shape.Bases = appendUnique(shape.Bases, name)
			continue
		}
		mergeObject(shape, m, false)
	}
	if props := asMap(schema["properties"]); props != nil {
		for name, value := range props {
			shape.Props[name] = asMap(value)
		}
		if top {
			for name, value := range props {
				shape.BaseProps[name] = asMap(value)
			}
		}
	}
	for _, value := range asSlice(schema["required"]) {
		if name := asString(value); name != "" {
			shape.Required[name] = true
			if top {
				shape.BaseRequired[name] = true
			}
		}
	}
}

func appendUnique(list []string, value string) []string {
	for _, existing := range list {
		if existing == value {
			return list
		}
	}
	return append(list, value)
}

// pyType renders a Python type annotation for a schema. Model references are
// quoted so declaration order never matters.
func pyType(schema map[string]any) string {
	if schema == nil {
		return "Any"
	}
	if ref := asString(schema["$ref"]); ref != "" {
		return pyString(refName(ref))
	}
	if members := asSlice(schema["allOf"]); len(members) == 1 {
		return pyType(asMap(members[0]))
	}
	if members := asSlice(schema["oneOf"]); len(members) > 0 {
		return pyUnion(members)
	}
	if members := asSlice(schema["anyOf"]); len(members) > 0 {
		return pyUnion(members)
	}
	switch t := schema["type"].(type) {
	case string:
		return pyTypeName(t, schema)
	case []any:
		var parts []string
		for _, value := range t {
			if name := asString(value); name != "" {
				parts = append(parts, pyTypeName(name, schema))
			}
		}
		if len(parts) == 0 {
			return "Any"
		}
		if len(parts) == 1 {
			return parts[0]
		}
		return "Union[" + strings.Join(dedupe(parts), ", ") + "]"
	}
	if props := asMap(schema["properties"]); len(props) > 0 {
		return "dict[str, Any]"
	}
	if _, hasType := schema["type"]; !hasType {
		if _, hasAdditional := schema["additionalProperties"]; !hasAdditional {
			return "Any"
		}
	}
	return pyAdditional(schema)
}

func pyTypeName(name string, schema map[string]any) string {
	switch name {
	case "string":
		if values := asSlice(schema["enum"]); len(values) > 0 {
			return pyLiteral(values)
		}
		return "str"
	case "integer":
		return "int"
	case "number":
		return "float"
	case "boolean":
		return "bool"
	case "null":
		return "None"
	case "array":
		return "list[" + pyType(asMap(schema["items"])) + "]"
	case "object":
		return pyAdditional(schema)
	default:
		return "Any"
	}
}

func pyAdditional(schema map[string]any) string {
	switch ap := schema["additionalProperties"].(type) {
	case bool:
		if ap {
			return "dict[str, Any]"
		}
	case map[string]any:
		return "dict[str, " + pyType(ap) + "]"
	case nil:
		if props := asMap(schema["properties"]); len(props) > 0 {
			return "dict[str, Any]"
		}
	}
	return "dict[str, Any]"
}

func pyUnion(members []any) string {
	var parts []string
	for _, member := range members {
		parts = append(parts, pyType(asMap(member)))
	}
	parts = dedupe(parts)
	if len(parts) == 0 {
		return "Any"
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return "Union[" + strings.Join(parts, ", ") + "]"
}

// tsType renders a TypeScript type for a schema.
func tsType(schema map[string]any) string {
	if schema == nil {
		return "unknown"
	}
	if ref := asString(schema["$ref"]); ref != "" {
		return refName(ref)
	}
	if members := asSlice(schema["allOf"]); len(members) == 1 {
		return tsType(asMap(members[0]))
	}
	if members := asSlice(schema["oneOf"]); len(members) > 0 {
		return tsUnion(members)
	}
	if members := asSlice(schema["anyOf"]); len(members) > 0 {
		return tsUnion(members)
	}
	switch t := schema["type"].(type) {
	case string:
		return tsTypeName(t, schema)
	case []any:
		var parts []string
		for _, value := range t {
			if name := asString(value); name != "" {
				parts = append(parts, tsTypeName(name, schema))
			}
		}
		parts = dedupe(parts)
		if len(parts) == 0 {
			return "unknown"
		}
		return strings.Join(parts, " | ")
	}
	if props := asMap(schema["properties"]); len(props) > 0 {
		return "Record<string, unknown>"
	}
	if _, hasType := schema["type"]; !hasType {
		if _, hasAdditional := schema["additionalProperties"]; !hasAdditional {
			return "unknown"
		}
	}
	return tsAdditional(schema)
}

func tsTypeName(name string, schema map[string]any) string {
	switch name {
	case "string":
		if values := asSlice(schema["enum"]); len(values) > 0 {
			return tsLiteral(values)
		}
		return "string"
	case "integer", "number":
		return "number"
	case "boolean":
		return "boolean"
	case "null":
		return "null"
	case "array":
		return "Array<" + tsType(asMap(schema["items"])) + ">"
	case "object":
		return tsAdditional(schema)
	default:
		return "unknown"
	}
}

func tsAdditional(schema map[string]any) string {
	switch ap := schema["additionalProperties"].(type) {
	case bool:
		if ap {
			return "Record<string, unknown>"
		}
	case map[string]any:
		return "Record<string, " + tsType(ap) + ">"
	}
	return "Record<string, unknown>"
}

func tsUnion(members []any) string {
	var parts []string
	for _, member := range members {
		parts = append(parts, tsType(asMap(member)))
	}
	parts = dedupe(parts)
	if len(parts) == 0 {
		return "unknown"
	}
	return strings.Join(parts, " | ")
}

func dedupe(parts []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, part := range parts {
		if seen[part] {
			continue
		}
		seen[part] = true
		out = append(out, part)
	}
	return out
}

// isObjectModel reports whether a schema should be rendered as an object
// declaration rather than a type alias.
func isObjectModel(schema map[string]any) bool {
	if schema == nil {
		return false
	}
	if len(asSlice(schema["allOf"])) > 0 {
		return true
	}
	if asString(schema["$ref"]) != "" {
		return false
	}
	switch t := schema["type"].(type) {
	case string:
		if t != "object" {
			return false
		}
	case []any:
		return false
	case nil:
		if len(asMap(schema["properties"])) == 0 {
			return false
		}
	default:
		return false
	}
	if len(asMap(schema["properties"])) == 0 {
		if ap := schema["additionalProperties"]; ap != nil {
			return false
		}
	}
	return true
}
