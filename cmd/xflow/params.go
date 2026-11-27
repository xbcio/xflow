package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/xbcio/xflow/types"
)

// splitKV parses the two spellings used by -p, --input-field and -d:
//
//	key=value       a string value
//	key:=<json>     a typed JSON literal (number, bool, object, array, null)
func splitKV(raw string) (key string, value any, err error) {
	idx := strings.Index(raw, "=")
	if idx <= 0 {
		return "", nil, usageError(fmt.Sprintf("invalid assignment %q", raw), "Use key=value or key:=<json>.")
	}
	key = raw[:idx]
	valueText := raw[idx+1:]
	if strings.HasSuffix(key, ":") {
		key = strings.TrimSuffix(key, ":")
		if key == "" {
			return "", nil, usageError(fmt.Sprintf("invalid assignment %q", raw), "The key before := must not be empty.")
		}
		var typed any
		dec := json.NewDecoder(strings.NewReader(valueText))
		dec.UseNumber()
		if err := dec.Decode(&typed); err != nil {
			return "", nil, usageError(fmt.Sprintf("invalid JSON literal in %q: %v", raw, err), "Use key:=<valid JSON>, e.g. amount:=1580.50.")
		}
		return key, typed, nil
	}
	if key == "" {
		return "", nil, usageError(fmt.Sprintf("invalid assignment %q", raw), "The key must not be empty.")
	}
	return key, valueText, nil
}

func parseAssignments(raw []string) (map[string]any, error) {
	out := map[string]any{}
	for _, item := range raw {
		key, value, err := splitKV(item)
		if err != nil {
			return nil, err
		}
		out[key] = value
	}
	return out, nil
}

// readDocumentArg accepts inline JSON/YAML, @path, or - (stdin).
func (a *app) readDocumentArg(label, value string) (map[string]any, error) {
	data, err := a.readRawArg(label, value)
	if err != nil {
		return nil, err
	}
	decoded, err := decodeDocument(data)
	if err != nil {
		return nil, usageWithCause(fmt.Sprintf("parse %s", label), err)
	}
	m, ok := decoded.(map[string]any)
	if !ok {
		return nil, usageError(fmt.Sprintf("%s must be a JSON/YAML object", label), "")
	}
	return m, nil
}

func (a *app) readDocumentFile(label, path string) (map[string]any, error) {
	var data []byte
	var err error
	if path == "-" {
		data, err = io.ReadAll(a.stdin)
	} else {
		data, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, usageWithCause(fmt.Sprintf("read %s %s", label, path), err)
	}
	decoded, err := decodeDocument(data)
	if err != nil {
		return nil, usageWithCause(fmt.Sprintf("parse %s", label), err)
	}
	m, ok := decoded.(map[string]any)
	if !ok {
		return nil, usageError(fmt.Sprintf("%s must be a JSON/YAML object", label), "")
	}
	return m, nil
}

func (a *app) readRawArg(label, value string) ([]byte, error) {
	switch {
	case value == "-":
		data, err := io.ReadAll(a.stdin)
		if err != nil {
			return nil, fmt.Errorf("read %s from stdin: %w", label, err)
		}
		return data, nil
	case strings.HasPrefix(value, "@"):
		path := strings.TrimPrefix(value, "@")
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, usageWithCause(fmt.Sprintf("read %s file %s", label, path), err)
		}
		return data, nil
	default:
		return []byte(value), nil
	}
}

func decodeDocument(data []byte) (any, error) {
	var decoded any
	if err := yaml.Unmarshal(data, &decoded); err != nil {
		return nil, err
	}
	return normalizeYAML(decoded), nil
}

func normalizeYAML(v any) any {
	switch node := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(node))
		for k, val := range node {
			out[k] = normalizeYAML(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(node))
		for k, val := range node {
			out[fmt.Sprint(k)] = normalizeYAML(val)
		}
		return out
	case []any:
		out := make([]any, len(node))
		for i, val := range node {
			out[i] = normalizeYAML(val)
		}
		return out
	default:
		return v
	}
}

func mapToWorkflowDef(m map[string]any) (*types.WorkflowDef, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	var def types.WorkflowDef
	if err := json.Unmarshal(data, &def); err != nil {
		return nil, err
	}
	return &def, nil
}

func bodyMap(value any) map[string]any {
	if m, ok := value.(map[string]any); ok {
		return m
	}
	return map[string]any{}
}

// decodeJSONValue decodes a raw payload with json.Number, matching every other
// CLI decode so large integers and money values survive unchanged.
func decodeJSONValue(raw []byte) (any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}
