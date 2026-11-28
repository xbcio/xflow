package main

import (
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

// writeFiles writes a deterministic map of relative path -> content.
func writeFiles(root string, files map[string]string) error {
	var paths []string
	for path := range files {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		full := filepath.Join(root, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(full, []byte(files[path]), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// snakeCase converts an API identifier to a Python-friendly snake_case name.
func snakeCase(name string) string {
	name = strings.ReplaceAll(name, "-", "_")
	var b strings.Builder
	runes := []rune(name)
	for i, r := range runes {
		if unicode.IsUpper(r) && i > 0 {
			prev := runes[i-1]
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				b.WriteByte('_')
			}
		}
		b.WriteRune(unicode.ToLower(r))
	}
	out := b.String()
	for strings.Contains(out, "__") {
		out = strings.ReplaceAll(out, "__", "_")
	}
	return out
}

// camelCase converts a snake_case field name to camelCase.
func camelCase(name string) string {
	parts := strings.Split(name, "_")
	if len(parts) == 0 {
		return name
	}
	var b strings.Builder
	b.WriteString(parts[0])
	for _, part := range parts[1:] {
		if part == "" {
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]))
		b.WriteString(part[1:])
	}
	return b.String()
}

var pythonKeywords = map[string]bool{
	"False": true, "None": true, "True": true, "and": true, "as": true,
	"assert": true, "async": true, "await": true, "break": true, "class": true,
	"continue": true, "def": true, "del": true, "elif": true, "else": true,
	"except": true, "finally": true, "for": true, "from": true, "global": true,
	"if": true, "import": true, "in": true, "is": true, "lambda": true,
	"nonlocal": true, "not": true, "or": true, "pass": true, "raise": true,
	"return": true, "try": true, "while": true, "with": true, "yield": true,
}

func isPythonKeyword(name string) bool {
	return pythonKeywords[name]
}

// pyString renders a Python string literal.
func pyString(s string) string {
	return strconv.Quote(s)
}

// pyLiteral renders a Literal[...] annotation from an enum slice.
func pyLiteral(values []any) string {
	var parts []string
	for _, value := range values {
		switch v := value.(type) {
		case string:
			parts = append(parts, pyString(v))
		case bool:
			if v {
				parts = append(parts, "True")
			} else {
				parts = append(parts, "False")
			}
		case int:
			parts = append(parts, strconv.Itoa(v))
		case float64:
			parts = append(parts, strconv.FormatFloat(v, 'g', -1, 64))
		case nil:
			parts = append(parts, "None")
		default:
			parts = append(parts, "Any")
		}
	}
	if len(parts) == 0 {
		return "str"
	}
	return "Literal[" + strings.Join(parts, ", ") + "]"
}

// tsLiteral renders a string/number/bool union from an enum slice.
func tsLiteral(values []any) string {
	var parts []string
	for _, value := range values {
		switch v := value.(type) {
		case string:
			parts = append(parts, strconv.Quote(v))
		case bool:
			if v {
				parts = append(parts, "true")
			} else {
				parts = append(parts, "false")
			}
		case int:
			parts = append(parts, strconv.Itoa(v))
		case float64:
			parts = append(parts, strconv.FormatFloat(v, 'g', -1, 64))
		case nil:
			parts = append(parts, "null")
		default:
			parts = append(parts, "unknown")
		}
	}
	if len(parts) == 0 {
		return "string"
	}
	return strings.Join(parts, " | ")
}

func isTSIdentifier(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if i == 0 {
			if !(unicode.IsLetter(r) || r == '_' || r == '$') {
				return false
			}
			continue
		}
		if !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '$') {
			return false
		}
	}
	return true
}

func tsProperty(name string) string {
	if isTSIdentifier(name) {
		return name
	}
	return strconv.Quote(name)
}

// pathVariables returns the ordered {var} names in an OpenAPI path.
func pathVariables(path string) []string {
	var out []string
	for {
		start := strings.IndexByte(path, '{')
		if start < 0 {
			break
		}
		end := strings.IndexByte(path[start:], '}')
		if end < 0 {
			break
		}
		out = append(out, path[start+1:start+end])
		path = path[start+end+1:]
	}
	return out
}

// pathParamVar maps a path parameter to the variable name used in the SDK.
func pathParamVar(name string) string {
	if name == "execID" {
		return "exec_id"
	}
	return snakeCase(name)
}

// headerParamVar maps a header name to a stable SDK variable name.
func headerParamVar(name string) string {
	switch strings.ToLower(name) {
	case "x-request-id":
		return "x_request_id"
	case "idempotency-key":
		return "idempotency_key"
	case "if-none-match":
		return "if_none_match"
	case "if-match":
		return "if_match"
	case "last-event-id":
		return "last_event_id"
	case "accept":
		return "accept"
	case "x-xflow-signature":
		return "x_xflow_signature"
	default:
		return snakeCase(name)
	}
}

// methodName returns the Python method name for an operation.
func methodName(op Operation) string {
	if op.OperationID == "streamExecutionEvents" {
		return "stream_execution_events"
	}
	return snakeCase(op.OperationID)
}

// tsMethodName returns the TypeScript method name for an operation.
func tsMethodName(op Operation) string {
	return op.OperationID
}

// modelOrder returns schema names with every allOf base before its subclass,
// preserving deterministic alphabetical ordering among independent models.
func modelOrder(spec *Spec) []string {
	var order []string
	state := map[string]int{}
	var visit func(name string)
	visit = func(name string) {
		if state[name] != 0 {
			return
		}
		state[name] = 1
		schema := spec.Schemas[name]
		if schema != nil {
			for _, base := range shapeOf(schema).Bases {
				visit(base)
			}
		}
		state[name] = 2
		order = append(order, name)
	}
	for _, name := range sortedKeys(spec.Schemas) {
		visit(name)
	}
	return order
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
