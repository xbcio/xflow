// Package main implements the deterministic Python and TypeScript SDK
// generator for api/openapi/xflow-v1.yaml.
package main

import (
	"flag"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// Spec is the subset of the OpenAPI document the generator consumes.
type Spec struct {
	Paths      map[string]map[string]any
	Schemas    map[string]map[string]any
	Parameters map[string]map[string]any
	Responses  map[string]map[string]any
}

// Param is one resolved OpenAPI parameter.
type Param struct {
	Name     string
	In       string
	Required bool
	Schema   map[string]any
}

// Body is the resolved request body of an operation.
type Body struct {
	Required     bool
	ContentTypes []string
	Schema       map[string]any
	// SameSchema is true when every content type carries an equal schema; the
	// generated SDK then keeps the precise body type instead of widening to Any.
	SameSchema bool
}

// Operation is one path + HTTP method pair.
type Operation struct {
	Path          string
	Method        string
	OperationID   string
	Summary       string
	Params        []Param
	Body          *Body
	Responses     map[string]map[string]any
	Authenticated bool
}

// main parses the flags and writes both SDKs.
func main() {
	specPath := flag.String("spec", "api/openapi/xflow-v1.yaml", "OpenAPI document to generate from")
	pythonOut := flag.String("python-out", "sdk/python", "Python SDK output directory")
	tsOut := flag.String("ts-out", "sdk/typescript", "TypeScript SDK output directory")
	flag.Parse()
	if err := run(*specPath, *pythonOut, *tsOut); err != nil {
		fmt.Fprintln(os.Stderr, "sdkgen:", err)
		os.Exit(1)
	}
}

// run loads the spec and atomically writes every generated file.
func run(specPath, pythonOut, tsOut string) error {
	spec, err := loadSpec(specPath)
	if err != nil {
		return err
	}
	ops := spec.Operations()
	pythonFiles, err := generatePython(spec, ops)
	if err != nil {
		return err
	}
	typescriptFiles, err := generateTypeScript(spec, ops)
	if err != nil {
		return err
	}
	if err := writeFiles(pythonOut, pythonFiles); err != nil {
		return err
	}
	return writeFiles(tsOut, typescriptFiles)
}

// loadSpec reads and normalizes the OpenAPI document.
func loadSpec(path string) (*Spec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read spec: %w", err)
	}
	var root map[string]any
	if err := yaml.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("parse spec: %w", err)
	}
	components := asMap(root["components"])
	if components == nil {
		return nil, fmt.Errorf("spec has no components object")
	}
	spec := &Spec{
		Paths:      schemaMap(asMap(root["paths"])),
		Schemas:    schemaMap(asMap(components["schemas"])),
		Parameters: schemaMap(asMap(components["parameters"])),
		Responses:  schemaMap(asMap(components["responses"])),
	}
	if spec.Paths == nil {
		return nil, fmt.Errorf("spec has no paths object")
	}
	if spec.Schemas == nil {
		return nil, fmt.Errorf("spec has no component schemas")
	}
	return spec, nil
}

func schemaMap(in map[string]any) map[string]map[string]any {
	out := make(map[string]map[string]any, len(in))
	for key, value := range in {
		if m := asMap(value); m != nil {
			out[key] = m
		}
	}
	return out
}

// Operations returns every path/method operation in deterministic order.
func (s *Spec) Operations() []Operation {
	var paths []string
	for path := range s.Paths {
		paths = append(paths, path)
	}
	sort.Strings(paths)

	var ops []Operation
	for _, path := range paths {
		item := s.Paths[path]
		var methods []string
		for method := range item {
			switch method {
			case "get", "post", "put", "patch", "delete", "head", "options":
				methods = append(methods, method)
			}
		}
		sort.Strings(methods)
		for _, method := range methods {
			opMap := asMap(item[method])
			if opMap == nil {
				continue
			}
			op := Operation{
				Path:          path,
				Method:        strings.ToUpper(method),
				OperationID:   asString(opMap["operationId"]),
				Summary:       firstLine(asString(opMap["summary"])),
				Responses:     responseMap(asMap(opMap["responses"])),
				Authenticated: operationAuthenticated(opMap),
			}
			if op.OperationID == "" {
				op.OperationID = operationIDFromPath(method, path)
			}
			op.Params = s.resolveParameters(item, opMap)
			op.Body = s.resolveBody(opMap)
			ops = append(ops, op)
		}
	}
	return ops
}

func (s *Spec) resolveParameters(pathItem, op map[string]any) []Param {
	var raw []any
	raw = append(raw, asSlice(pathItem["parameters"])...)
	raw = append(raw, asSlice(op["parameters"])...)

	var params []Param
	seen := map[string]bool{}
	for _, item := range raw {
		param := s.resolveParameter(asMap(item))
		if param.Name == "" || param.In == "" {
			continue
		}
		key := param.In + ":" + param.Name
		if seen[key] {
			continue
		}
		seen[key] = true
		params = append(params, param)
	}
	return params
}

func (s *Spec) resolveParameter(m map[string]any) Param {
	if m == nil {
		return Param{}
	}
	if ref := asString(m["$ref"]); ref != "" {
		m = s.Parameters[refName(ref)]
		if m == nil {
			return Param{}
		}
	}
	return Param{
		Name:     asString(m["name"]),
		In:       asString(m["in"]),
		Required: asBool(m["required"]),
		Schema:   asMap(m["schema"]),
	}
}

func (s *Spec) resolveBody(op map[string]any) *Body {
	requestBody := asMap(op["requestBody"])
	if requestBody == nil {
		return nil
	}
	if ref := asString(requestBody["$ref"]); ref != "" {
		// The spec does not use component request bodies today, but resolving
		// one keeps the generator honest if that changes.
		requestBody = s.Responses[refName(ref)]
		if requestBody == nil {
			return nil
		}
	}
	content := asMap(requestBody["content"])
	if content == nil {
		return nil
	}
	var types []string
	for ct := range content {
		types = append(types, ct)
	}
	sort.Strings(types)
	if len(types) == 0 {
		return nil
	}
	chosen := types[0]
	for _, ct := range types {
		if ct == "application/json" {
			chosen = ct
			break
		}
	}
	var schema map[string]any
	if media := asMap(content[chosen]); media != nil {
		// Keep the top-level $ref so model references stay named in SDK
		// signatures; nested refs are rendered by pyType/tsType anyway.
		schema = asMap(media["schema"])
	}
	sameSchema := true
	for _, ct := range types {
		media := asMap(content[ct])
		if media == nil || !reflect.DeepEqual(asMap(media["schema"]), schema) {
			sameSchema = false
			break
		}
	}
	return &Body{
		Required:     asBool(requestBody["required"]),
		ContentTypes: types,
		Schema:       schema,
		SameSchema:   sameSchema,
	}
}

func (s *Spec) responseDataSchema(op Operation) map[string]any {
	for _, status := range []string{"200", "201", "202"} {
		response := s.resolveResponse(op.Responses[status])
		if response == nil {
			continue
		}
		content := asMap(response["content"])
		if content == nil {
			continue
		}
		media := asMap(content["application/json"])
		if media == nil {
			continue
		}
		schema := asMap(media["schema"])
		if data := envelopeDataSchema(schema); data != nil {
			return data
		}
		return schema
	}
	return nil
}

func (s *Spec) resolveResponse(response map[string]any) map[string]any {
	if response == nil {
		return nil
	}
	if ref := asString(response["$ref"]); ref != "" {
		return s.Responses[refName(ref)]
	}
	return response
}

func responseMap(in map[string]any) map[string]map[string]any {
	out := make(map[string]map[string]any, len(in))
	for status, value := range in {
		if m := asMap(value); m != nil {
			out[status] = m
		}
	}
	return out
}

func operationAuthenticated(op map[string]any) bool {
	security, ok := op["security"]
	if !ok {
		return true
	}
	list, ok := security.([]any)
	if !ok {
		return true
	}
	return len(list) > 0
}

func operationIDFromPath(method, path string) string {
	parts := strings.FieldsFunc(path, func(r rune) bool { return r == '/' || r == '{' || r == '}' || r == '-' })
	id := strings.ToLower(method)
	for _, part := range parts {
		if part == "" || part == "v1" {
			continue
		}
		id += strings.ToUpper(part[:1]) + part[1:]
	}
	return id
}

// envelopeDataSchema returns the `data` property schema of an
// allOf[Envelope, {properties: {data: X}}] response shape.
func envelopeDataSchema(schema map[string]any) map[string]any {
	if schema == nil {
		return nil
	}
	for _, member := range asSlice(schema["allOf"]) {
		m := asMap(member)
		if m == nil {
			continue
		}
		props := asMap(m["properties"])
		if props == nil {
			continue
		}
		if data, ok := props["data"]; ok {
			return asMap(data)
		}
	}
	return nil
}

func refName(ref string) string {
	const prefix = "#/components/schemas/"
	if strings.HasPrefix(ref, prefix) {
		return strings.TrimPrefix(ref, prefix)
	}
	if i := strings.LastIndex(ref, "/"); i >= 0 {
		return ref[i+1:]
	}
	return ref
}

// ResponseKind classifies a success response body.
type ResponseKind int

const (
	ResponseJSON ResponseKind = iota
	ResponseBytes
	ResponseNone
	ResponseHeaders
	ResponseSSE
)

func responseKind(op Operation) ResponseKind {
	for _, status := range []string{"200", "201", "202"} {
		response := op.Responses[status]
		if response == nil {
			continue
		}
		content := asMap(response["content"])
		if content == nil {
			if strings.EqualFold(op.Method, "HEAD") {
				return ResponseHeaders
			}
			continue
		}
		if _, ok := content["text/event-stream"]; ok {
			return ResponseSSE
		}
		if _, ok := content["application/octet-stream"]; ok {
			if _, jsonOK := content["application/json"]; !jsonOK {
				return ResponseBytes
			}
		}
		if _, ok := content["application/json"]; ok {
			return ResponseJSON
		}
		return ResponseBytes
	}
	if strings.EqualFold(op.Method, "HEAD") {
		return ResponseHeaders
	}
	return ResponseNone
}

// --- generic YAML helpers -------------------------------------------------

func asMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func asSlice(v any) []any {
	if s, ok := v.([]any); ok {
		return s
	}
	return nil
}

func asString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func asBool(v any) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return false
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return s
}
