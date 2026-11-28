package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func testSpecPath(t *testing.T) string {
	t.Helper()
	path := filepath.Join("..", "..", "api", "openapi", "xflow-v1.yaml")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("spec not found at %s: %v", path, err)
	}
	return path
}

func TestGenerateDeterministic(t *testing.T) {
	specPath := testSpecPath(t)
	first := t.TempDir()
	second := t.TempDir()
	if err := run(specPath, filepath.Join(first, "python"), filepath.Join(first, "typescript")); err != nil {
		t.Fatalf("first generation: %v", err)
	}
	if err := run(specPath, filepath.Join(second, "python"), filepath.Join(second, "typescript")); err != nil {
		t.Fatalf("second generation: %v", err)
	}
	firstFiles := walkFiles(t, first)
	secondFiles := walkFiles(t, second)
	if len(firstFiles) != len(secondFiles) {
		t.Fatalf("file count differs: %d vs %d", len(firstFiles), len(secondFiles))
	}
	for name, firstBody := range firstFiles {
		secondBody, ok := secondFiles[name]
		if !ok {
			t.Fatalf("second generation is missing %s", name)
		}
		if string(firstBody) != string(secondBody) {
			t.Fatalf("%s is not byte-for-byte reproducible", name)
		}
	}
}

func TestEveryOperationIsGenerated(t *testing.T) {
	specPath := testSpecPath(t)
	spec, err := loadSpec(specPath)
	if err != nil {
		t.Fatalf("load spec: %v", err)
	}
	ops := spec.Operations()
	expected := countOperations(t, specPath)
	if len(ops) != expected {
		t.Fatalf("parsed %d operations, spec declares %d", len(ops), expected)
	}

	py, err := generatePython(spec, ops)
	if err != nil {
		t.Fatalf("generate python: %v", err)
	}
	ts, err := generateTypeScript(spec, ops)
	if err != nil {
		t.Fatalf("generate typescript: %v", err)
	}
	pyClient := py["xflow_sdk/client.py"]
	tsClient := ts["src/client.ts"]

	for _, op := range ops {
		if op.OperationID == "" {
			t.Errorf("%s %s has no operationId", op.Method, op.Path)
			continue
		}
		if !strings.Contains(pyClient, "def "+methodName(op)+"(") {
			t.Errorf("python client is missing %s (%s %s)", methodName(op), op.Method, op.Path)
		}
		if !strings.Contains(tsClient, "async "+tsMethodName(op)+"(") &&
			!strings.Contains(tsClient, "async *"+tsMethodName(op)+"(") {
			t.Errorf("typescript client is missing %s (%s %s)", tsMethodName(op), op.Method, op.Path)
		}
	}
}

func TestEverySchemaIsGenerated(t *testing.T) {
	specPath := testSpecPath(t)
	spec, err := loadSpec(specPath)
	if err != nil {
		t.Fatalf("load spec: %v", err)
	}
	ops := spec.Operations()
	py, err := generatePython(spec, ops)
	if err != nil {
		t.Fatalf("generate python: %v", err)
	}
	ts, err := generateTypeScript(spec, ops)
	if err != nil {
		t.Fatalf("generate typescript: %v", err)
	}
	pyModels := py["xflow_sdk/models.py"]
	tsTypes := ts["src/types.ts"]
	for name := range spec.Schemas {
		if !strings.Contains(pyModels, "class "+name+"(") &&
			!strings.Contains(pyModels, name+": TypeAlias =") {
			t.Errorf("python models.py is missing %s", name)
		}
		if !strings.Contains(tsTypes, "interface "+name+" ") &&
			!strings.Contains(tsTypes, "type "+name+" =") {
			t.Errorf("typescript types.ts is missing %s", name)
		}
	}
}

func TestAllParameterKindsAreGenerated(t *testing.T) {
	specPath := testSpecPath(t)
	spec, err := loadSpec(specPath)
	if err != nil {
		t.Fatalf("load spec: %v", err)
	}
	ops := spec.Operations()
	py, _ := generatePython(spec, ops)
	ts, _ := generateTypeScript(spec, ops)
	pyClient := py["xflow_sdk/client.py"]
	tsClient := ts["src/client.ts"]

	// Path, query, header, body and idempotency coverage, each anchored to a
	// stable operation from the spec.
	cases := []struct {
		name string
		py   []string
		ts   []string
	}{
		{
			name: "path parameter",
			py:   []string{"def get_workflow_version(self, id: str, version: str"},
			ts:   []string{"async getWorkflowVersion(id: string, version: string"},
		},
		{
			name: "query parameter",
			py:   []string{`query={"created_after": created_after, "created_before": created_before`},
			ts:   []string{`created_after: opts.createdAfter`, `created_before: opts.createdBefore`},
		},
		{
			name: "header parameter",
			py:   []string{`"If-None-Match": if_none_match`},
			ts:   []string{`"If-None-Match": opts.ifNoneMatch`},
		},
		{
			name: "request body",
			py:   []string{`body: "WorkflowDefWithEditorMetadata"`},
			ts:   []string{`body: WorkflowDefWithEditorMetadata`},
		},
		{
			name: "idempotency key",
			py:   []string{`idempotency_key=idempotency_key`},
			ts:   []string{`idempotencyKey: opts.idempotencyKey`},
		},
		{
			name: "SSE stream",
			py:   []string{`def stream_execution_events(`},
			ts:   []string{`async *streamExecutionEvents(`},
		},
	}
	for _, testCase := range cases {
		for _, needle := range testCase.py {
			if !strings.Contains(pyClient, needle) {
				t.Errorf("%s: python client is missing %q", testCase.name, needle)
			}
		}
		for _, needle := range testCase.ts {
			if !strings.Contains(tsClient, needle) {
				t.Errorf("%s: typescript client is missing %q", testCase.name, needle)
			}
		}
	}
}

func walkFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(relative)] = body
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return files
}

func countOperations(t *testing.T, path string) int {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read spec: %v", err)
	}
	var root map[string]any
	if err := yaml.Unmarshal(raw, &root); err != nil {
		t.Fatalf("parse spec: %v", err)
	}
	paths := asMap(root["paths"])
	count := 0
	for _, item := range paths {
		for method := range asMap(item) {
			switch method {
			case "get", "post", "put", "patch", "delete", "head", "options":
				count++
			}
		}
	}
	return count
}
