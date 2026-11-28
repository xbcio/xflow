package agent

import (
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

const agentModulePath = "github.com/xbcio/xflow"

// TestExtensionProductionImportsAreStandalone pins the module's dependency
// contract: ext/agent may import the Go standard library, types,
// internal/netguard and node/registry, and nothing else. In particular it must
// not reach into engine/, node/, node/internal/, service/ or cmd/.
func TestExtensionProductionImportsAreStandalone(t *testing.T) {
	root := agentRepoRoot(t)
	dir := filepath.Join(root, "ext", "agent")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read ext/agent: %v", err)
	}

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("unquote import in %s: %v", name, err)
			}
			if !allowedAgentImport(importPath) {
				t.Errorf("%s imports %q; ext/agent may import only stdlib, types, internal/netguard and node/registry", name, importPath)
			}
		}
	}
}

func allowedAgentImport(importPath string) bool {
	switch importPath {
	case agentModulePath + "/types",
		agentModulePath + "/internal/netguard",
		agentModulePath + "/node/registry":
		return true
	}
	first := importPath
	if index := strings.IndexByte(first, '/'); index >= 0 {
		first = first[:index]
	}
	// Standard-library import paths have no dot in their first element.
	return !strings.Contains(first, ".")
}

// TestEngineDoesNotImportAgentExtension verifies the architectural promise at
// the heart of Task 18: enabling agent-native nodes must not give engine/ an AI
// dependency. go list -deps reports the production dependency graph, so test
// imports do not mask a regression.
func TestEngineDoesNotImportAgentExtension(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("go toolchain unavailable: %v", err)
	}
	root := agentRepoRoot(t)
	cmd := exec.Command(goBin, "list", "-deps", "./...")
	cmd.Dir = filepath.Join(root, "engine")
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -deps ./... in engine: %v", err)
	}
	for _, line := range strings.Split(string(output), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == agentModulePath+"/ext/agent" || strings.HasPrefix(pkg, agentModulePath+"/ext/agent/") {
			t.Fatalf("engine depends on %s; ext/agent must remain opt-in and outside the engine dependency graph", pkg)
		}
	}
}

func agentRepoRoot(t *testing.T) string {
	t.Helper()
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate ext/agent test source")
	}
	if !filepath.IsAbs(sourceFile) {
		absolute, err := filepath.Abs(sourceFile)
		if err != nil {
			t.Fatalf("resolve %s: %v", sourceFile, err)
		}
		sourceFile = absolute
	}
	for dir := filepath.Dir(sourceFile); ; dir = filepath.Dir(dir) {
		if info, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil && !info.IsDir() {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
	}
	t.Fatalf("find repository root from %s", sourceFile)
	return ""
}
