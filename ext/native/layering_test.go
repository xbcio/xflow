package native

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

const nativeModulePath = "github.com/xbcio/xflow"

// TestExtensionProductionImportsAreStandalone pins ext/native's dependency
// contract: the standard library, types, node/registry and ext/native/sandbox.
func TestExtensionProductionImportsAreStandalone(t *testing.T) {
	root := nativeRepoRoot(t)
	dir := filepath.Join(root, "ext", "native")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read ext/native: %v", err)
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
			p, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("unquote import in %s: %v", name, err)
			}
			if !allowedNativeImport(p) {
				t.Errorf("%s imports %q; ext/native may import only stdlib, types, node/registry and ext/native/sandbox", name, p)
			}
		}
	}
}

func allowedNativeImport(p string) bool {
	switch p {
	case nativeModulePath + "/types",
		nativeModulePath + "/node/registry",
		nativeModulePath + "/ext/native/sandbox":
		return true
	}
	first := p
	if i := strings.IndexByte(first, '/'); i >= 0 {
		first = first[:i]
	}
	return !strings.Contains(first, ".")
}

// TestEngineDoesNotImportNativeExtension asserts engine/ never gains a
// dependency on ext/native, using the production dependency graph.
func TestEngineDoesNotImportNativeExtension(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("go toolchain unavailable: %v", err)
	}
	root := nativeRepoRoot(t)
	cmd := exec.Command(goBin, "list", "-deps", "./...")
	cmd.Dir = filepath.Join(root, "engine")
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -deps ./... in engine: %v", err)
	}
	for _, line := range strings.Split(string(output), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == nativeModulePath+"/ext/native" || strings.HasPrefix(pkg, nativeModulePath+"/ext/native/") {
			t.Fatalf("engine depends on %s; ext/native must stay opt-in and outside the engine dependency graph", pkg)
		}
	}
}

func nativeRepoRoot(t *testing.T) string {
	t.Helper()
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate ext/native test source")
	}
	for dir := filepath.Dir(sourceFile); ; dir = filepath.Dir(dir) {
		if info, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil && !info.IsDir() {
			return dir
		}
		if parent := filepath.Dir(dir); parent == dir {
			break
		}
	}
	t.Fatalf("find repository root from %s", sourceFile)
	return ""
}
