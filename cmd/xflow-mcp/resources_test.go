package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestEmbeddedExamplesMatchDocs keeps the standalone examples in lockstep with
// the shipped ones. A drifted copy would teach an MCP client a definition that
// no longer validates.
func TestEmbeddedExamplesMatchDocs(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "docs", "dsl-samples", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("no docs samples found")
	}
	for _, path := range paths {
		name := strings.TrimSuffix(filepath.Base(path), ".yaml")
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		got, err := readExample(name)
		if err != nil {
			t.Errorf("%s: embedded copy missing: %v", name, err)
			continue
		}
		if got != string(want) {
			t.Errorf("%s: embedded copy differs from docs/dsl-samples; copy it again", name)
		}
	}
}

func TestResourceCatalogCoversThreeSets(t *testing.T) {
	resources := resourceCatalog()
	uris := map[string]bool{}
	for _, r := range resources {
		uris[r.URI] = true
	}
	if !uris[workflowSchemaURI] || !uris[expressionReferenceURI] {
		t.Fatalf("server-backed resources missing: %v", uris)
	}
	examples := 0
	for uri := range uris {
		if strings.HasPrefix(uri, exampleURIPrefix) {
			examples++
		}
	}
	if examples == 0 {
		t.Fatal("no example resources")
	}
}

func TestReadExampleRejectsTraversal(t *testing.T) {
	for _, name := range []string{"../schemas", "a/b", ".."} {
		if _, err := readExample(name); err == nil {
			t.Errorf("readExample(%q) accepted a traversal-shaped name", name)
		}
	}
}
