package main

import (
	"embed"
	"fmt"
	"path"
	"sort"
	"strings"
)

// curatedExamples embeds the shipped DSL samples so the authoring resources
// work standalone: an MCP client needs no server, checkout, or docs directory
// to read a valid starting point. TestEmbeddedExamplesMatchDocs keeps these
// copies in lockstep with docs/dsl-samples/.
//
//go:embed examples/*.yaml
var curatedExamples embed.FS

const workflowSchemaURI = "xflow://schemas/workflow"
const expressionReferenceURI = "xflow://reference/expressions"
const exampleURIPrefix = "xflow://examples/"

// mcpResource is one readable resource: its advertised metadata plus the body
// resources/read returns.
type mcpResource struct {
	URI         string
	Name        string
	Description string
	MIMEType    string
	Text        string
}

func (r mcpResource) descriptor() map[string]any {
	out := map[string]any{
		"uri":         r.URI,
		"name":        r.Name,
		"description": r.Description,
		"mimeType":    r.MIMEType,
	}
	return out
}

func (r mcpResource) content() map[string]any {
	return map[string]any{
		"uri":      r.URI,
		"mimeType": r.MIMEType,
		"text":     r.Text,
	}
}

// resourceCatalog is the static part of the catalog. The workflow schema and
// expression reference are fetched from the server per read (they are the
// server's contract and may include runner types); the examples are local.
func resourceCatalog() []mcpResource {
	resources := []mcpResource{
		{
			URI:         workflowSchemaURI,
			Name:        "WorkflowDef JSON Schema",
			Description: "LLM-friendly JSON Schema for an XFlow workflow definition. Read this before authoring nodes, connections, settings, options or credentials.",
			MIMEType:    "application/schema+json",
		},
		{
			URI:         expressionReferenceURI,
			Name:        "Expression reference",
			Description: "The ${{ ... }} expression syntax, every context root ($input, $nodes, $vars, $config, $params, $runtime, $supplies, $execution, $workflow), loop roots, and callable functions.",
			MIMEType:    "application/json",
		},
	}
	names := exampleNames()
	for _, name := range names {
		text, err := readExample(name)
		if err != nil {
			continue
		}
		resources = append(resources, mcpResource{
			URI:         exampleURIPrefix + name,
			Name:        "Example: " + name,
			Description: "Curated, valid XFlow DSL sample. Use it as a shape reference, then validate any edit with xflow_validate_workflow.",
			MIMEType:    "application/yaml",
			Text:        text,
		})
	}
	return resources
}

func exampleNames() []string {
	entries, err := curatedExamples.ReadDir("examples")
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		names = append(names, strings.TrimSuffix(e.Name(), ".yaml"))
	}
	sort.Strings(names)
	return names
}

func readExample(name string) (string, error) {
	if strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
		return "", fmt.Errorf("invalid example name %q", name)
	}
	raw, err := curatedExamples.ReadFile(path.Join("examples", name+".yaml"))
	if err != nil {
		return "", err
	}
	return string(raw), nil
}
