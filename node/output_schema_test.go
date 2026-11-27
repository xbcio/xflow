package node_test

import (
	"sort"
	"testing"

	"github.com/xbcio/xflow/node"
	"github.com/xbcio/xflow/types"
)

// TestTopBuiltinsDeclareOutputSchema pins that the high-frequency builtins
// describe their real output object. The compiler uses the schema to reject
// typos in static $nodes['name'].field references, so a missing or wrong entry
// here either disables that check or rejects a correct definition.
func TestTopBuiltinsDeclareOutputSchema(t *testing.T) {
	required := []string{
		"xflow.http", "xflow.database", "xflow.grpc", "xflow.approval",
		"xflow.wait", "xflow.script", "xflow.map", "xflow.if",
		"xflow.switch", "xflow.end", "xflow.subworkflow",
		"xflow.trigger.timer", "xflow.trigger.cron", "xflow.trigger.webhook",
		"xflow.trigger.kafka", "xflow.trigger.redis",
	}
	descs := map[string]types.Descriptor{}
	for _, d := range builtinDescriptors(t) {
		descs[d.desc.Type] = d.desc
	}
	for _, typ := range required {
		d, ok := descs[typ]
		if !ok {
			t.Fatalf("%s: descriptor not found", typ)
		}
		if len(d.OutputSchema) == 0 {
			t.Errorf("%s: OutputSchema is empty", typ)
			continue
		}
		if got, want := d.OutputSchema["type"], "object"; got != want {
			t.Errorf("%s: output_schema.type = %v, want %q", typ, got, want)
		}
		if d.Docs == "" {
			t.Errorf("%s: Docs is empty", typ)
		}
	}
}

// TestHTTPOutputSchemaPropertyNames pins the exact keys xflow.http publishes.
// The runtime writes status/status_text/headers/body in JSON mode and the
// raw-mode superset; a key that is not in this list must not be advertised.
func TestHTTPOutputSchemaPropertyNames(t *testing.T) {
	d := node.HTTP("", "").Descriptor()
	got := schemaPropertyNames(t, d.OutputSchema)
	want := []string{
		"body", "body_b64", "body_truncated", "duration_ms", "error",
		"finished_at", "headers", "started_at", "status", "status_text",
	}
	if !equalStrings(got, want) {
		t.Fatalf("xflow.http output properties = %v, want %v", got, want)
	}
}

func TestDatabaseOutputSchemaPropertyNames(t *testing.T) {
	d := node.Database("", "", "").Descriptor()
	got := schemaPropertyNames(t, d.OutputSchema)
	want := []string{"count", "last_insert_id", "rows", "rows_affected"}
	if !equalStrings(got, want) {
		t.Fatalf("xflow.database output properties = %v, want %v", got, want)
	}
}

func TestMapOutputSchemaPropertyNames(t *testing.T) {
	d := node.Map("", 1).Descriptor()
	got := schemaPropertyNames(t, d.OutputSchema)
	want := []string{"count", "results"}
	if !equalStrings(got, want) {
		t.Fatalf("xflow.map output properties = %v, want %v", got, want)
	}
}

// TestNotificationIsDeprecated pins the catalog's replacement guidance.
func TestNotificationIsDeprecated(t *testing.T) {
	d := node.Notification("", "").Descriptor()
	if d.Deprecated == "" {
		t.Fatal("xflow.notification must be marked deprecated")
	}
}

// TestSupplyDescriptorsDeclareSupplyCategory pins the catalog category fix.
func TestSupplyDescriptorsDeclareSupplyCategory(t *testing.T) {
	for _, d := range node.BuiltinSupplyDescriptors() {
		if d.Category != "supply" {
			t.Errorf("%s: category = %q, want supply", d.Type, d.Category)
		}
	}
}

func schemaPropertyNames(t *testing.T, schema map[string]any) []string {
	t.Helper()
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		t.Fatalf("schema has no properties map: %#v", schema)
	}
	names := make([]string, 0, len(props))
	for name := range props {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Probes reach the unexported concrete types through the exported builders, so
// the test asserts the same descriptor the registry exposes.
type httpProbe struct{}

func (p *httpProbe) Descriptor() types.Descriptor { return node.HTTP("", "").Descriptor() }

type dbProbe struct{}

func (p *dbProbe) Descriptor() types.Descriptor { return node.Database("", "", "").Descriptor() }

type mapProbe struct{}

func (p *mapProbe) Descriptor() types.Descriptor { return node.Map("", 1).Descriptor() }

type notificationProbe struct{}

func (p *notificationProbe) Descriptor() types.Descriptor {
	return node.Notification("", "").Descriptor()
}
