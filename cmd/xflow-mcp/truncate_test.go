package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestTruncatePayloadPreservesCoreFieldsAndValidJSON(t *testing.T) {
	items := make([]any, 0, 200)
	for i := 0; i < 200; i++ {
		items = append(items, map[string]any{
			"name":   strings.Repeat("n", 40),
			"status": "success",
			"output": map[string]any{"value": strings.Repeat("v", 200)},
		})
	}
	payload := map[string]any{
		"execution_id":            "exec-1",
		"workflow_id":             "wf-1",
		"status":                  "success",
		"error":                   "",
		"untrusted_external_data": true,
		"warning":                 untrustedWarning,
		"output":                  strings.Repeat("A", 20000),
		"nodes":                   items,
	}
	limited := truncatePayload(payload, 4096)
	encoded, err := json.Marshal(limited)
	if err != nil {
		t.Fatalf("truncated payload does not marshal: %v", err)
	}
	if len(encoded) > 4096 {
		t.Fatalf("truncated payload is %d bytes, want <= 4096", len(encoded))
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("truncated payload is not valid JSON: %v", err)
	}
	for _, key := range []string{"execution_id", "workflow_id", "status", "error"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("core field %q was dropped", key)
		}
	}
	if decoded["execution_id"] != "exec-1" || decoded["status"] != "success" {
		t.Fatalf("core values changed: %#v", decoded)
	}
	if decoded["untrusted_external_data"] != true || decoded["warning"] != untrustedWarning {
		t.Fatalf("untrusted framing was dropped: %#v", decoded)
	}
	if decoded["_truncated"] != true {
		t.Fatalf("payload is not marked truncated: %#v", decoded)
	}
	output, ok := decoded["output"].(map[string]any)
	if !ok || output["_truncated"] != true {
		t.Fatalf("oversized leaf = %#v", decoded["output"])
	}
	if output["_original_bytes"].(float64) != 20000 {
		t.Fatalf("_original_bytes = %v", output["_original_bytes"])
	}
	nodes, ok := decoded["nodes"].(map[string]any)
	if !ok {
		t.Fatalf("oversized list was not converted to a metadata object: %#v", decoded["nodes"])
	}
	if _, ok := nodes["_truncation"].(map[string]any); !ok {
		t.Fatalf("trimmed list has no _truncation metadata: %#v", nodes)
	}
}

func TestTruncatePayloadKeepsCoreFieldsWhenObjectKeysTrimmed(t *testing.T) {
	payload := map[string]any{
		"execution_id": "exec-1",
		"workflow_id":  "wf-1",
		"status":       "success",
		"error":        "",
		"warning":      untrustedWarning,
	}
	for i := 0; i < 200; i++ {
		payload[fmt.Sprintf("field_%03d", i)] = strings.Repeat("x", 100)
	}
	limited := truncatePayload(payload, 4096)
	encoded, err := json.Marshal(limited)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > 4096 {
		t.Fatalf("payload is %d bytes", len(encoded))
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"execution_id", "workflow_id", "status", "error", "warning"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("core field %q was dropped by key-count truncation: %#v", key, decoded)
		}
	}
}

func TestTruncatePayloadEmergencyPassStaysBounded(t *testing.T) {
	payload := map[string]any{
		"execution_id": "exec-1",
		"status":       "running",
		"error":        strings.Repeat("e", 5000),
	}
	for i := 0; i < 300; i++ {
		payload["field_"+strings.Repeat("x", 8)+string(rune('a'+i%26))] = strings.Repeat("m", 120)
	}
	limited := truncatePayload(payload, 512)
	encoded, err := json.Marshal(limited)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if len(encoded) > 512 {
		t.Fatalf("payload is %d bytes, want <= 512", len(encoded))
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("valid JSON: %v", err)
	}
	if decoded["execution_id"] != "exec-1" || decoded["status"] != "running" {
		t.Fatalf("core fields missing: %#v", decoded)
	}
	if decoded["_truncated"] != true {
		t.Fatalf("not marked truncated: %#v", decoded)
	}
}

func TestTruncatePayloadSmallPayloadUnchanged(t *testing.T) {
	payload := map[string]any{"execution_id": "exec-1", "status": "success"}
	limited := truncatePayload(payload, defaultMaxToolBytes)
	encoded, _ := json.Marshal(limited)
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["execution_id"] != "exec-1" || decoded["_truncated"] != nil {
		t.Fatalf("small payload was mutated: %#v", decoded)
	}
}

func TestStripControlChars(t *testing.T) {
	input := map[string]any{
		"error":  "line1\nline2\r\tkept\x00\x07\x1b\x7fremoved",
		"nested": []any{"a\x01b", map[string]any{"k": "c\x02d"}},
	}
	out := stripControlChars(input).(map[string]any)
	if out["error"] != "line1\nline2\r\tkeptremoved" {
		t.Fatalf("error = %q", out["error"])
	}
	nested := out["nested"].([]any)
	if nested[0] != "ab" {
		t.Fatalf("nested[0] = %q", nested[0])
	}
	if nested[1].(map[string]any)["k"] != "cd" {
		t.Fatalf("nested map = %#v", nested[1])
	}
}

func TestTruncatedListMetadata(t *testing.T) {
	items := make([]any, 0, 100)
	for i := 0; i < 100; i++ {
		items = append(items, strings.Repeat("i", 50))
	}
	limited := truncatePayload(map[string]any{"execution_id": "exec-1", "items": items}, 1024)
	encoded, _ := json.Marshal(limited)
	if len(encoded) > 1024 {
		t.Fatalf("payload is %d bytes", len(encoded))
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	list, ok := decoded["items"].(map[string]any)
	if !ok {
		t.Fatalf("items = %#v", decoded["items"])
	}
	meta, ok := list["_truncation"].(map[string]any)
	if !ok {
		t.Fatalf("no _truncation metadata: %#v", list)
	}
	if meta["total"].(float64) != 100 {
		t.Fatalf("_truncation.total = %v", meta["total"])
	}
}
