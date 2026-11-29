package main

import "testing"

func TestSchemaCLITitleHasSingleRootPrefix(t *testing.T) {
	testEnv(t)
	code, stdout, stderr := runCmd(t, "", "schema", "cli", "run", "wait")
	if code != exitOK {
		t.Fatalf("code = %d, stderr = %s", code, stderr)
	}
	if title := mustJSON(t, stdout)["title"]; title != "xflow run wait" {
		t.Fatalf("title = %v, want %q", title, "xflow run wait")
	}
}
