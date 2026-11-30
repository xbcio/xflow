package native

import (
	"strings"
	"testing"
	"time"
)

func baseParams() map[string]any {
	return map[string]any{"artifact_digest": digestOf([]byte("x")), "mode": "command"}
}

func with(kv ...any) map[string]any {
	p := baseParams()
	for i := 0; i < len(kv); i += 2 {
		p[kv[i].(string)] = kv[i+1]
	}
	return p
}

func TestParseConfigDefaults(t *testing.T) {
	c, err := parseConfig(baseParams(), Ceilings{})
	if err != nil {
		t.Fatal(err)
	}
	if c.cpu != 1 || c.memoryBytes != 256<<20 || c.pids != 64 || c.tmpBytes != 64<<20 ||
		c.openFiles != 256 || c.timeout != 30*time.Second || c.maxOutputBytes != 4<<20 {
		t.Fatalf("defaults wrong: %+v", c)
	}
}

func TestParseConfigValues(t *testing.T) {
	c, err := parseConfig(with(
		"args", []any{"--a", "b c"},
		"env", map[string]any{"B": "2", "A_1": "1"},
		"credentials", []any{"k"},
		"roots", []string{"$input"},
		"resources", map[string]any{"cpu": 2.0, "memory": "1Gi", "pids": float64(100), "tmp": 1048576, "open_files": 10},
		"timeout", "5s",
		"max_output_bytes", float64(1000),
	), Ceilings{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.args, "|") != "--a|b c" || strings.Join(c.env, "|") != "A_1=1|B=2" ||
		c.cpu != 2 || c.memoryBytes != 1<<30 || c.pids != 100 || c.tmpBytes != 1<<20 || c.openFiles != 10 ||
		c.timeout != 5*time.Second || c.maxOutputBytes != 1000 {
		t.Fatalf("parsed wrong: %+v", c)
	}
	if c2, err := parseConfig(with("timeout", 7), Ceilings{}); err != nil || c2.timeout != 7*time.Second {
		t.Fatalf("numeric timeout: %v %+v", err, c2)
	}
}

func TestParseConfigRejectsInvalid(t *testing.T) {
	cases := map[string]map[string]any{
		"unknown param":      with("bogus", 1),
		"no mode":            {"artifact_digest": digestOf([]byte("x"))},
		"bad mode":           with("mode", "daemon"),
		"bad digest":         with("artifact_digest", "sha256:zz"),
		"missing digest":     {"mode": "command"},
		"args type":          with("args", "ls -l"),
		"args element":       with("args", []any{1}),
		"args NUL":           with("args", []any{"a\x00b"}),
		"env lowercase key":  with("env", map[string]any{"path": "x"}),
		"env digit key":      with("env", map[string]any{"1A": "x"}),
		"env dash key":       with("env", map[string]any{"A-B": "x"}),
		"env non-string":     with("env", map[string]any{"A": 1}),
		"env NUL":            with("env", map[string]any{"A": "x\x00"}),
		"credentials type":   with("credentials", "k"),
		"empty cred name":    with("credentials", []any{""}),
		"resources type":     with("resources", "big"),
		"resources unknown":  with("resources", map[string]any{"gpu": 1}),
		"cpu zero":           with("resources", map[string]any{"cpu": 0}),
		"cpu negative":       with("resources", map[string]any{"cpu": -1}),
		"memory garbage":     with("resources", map[string]any{"memory": "lots"}),
		"memory fractional":  with("resources", map[string]any{"memory": "1.5Gi"}),
		"memory zero":        with("resources", map[string]any{"memory": "0Mi"}),
		"pids fractional":    with("resources", map[string]any{"pids": 1.5}),
		"pids zero":          with("resources", map[string]any{"pids": 0}),
		"open_files neg":     with("resources", map[string]any{"open_files": -3}),
		"timeout zero":       with("timeout", "0s"),
		"timeout garbage":    with("timeout", "soon"),
		"timeout negative":   with("timeout", -1),
		"max_output zero":    with("max_output_bytes", 0),
		"max_output frac":    with("max_output_bytes", 1.5),
		"reactor in command": with("reactor", map[string]any{"instances": 1}),
	}
	for name, p := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parseConfig(p, Ceilings{})
			if err == nil {
				t.Fatal("accepted")
			}
			if err.code != codeInvalidParams {
				t.Fatalf("code = %s (%s)", err.code, err.msg)
			}
		})
	}
}

func TestParseConfigReactorUnsupported(t *testing.T) {
	_, err := parseConfig(with("mode", "reactor"), Ceilings{})
	if err == nil || err.code != codeModeUnsupported {
		t.Fatalf("err = %v", err)
	}
}

func TestParseConfigCeilingsReject(t *testing.T) {
	ceil := Ceilings{CPU: 2, MemoryBytes: 512 << 20, Pids: 100, TmpBytes: 128 << 20, OpenFiles: 512, Timeout: time.Minute, MaxOutputBytes: 8 << 20}
	over := map[string]map[string]any{
		"cpu":        with("resources", map[string]any{"cpu": 2.5}),
		"memory":     with("resources", map[string]any{"memory": "513Mi"}),
		"pids":       with("resources", map[string]any{"pids": 101}),
		"tmp":        with("resources", map[string]any{"tmp": "129Mi"}),
		"open_files": with("resources", map[string]any{"open_files": 513}),
		"timeout":    with("timeout", "61s"),
		"output":     with("max_output_bytes", 9<<20),
	}
	for name, p := range over {
		t.Run(name, func(t *testing.T) {
			if _, err := parseConfig(p, ceil); err == nil || err.code != codeLimitExceeded {
				t.Fatalf("err = %v, want limit_exceeded", err)
			}
		})
	}
	// Exactly at the ceiling is fine.
	at := with("resources", map[string]any{"cpu": 2, "memory": "512Mi", "pids": 100, "tmp": "128Mi", "open_files": 512},
		"timeout", "60s", "max_output_bytes", 8<<20)
	if _, err := parseConfig(at, ceil); err != nil {
		t.Fatalf("at ceiling rejected: %v", err)
	}
	// A ceiling lower than the default also rejects the unset default.
	if _, err := parseConfig(baseParams(), Ceilings{MemoryBytes: 128 << 20}); err == nil || err.code != codeLimitExceeded {
		t.Fatalf("default over ceiling: %v", err)
	}
}
