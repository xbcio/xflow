package types

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestSettingsTimeoutJSONRoundTrip pins the wire form of settings.timeout: a
// time.Duration travels as an integer count of nanoseconds, the same form
// ConcurrencySettings.QueueTimeout uses, and survives a marshal/unmarshal trip
// unchanged. Zero is the spelling of "no budget" and is omitted from the output.
func TestSettingsTimeoutJSONRoundTrip(t *testing.T) {
	cases := []struct {
		name    string
		timeout time.Duration
	}{
		{"thirty seconds", 30 * time.Second},
		{"ninety minutes", 90 * time.Minute},
		{"one year", 24 * time.Hour * 365},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(WorkflowSettings{Timeout: tc.timeout})
			if err != nil {
				t.Fatalf("Marshal() error = %v", err)
			}
			want := `{"timeout":` + strconv.FormatInt(int64(tc.timeout), 10) + `}`
			if string(raw) != want {
				t.Fatalf("Marshal() = %s, want %s: timeout must be integer nanoseconds", raw, want)
			}
			var back WorkflowSettings
			if err := json.Unmarshal(raw, &back); err != nil {
				t.Fatalf("Unmarshal(%s) error = %v", raw, err)
			}
			if back.Timeout != tc.timeout {
				t.Fatalf("round trip = %v, want %v", back.Timeout, tc.timeout)
			}
		})
	}
}

// TestSettingsTimeoutZeroIsOmitted: the zero value is the "unset" spelling, so
// it must not appear on the wire at all, and an object without the key reads
// back as zero.
func TestSettingsTimeoutZeroIsOmitted(t *testing.T) {
	raw, err := json.Marshal(WorkflowSettings{Timezone: "UTC"})
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	if strings.Contains(string(raw), "timeout") {
		t.Fatalf("Marshal() = %s, want no timeout key for a zero budget", raw)
	}
	var back WorkflowSettings
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("Unmarshal(%s) error = %v", raw, err)
	}
	if back.Timeout != 0 {
		t.Fatalf("Timeout = %v, want 0", back.Timeout)
	}
}

// TestSettingsTimeoutAcceptsDurationStrings pins the deliberate dual-format
// decoder: a Go duration string is accepted and normalized to the same
// time.Duration the integer form produces. Numeric strings and invalid duration
// spellings still reject cleanly rather than decoding to a silent zero.
func TestSettingsTimeoutAcceptsDurationStrings(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{`{"timeout":"30s"}`, 30 * time.Second},
		{`{"timeout":"15m"}`, 15 * time.Minute},
		{`{"timeout":"2h"}`, 2 * time.Hour},
		{`{"timeout":"1h30m"}`, 90 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			var s WorkflowSettings
			if err := json.Unmarshal([]byte(tc.in), &s); err != nil {
				t.Fatalf("Unmarshal(%s) error = %v", tc.in, err)
			}
			if s.Timeout != tc.want {
				t.Fatalf("Unmarshal(%s) Timeout = %v, want %v", tc.in, s.Timeout, tc.want)
			}
		})
	}

	for _, in := range []string{
		`{"timeout":"30000000000"}`,
		`{"timeout":"5 minutes"}`,
		`{"timeout":"-30s"}`,
		`{"timeout":true}`,
		`{"timeout":{}}`,
	} {
		t.Run(in, func(t *testing.T) {
			var s WorkflowSettings
			if err := json.Unmarshal([]byte(in), &s); err == nil {
				t.Fatalf("Unmarshal(%s) accepted an invalid duration, got Timeout = %v", in, s.Timeout)
			}
			if s.Timeout != 0 {
				t.Fatalf("Unmarshal(%s) left Timeout = %v on error, want 0", in, s.Timeout)
			}
		})
	}
}

func TestFlexDurationStringInputMarshalsAsNanoseconds(t *testing.T) {
	var s WorkflowSettings
	if err := json.Unmarshal([]byte(`{"timeout":"90m","timezone":"UTC"}`), &s); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if strings.Contains(string(raw), "90m") {
		t.Fatalf("Marshal() = %s, want the integer-nanosecond form (hashes and clients must stay stable)", raw)
	}
	if !strings.Contains(string(raw), `"timeout":5400000000000`) {
		t.Fatalf("Marshal() = %s, want timeout as 5400000000000 ns", raw)
	}
}

func TestFlexDurationAbsentKeyPreservesExistingValue(t *testing.T) {
	s := WorkflowSettings{Timeout: 5 * time.Second}
	if err := json.Unmarshal([]byte(`{"timezone":"UTC"}`), &s); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if s.Timeout != 5*time.Second {
		t.Fatalf("Timeout = %v, want the pre-existing 5s preserved", s.Timeout)
	}

	n := NodeDef{Timeout: 7 * time.Second}
	if err := json.Unmarshal([]byte(`{"name":"Fetch"}`), &n); err != nil {
		t.Fatalf("Unmarshal node: %v", err)
	}
	if n.Timeout != 7*time.Second {
		t.Fatalf("node Timeout = %v, want the pre-existing 7s preserved", n.Timeout)
	}
}

// TestFlexDurationFieldsAcceptBothForms covers the other four duration fields
// the decoder was extended to: concurrency.queue_timeout, both WorkflowOptions
// transient TTLs, NodeDef.timeout and GroupDef.timeout. Integer nanoseconds is
// still accepted everywhere, including the negative sentinel NodeDef.timeout
// uses for "no limit".
func TestFlexDurationFieldsAcceptBothForms(t *testing.T) {
	var c ConcurrencySettings
	if err := json.Unmarshal([]byte(`{"limit":2,"queue_timeout":"45s"}`), &c); err != nil {
		t.Fatalf("concurrency: %v", err)
	}
	if c.QueueTimeout != 45*time.Second {
		t.Fatalf("queue_timeout = %v, want 45s", c.QueueTimeout)
	}

	var o WorkflowOptions
	if err := json.Unmarshal([]byte(`{"transient_ttl":"1h","transient_completion_ttl":"10m"}`), &o); err != nil {
		t.Fatalf("options: %v", err)
	}
	if o.TransientTTL != time.Hour || o.TransientCompletionTTL != 10*time.Minute {
		t.Fatalf("transient TTLs = %v/%v", o.TransientTTL, o.TransientCompletionTTL)
	}

	var n NodeDef
	if err := json.Unmarshal([]byte(`{"name":"Fetch","timeout":"5m"}`), &n); err != nil {
		t.Fatalf("node: %v", err)
	}
	if n.Timeout != 5*time.Minute {
		t.Fatalf("node timeout = %v, want 5m", n.Timeout)
	}
	if err := json.Unmarshal([]byte(`{"name":"Fetch","timeout":-1}`), &n); err != nil {
		t.Fatalf("node integer timeout: %v", err)
	}
	if n.Timeout != -1 {
		t.Fatalf("node integer timeout = %v, want -1", n.Timeout)
	}

	var g GroupDef
	if err := json.Unmarshal([]byte(`{"name":"g","timeout":"2h"}`), &g); err != nil {
		t.Fatalf("group: %v", err)
	}
	if g.Timeout != 2*time.Hour {
		t.Fatalf("group timeout = %v, want 2h", g.Timeout)
	}
}
