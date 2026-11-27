package types

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

// flexDuration decodes a duration from either of the two wire forms the DSL
// accepts:
//
//   - an integer count of nanoseconds, the canonical form every MarshalJSON in
//     this package emits and the only form that existed before this decoder; or
//   - a Go duration string ("30s", "15m", "2h"), the form a hand-written YAML
//     definition naturally uses.
//
// It is deliberately a decoder-only helper. The exported struct fields stay
// time.Duration so every Go caller keeps compiling, and MarshalJSON stays the
// integer-nanosecond form so workflow definition hashes do not move.
type flexDuration time.Duration

func (d *flexDuration) UnmarshalJSON(data []byte) error {
	v, err := parseFlexDuration(data)
	if err != nil {
		return err
	}
	*d = flexDuration(v)
	return nil
}

// isJSONNull reports whether data is the JSON null literal. A custom decoder
// checks it first so unmarshalling `null` into an existing struct keeps the
// standard library's leave-unchanged behavior.
func isJSONNull(data []byte) bool {
	return bytes.Equal(bytes.TrimSpace(data), []byte("null"))
}

// parseFlexDuration accepts a JSON integer (nanoseconds), null (zero), or a
// non-negative Go duration string. Numeric strings are rejected: "30000000000"
// is not a duration spelling this contract recognizes, and guessing would make
// a typo indistinguishable from a deliberate value.
func parseFlexDuration(data []byte) (time.Duration, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return 0, fmt.Errorf("duration: empty value")
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return 0, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, fmt.Errorf("duration: %w", err)
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return 0, fmt.Errorf("duration %q is not a Go duration such as \"30s\" or \"15m\"", s)
		}
		if d < 0 {
			return 0, fmt.Errorf("duration %q must not be negative", s)
		}
		return d, nil
	}
	var n int64
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return 0, fmt.Errorf("duration must be an integer count of nanoseconds or a Go duration string: %w", err)
	}
	return time.Duration(n), nil
}
