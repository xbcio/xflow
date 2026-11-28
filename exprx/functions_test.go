package exprx

import (
	"encoding/base64"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/types"
)

// TestSprintfRegistered is the regression test for the missing-function gap.
//
// docs/design/DSL-SPECIFICATION.md §4.3 advertises sprintf, and
// docs/dsl-samples/purchase-approval.yaml uses it seven times, but expr-lang
// has no such builtin: every one of those expressions fails to compile with
// "unknown name sprintf". The failure surfaces at run time, not at submit
// time, because the parameter boundary is where templates are evaluated.
func TestSprintfRegistered(t *testing.T) {
	got, err := EvalExpr(`sprintf("order %s totals %d", id, n)`,
		map[string]any{"id": "A-1", "n": 3}, false)
	if err != nil {
		t.Fatalf("sprintf is advertised by DSL-SPECIFICATION.md §4.3 and used by "+
			"docs/dsl-samples/purchase-approval.yaml, so it must compile: %v", err)
	}
	if got != "order A-1 totals 3" {
		t.Fatalf("sprintf = %#v, want %q", got, "order A-1 totals 3")
	}
}

// TestSprintfNoArgs covers the degenerate call: a format string alone is a
// legal fmt.Sprintf call and must not panic on the variadic slice.
func TestSprintfNoArgs(t *testing.T) {
	got, err := EvalExpr(`sprintf("plain")`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("eval: %v", err)
	}
	if got != "plain" {
		t.Fatalf("sprintf = %#v, want %q", got, "plain")
	}
}

// TestSprintfRejectsNonStringFormat guards the type assertion. expr passes
// arguments as any, so a non-string first argument must produce an error
// rather than a panic that takes down the whole node.
func TestSprintfRejectsNonStringFormat(t *testing.T) {
	_, err := EvalExpr(`sprintf(n)`, map[string]any{"n": 42}, false)
	if err == nil {
		t.Fatal("expected an error when the format argument is not a string")
	}
}

// TestSprintfNoArgumentsAtAll covers sprintf() with an empty argument list.
// expr allows it (the function is variadic), so the implementation must not
// index p[0] unguarded.
func TestSprintfNoArgumentsAtAll(t *testing.T) {
	_, err := EvalExpr(`sprintf()`, map[string]any{}, false)
	if err == nil {
		t.Fatal("expected an error when sprintf is called with no arguments")
	}
}

// TestSprintfSurvivesTheProgramCache is the reason the function is registered
// on CompileExpr rather than injected into the env map.
//
// A registered function is baked into the compiled *vm.Program, so it travels
// with the cache entry. An env-injected function would have to be present in
// every env map passed to Run, and BuildExprEnv's callers pass a dozen
// different maps -- one omission and a cached program built with the function
// would fail at Run against an env without it.
func TestSprintfSurvivesTheProgramCache(t *testing.T) {
	const code = `sprintf("v=%d", n)`
	p1, err := CompileExpr(code, map[string]any{"n": 1}, false)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	p2, err := CompileExpr(code, map[string]any{"n": 2}, false)
	if err != nil {
		t.Fatalf("second compile: %v", err)
	}
	if p1 != p2 {
		t.Fatal("expected the cached program to be reused")
	}
	// Run the cached program against an env it was never compiled against.
	got, err := EvalExpr(code, map[string]any{"n": 9}, false)
	if err != nil {
		t.Fatalf("running a cached program against a fresh env: %v", err)
	}
	if got != "v=9" {
		t.Fatalf("got %#v, want %q", got, "v=9")
	}
}

// TestSprintfInTemplate is the end-to-end shape: sprintf inside a {{ }}
// interpolation, which is how purchase-approval.yaml uses it.
func TestSprintfInTemplate(t *testing.T) {
	input := &types.Input{Data: map[string]any{"amount": 1200}}
	env := BuildExprEnv(input, nil)
	got, err := RenderTemplate(`total: {{ sprintf("%.2f", float($input.amount)) }}`, env)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if got != "total: 1200.00" {
		t.Fatalf("rendered = %#v, want %q", got, "total: 1200.00")
	}
}

// TestSprintfErrorCarriesNoValue pins the §7 constraint on the error path.
//
// The rejected format argument is a map holding a credential -- the shape a
// $credentials entry actually takes. Formatting it into the error with %v (the
// obvious way to write "got X") would print the secret. The error must name
// the TYPE only.
func TestSprintfErrorCarriesNoValue(t *testing.T) {
	const secret = "ulp-abcdef0123456789"
	env := map[string]any{"cred": map[string]any{"token": secret}}
	_, err := EvalExpr(`sprintf(cred)`, env, false)
	if err == nil {
		t.Fatal("expected an error when the format argument is not a string")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("the error leaked the argument value; a format argument can hold "+
			"a credential (DSL-SPECIFICATION.md §4.2 $credentials): %q", err.Error())
	}
}

// TestExtendedFunctionsAreRegistered pins the exact names the agent-facing
// expression reference advertises. A rename here is a breaking DSL change, not
// an internal refactor.
func TestExtendedFunctionsAreRegistered(t *testing.T) {
	for _, name := range []string{"uuid", "base64Encode", "base64Decode", "urlEncode", "sha256", "dateFormat"} {
		if !IsRegisteredFunction(name) {
			t.Errorf("IsRegisteredFunction(%q) = false, want true", name)
		}
	}
}

func TestUUIDIsLowercaseV4(t *testing.T) {
	got, err := EvalExpr(`uuid()`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("uuid(): %v", err)
	}
	s, ok := got.(string)
	if !ok {
		t.Fatalf("uuid() = %T, want string", got)
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(s) {
		t.Fatalf("uuid() = %q, want a lowercase RFC 4122 v4 UUID", s)
	}
	if _, err := EvalExpr(`uuid(1)`, map[string]any{}, false); err == nil {
		t.Fatal("uuid(1) must be refused: the function takes no arguments")
	}
}

func TestBase64RoundTrip(t *testing.T) {
	got, err := EvalExpr(`base64Encode("hello world")`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("base64Encode: %v", err)
	}
	if got != "aGVsbG8gd29ybGQ=" {
		t.Fatalf("base64Encode = %#v, want standard base64", got)
	}
	back, err := EvalExpr(`base64Decode(base64Encode("hello world"))`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("base64Decode: %v", err)
	}
	if back != "hello world" {
		t.Fatalf("base64Decode = %#v, want %q", back, "hello world")
	}
	if _, err := EvalExpr(`base64Decode("not base64!")`, map[string]any{}, false); err == nil {
		t.Fatal("invalid base64 must be refused")
	}
}

func TestURLEncodeAndSHA256(t *testing.T) {
	got, err := EvalExpr(`urlEncode("a b&c=d")`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("urlEncode: %v", err)
	}
	if got != "a+b%26c%3Dd" {
		t.Fatalf("urlEncode = %#v, want query-escaped form", got)
	}
	sum, err := EvalExpr(`sha256("abc")`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("sha256: %v", err)
	}
	if sum != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatalf("sha256 = %#v, want lowercase hex SHA-256", sum)
	}
}

func TestUtilityFunctionsEnforceByteCeiling(t *testing.T) {
	large := strings.Repeat("a", maxUtilityFunctionBytes+1)
	for _, expr := range []string{
		`base64Encode(s)`,
		`base64Decode(s)`,
		`urlEncode(s)`,
		`sha256(s)`,
	} {
		if _, err := EvalExpr(expr, map[string]any{"s": large}, false); err == nil {
			t.Errorf("%s accepted a %d-byte argument; the %d-byte ceiling must refuse it",
				expr, len(large), maxUtilityFunctionBytes)
		}
	}
	atCap := strings.Repeat("a", maxUtilityFunctionBytes)
	if got, err := EvalExpr(`len(base64Decode(s))`, map[string]any{"s": base64.StdEncoding.EncodeToString([]byte(atCap))}, false); err != nil || got != maxUtilityFunctionBytes {
		t.Errorf("base64Decode at the %d-byte ceiling = (%v, %v), want the full payload", maxUtilityFunctionBytes, got, err)
	}
	encoded := base64.StdEncoding.EncodeToString([]byte(large))
	if _, err := EvalExpr(`base64Decode(s)`, map[string]any{"s": encoded}, false); err == nil {
		t.Errorf("base64Decode accepted an encoded payload whose output exceeds the ceiling")
	}
}

// TestUtilityFunctionsErrorsCarryNoValue pins the credential-safe error path
// for the new functions: a rejected argument can be a secret, so the message may
// name position/type/cap but never the value.
func TestUtilityFunctionsErrorsCarryNoValue(t *testing.T) {
	const secret = "ulp-abcdef0123456789"
	env := map[string]any{"cred": map[string]any{"token": secret}}
	for _, expr := range []string{`base64Encode(cred)`, `base64Decode(cred)`, `urlEncode(cred)`, `sha256(cred)`, `dateFormat(cred, "2006")`} {
		_, err := EvalExpr(expr, env, false)
		if err == nil {
			t.Fatalf("%s accepted a non-string argument", expr)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("%s leaked the argument value: %q", expr, err.Error())
		}
	}
}

func TestDateFormatExplicitShapes(t *testing.T) {
	ts := time.Date(2026, 11, 28, 12, 34, 56, 0, time.UTC)
	cases := []struct {
		name string
		code string
		env  map[string]any
		want string
	}{
		{"time.Time", `dateFormat(t, "2006-01-02 15:04:05")`, map[string]any{"t": ts}, "2026-11-28 12:34:56"},
		{"RFC3339", `dateFormat("2026-11-28T12:34:56Z", "2006-01-02")`, map[string]any{}, "2026-11-28"},
		{"unix int", `dateFormat(1795869296, "2006-01-02")`, map[string]any{}, "2026-11-28"},
		{"unix int64", `dateFormat(n, "15:04:05")`, map[string]any{"n": int64(1795869296)}, "12:34:56"},
		{"unix float", `dateFormat(1795869296.0, "2006")`, map[string]any{}, "2026"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := EvalExpr(tc.code, tc.env, false)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got != tc.want {
				t.Fatalf("%s = %#v, want %q", tc.name, got, tc.want)
			}
		})
	}
	if _, err := EvalExpr(`dateFormat("not a time", "2006")`, map[string]any{}, false); err == nil {
		t.Fatal("an invalid timestamp string must be refused rather than defaulted to now")
	}
	if _, err := EvalExpr(`dateFormat(1795869296.5, "2006")`, map[string]any{}, false); err == nil {
		t.Fatal("a fractional Unix timestamp must be refused rather than truncated")
	}
}
