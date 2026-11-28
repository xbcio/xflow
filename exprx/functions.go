package exprx

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/url"
	"sort"
	"time"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/builtin"
)

// exprFunctions holds the functions registered into every compiled program.
//
// They are registered as expr.Function compile options rather than injected
// into the env map, and the difference is load-bearing. CompileExpr caches
// programs by (code, asBool) alone; a function passed as a compile option is
// baked into the resulting *vm.Program and travels with the cache entry. An
// env-injected function would instead have to be present in every map handed
// to expr.Run, and BuildExprEnv's callers construct a dozen different maps --
// one omission and a cached program compiled with the function would fail at
// Run time against an env that lacks it.
//
// Scope: expr-lang already ships ~140 builtins, and DSL-SPECIFICATION.md §4.3
// documents those. An entry belongs here only when the spec advertises it, no
// builtin covers it, and a workflow actually uses it.
//
// The six utility functions below (uuid, base64Encode/Decode, urlEncode,
// sha256, dateFormat) were deliberately added only AFTER S2.2's structural
// credential isolation landed. Before that isolation, an expression could read
// a credential value through $credentials and transform it into an
// un-redactable form (base64/hex) in one call; now credentials are not injected
// into expression/script scopes at all, so these helpers cannot amplify a
// redaction bypass. They remain I/O-free: none reads a clock, the filesystem or
// the network. dateFormat formats an explicit timestamp argument and never
// substitutes "now"; uuid obtains local entropy from crypto/rand for
// uniqueness, not to observe external state. All other functions must stay both
// deterministic and I/O-free -- an expression is evaluated at the parameter
// boundary on every task attempt, so a function that reads the clock or the
// network would make a retried task observe a different parameter value than
// its first attempt.
//
// Credential safety on the error path: every argument error names the argument
// position and expected type (or byte ceiling), never the argument's value.
// A rejected argument can be a credential-shaped map, and §7 puts credentials
// on an absolute no-log blacklist.
//
// Shadowing caveat (pre-existing, not introduced here): BuildExprEnv spreads
// input.Data into the env's top level, so a payload field named after a
// function shadows it -- `sprintf(...)` against data carrying a "sprintf" key
// fails to compile with "string is not callable". Measured to behave
// identically for expr's own builtins (a "len" field shadows len the same
// way), so this is a property of the data spread, not of registration. It
// also interacts with the program cache: which env compiled first decides
// whether the cached program calls the function or indexes the data. Naming a
// payload field after a function is the trigger in every case.
var exprFunctions = func() []expr.Option {
	opts := make([]expr.Option, 0, len(registeredFunctions))
	for _, fn := range registeredFunctions {
		opts = append(opts, expr.Function(fn.name, fn.fn))
	}
	return opts
}()

// registeredFunction is one function this package registers with expr. Keeping
// the name next to the implementation is what lets IsRegisteredFunction answer
// the design-time checker without parsing compile options.
type registeredFunction struct {
	name string
	fn   func(params ...any) (any, error)
}

// maxUtilityFunctionBytes bounds the string payload of the utility functions
// added for agent-authored expressions. It matches DefaultMaxSprintfBytes: once
// a transformed value reaches this size it is no longer a template-sized
// parameter, and continuing to grow it is the same OOM lever the sprintf bound
// closes.
const maxUtilityFunctionBytes = 64 << 10

// maxBase64EncodedBytes is the standard-base64 length of a
// maxUtilityFunctionBytes payload (padded to a 3-byte boundary). Decoding caps
// the ENCODED input at this size so a payload whose decoded form fits the
// 64 KiB ceiling is not rejected merely because base64 expands it.
const maxBase64EncodedBytes = ((maxUtilityFunctionBytes + 2) / 3) * 4

// registeredFunctions is the single source of truth for exprFunctions and for
// IsRegisteredFunction.
var registeredFunctions = []registeredFunction{
	{
		name: "sprintf",
		fn: func(params ...any) (any, error) {
			if len(params) == 0 {
				return nil, fmt.Errorf("sprintf: argument 1 (format) is required")
			}
			format, ok := params[0].(string)
			if !ok {
				// The error names the ARGUMENT'S TYPE, never its value: a format
				// argument can be a credential expanded from $credentials, and §7
				// puts credentials on an absolute no-log blacklist.
				return nil, fmt.Errorf("sprintf: argument 1 (format) must be a string, got %T", params[0])
			}
			if err := checkSprintfFormat(format, params[1:]); err != nil {
				return nil, err
			}
			out := fmt.Sprintf(format, params[1:]...)
			if len(out) > DefaultMaxSprintfBytes {
				return nil, errExprLimit("sprintf result is %d bytes, exceeding the %d-byte ceiling",
					len(out), DefaultMaxSprintfBytes)
			}
			return out, nil
		},
	},
	{
		name: "uuid",
		fn: func(params ...any) (any, error) {
			if len(params) != 0 {
				return nil, fmt.Errorf("uuid: expected no arguments, got %d", len(params))
			}
			var b [16]byte
			if _, err := rand.Read(b[:]); err != nil {
				return nil, fmt.Errorf("uuid: generate random bytes: %w", err)
			}
			b[6] = (b[6] & 0x0f) | 0x40 // version 4
			b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
			return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
				b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
		},
	},
	{
		name: "base64Encode",
		fn: func(params ...any) (any, error) {
			s, err := utilityStringArg("base64Encode", params, 1)
			if err != nil {
				return nil, err
			}
			if len(s) > maxUtilityFunctionBytes {
				return nil, errExprLimit("base64Encode: argument 1 exceeds the %d-byte input ceiling", maxUtilityFunctionBytes)
			}
			return base64.StdEncoding.EncodeToString([]byte(s)), nil
		},
	},
	{
		name: "base64Decode",
		fn: func(params ...any) (any, error) {
			s, err := utilityStringArg("base64Decode", params, 1)
			if err != nil {
				return nil, err
			}
			if len(s) > maxBase64EncodedBytes {
				return nil, errExprLimit("base64Decode: argument 1 exceeds the %d-byte encoded-input ceiling", maxBase64EncodedBytes)
			}
			decoded, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				// The decoder's own error is discarded: it embeds offending input
				// bytes in some versions, and a malformed value may be credential-
				// shaped.
				return nil, fmt.Errorf("base64Decode: argument 1 is not a valid standard base64 string")
			}
			if len(decoded) > maxUtilityFunctionBytes {
				return nil, errExprLimit("base64Decode: decoded output exceeds the %d-byte ceiling", maxUtilityFunctionBytes)
			}
			return string(decoded), nil
		},
	},
	{
		name: "urlEncode",
		fn: func(params ...any) (any, error) {
			s, err := utilityStringArg("urlEncode", params, 1)
			if err != nil {
				return nil, err
			}
			if len(s) > maxUtilityFunctionBytes {
				return nil, errExprLimit("urlEncode: argument 1 exceeds the %d-byte input ceiling", maxUtilityFunctionBytes)
			}
			return url.QueryEscape(s), nil
		},
	},
	{
		name: "sha256",
		fn: func(params ...any) (any, error) {
			s, err := utilityStringArg("sha256", params, 1)
			if err != nil {
				return nil, err
			}
			if len(s) > maxUtilityFunctionBytes {
				return nil, errExprLimit("sha256: argument 1 exceeds the %d-byte input ceiling", maxUtilityFunctionBytes)
			}
			sum := sha256.Sum256([]byte(s))
			return hex.EncodeToString(sum[:]), nil
		},
	},
	{
		name: "dateFormat",
		fn: func(params ...any) (any, error) {
			if len(params) != 2 {
				return nil, fmt.Errorf("dateFormat: expected 2 arguments (timestamp, layout), got %d", len(params))
			}
			ts, err := timeArg(params[0])
			if err != nil {
				return nil, err
			}
			layout, ok := params[1].(string)
			if !ok {
				return nil, fmt.Errorf("dateFormat: argument 2 (layout) must be a string, got %T", params[1])
			}
			if layout == "" {
				return nil, fmt.Errorf("dateFormat: argument 2 (layout) must not be empty")
			}
			return ts.Format(layout), nil
		},
	},
}

// utilityStringArg resolves one required string argument, naming its position
// and type on failure. It never includes the value.
func utilityStringArg(fn string, params []any, position int) (string, error) {
	if len(params) != 1 {
		return "", fmt.Errorf("%s: expected 1 argument, got %d", fn, len(params))
	}
	s, ok := params[position-1].(string)
	if !ok {
		return "", fmt.Errorf("%s: argument %d must be a string, got %T", fn, position, params[position-1])
	}
	return s, nil
}

// timeArg accepts the explicit time shapes dateFormat supports: time.Time, an
// RFC3339 string, or Unix seconds as an integer (int/int64, or an integral
// float64 as expr may deliver JSON numbers). Millisecond heuristics are
// deliberately absent: a caller that means milliseconds converts beforehand,
// rather than a value around 1e12 silently changing meaning.
func timeArg(v any) (time.Time, error) {
	switch value := v.(type) {
	case time.Time:
		return value, nil
	case string:
		ts, err := time.Parse(time.RFC3339, value)
		if err != nil {
			return time.Time{}, fmt.Errorf("dateFormat: argument 1 must be an RFC3339 string, Unix seconds, or time.Time")
		}
		return ts, nil
	case int:
		return time.Unix(int64(value), 0).UTC(), nil
	case int64:
		return time.Unix(value, 0).UTC(), nil
	case float64:
		if value != float64(int64(value)) {
			return time.Time{}, fmt.Errorf("dateFormat: argument 1 float must be integral Unix seconds")
		}
		return time.Unix(int64(value), 0).UTC(), nil
	default:
		return time.Time{}, fmt.Errorf("dateFormat: argument 1 must be an RFC3339 string, Unix seconds, or time.Time, got %T", v)
	}
}

// IsRegisteredFunction reports whether name is a function an expression may
// call: an expr-lang builtin or a function this package registers. It is the
// design-time checker's function table, so a typo like toJson (for toJSON) is
// rejected before the first evaluation.
func IsRegisteredFunction(name string) bool {
	if _, ok := builtin.Index[name]; ok {
		return true
	}
	for i := range registeredFunctions {
		if registeredFunctions[i].name == name {
			return true
		}
	}
	return false
}

// RegisteredFunctionNames returns the sorted set of callable names:
// expr-lang's builtins plus this package's registered functions. The caller
// must not mutate the returned slice.
func RegisteredFunctionNames() []string {
	names := make([]string, 0, len(builtin.Names)+len(registeredFunctions))
	names = append(names, builtin.Names...)
	for i := range registeredFunctions {
		names = append(names, registeredFunctions[i].name)
	}
	sort.Strings(names)
	return names
}
