package native

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Error codes.
const (
	codeInvalidParams      = "native.invalid_params"
	codeLimitExceeded      = "native.limit_exceeded"
	codeModeUnsupported    = "native.mode_unsupported"
	codeArtifactInvalid    = "native.artifact_invalid"
	codeArtifactUnavail    = "native.artifact_unavailable"
	codeArtifactFetch      = "native.artifact_fetch"
	codeExecFailed         = "native.exec_failed"
	codeExitNonzero        = "native.exit_nonzero"
	codeOOM                = "native.oom"
	codeProtocol           = "native.protocol"
	codeSandboxUnavailable = "native.sandbox_unavailable"
	codeCredentials        = "native.credentials"
)

// Defaults from the design (§4).
const (
	defaultCPU            = 1.0
	defaultMemoryBytes    = 256 << 20
	defaultPids           = 64
	defaultTmpBytes       = 64 << 20
	defaultOpenFiles      = 256
	defaultTimeout        = 30 * time.Second
	defaultMaxOutputBytes = 4 << 20
)

var envKeyPattern = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

// paramError is a validation failure with its error code.
type paramError struct {
	code string
	msg  string
}

func (e *paramError) Error() string { return e.msg }

func invalid(format string, a ...any) *paramError {
	return &paramError{code: codeInvalidParams, msg: "xflow.native: " + fmt.Sprintf(format, a...)}
}

func exceeded(format string, a ...any) *paramError {
	return &paramError{code: codeLimitExceeded, msg: "xflow.native: " + fmt.Sprintf(format, a...)}
}

// config is the validated, ceiling-checked node configuration.
type config struct {
	digest         string
	hexDigest      string
	args           []string
	env            []string // KEY=VALUE, sorted
	credentials    []string
	roots          []string
	cpu            float64
	memoryBytes    int64
	pids           int64
	tmpBytes       int64
	openFiles      uint64
	timeout        time.Duration
	maxOutputBytes int64
}

var topLevelParams = map[string]bool{
	"artifact_digest": true, "mode": true, "args": true, "env": true,
	"credentials": true, "roots": true, "resources": true, "timeout": true,
	"max_output_bytes": true, "reactor": true,
}

var resourceParams = map[string]bool{"cpu": true, "memory": true, "pids": true, "tmp": true, "open_files": true}

// parseConfig validates params strictly and checks them against ceilings. It
// never clamps: a value outside what is allowed is an error.
func parseConfig(params map[string]any, ceil Ceilings) (*config, *paramError) {
	for k := range params {
		if !topLevelParams[k] {
			return nil, invalid("unknown parameter %q", k)
		}
	}

	mode, _ := params["mode"].(string)
	switch mode {
	case "command":
	case "reactor":
		return nil, &paramError{code: codeModeUnsupported, msg: "xflow.native: mode \"reactor\" is not supported yet; use \"command\""}
	case "":
		return nil, invalid("mode parameter is required (command)")
	default:
		return nil, invalid("mode must be \"command\" or \"reactor\", got %q", mode)
	}
	if v, ok := params["reactor"]; ok && v != nil {
		return nil, invalid("reactor.* parameters are only valid with mode \"reactor\"")
	}

	c := &config{}
	digest, _ := params["artifact_digest"].(string)
	hexDigest, ok := parseDigest(digest)
	if !ok {
		return nil, invalid("artifact_digest must be sha256:<64 lowercase hex>")
	}
	c.digest, c.hexDigest = digest, hexDigest

	var err *paramError
	if c.args, err = parseArgs(params["args"]); err != nil {
		return nil, err
	}
	if c.env, err = parseEnv(params["env"]); err != nil {
		return nil, err
	}
	if c.credentials, err = parseNames(params["credentials"], "credentials"); err != nil {
		return nil, err
	}
	if c.roots, err = parseNames(params["roots"], "roots"); err != nil {
		return nil, err
	}

	// Defaults, then overrides.
	c.cpu, c.memoryBytes, c.pids = defaultCPU, defaultMemoryBytes, defaultPids
	c.tmpBytes, c.openFiles = defaultTmpBytes, defaultOpenFiles
	c.timeout, c.maxOutputBytes = defaultTimeout, defaultMaxOutputBytes

	if raw, ok := params["resources"]; ok && raw != nil {
		res, ok := raw.(map[string]any)
		if !ok {
			return nil, invalid("resources must be an object")
		}
		for k := range res {
			if !resourceParams[k] {
				return nil, invalid("unknown resources field %q", k)
			}
		}
		if v, ok := res["cpu"]; ok {
			f, ok := toFloat(v)
			if !ok || f <= 0 || math.IsInf(f, 0) {
				return nil, invalid("resources.cpu must be a positive number")
			}
			c.cpu = f
		}
		if v, ok := res["memory"]; ok {
			if c.memoryBytes, err = parseQuantity(v, "resources.memory"); err != nil {
				return nil, err
			}
		}
		if v, ok := res["tmp"]; ok {
			if c.tmpBytes, err = parseQuantity(v, "resources.tmp"); err != nil {
				return nil, err
			}
		}
		if v, ok := res["pids"]; ok {
			n, ok := toInt(v)
			if !ok || n <= 0 {
				return nil, invalid("resources.pids must be a positive integer")
			}
			c.pids = n
		}
		if v, ok := res["open_files"]; ok {
			n, ok := toInt(v)
			if !ok || n <= 0 {
				return nil, invalid("resources.open_files must be a positive integer")
			}
			c.openFiles = uint64(n)
		}
	}
	if v, ok := params["timeout"]; ok && v != nil {
		d, ok := toDuration(v)
		if !ok || d <= 0 {
			return nil, invalid("timeout must be a positive duration (for example \"30s\") or a positive number of seconds")
		}
		c.timeout = d
	}
	if v, ok := params["max_output_bytes"]; ok && v != nil {
		n, ok := toInt(v)
		if !ok || n <= 0 {
			return nil, invalid("max_output_bytes must be a positive integer")
		}
		c.maxOutputBytes = n
	}

	ceil = ceil.withDefaults()
	switch {
	case c.cpu > ceil.CPU:
		return nil, exceeded("resources.cpu %v exceeds the runner ceiling %v", c.cpu, ceil.CPU)
	case c.memoryBytes > ceil.MemoryBytes:
		return nil, exceeded("resources.memory %d bytes exceeds the runner ceiling %d", c.memoryBytes, ceil.MemoryBytes)
	case c.pids > ceil.Pids:
		return nil, exceeded("resources.pids %d exceeds the runner ceiling %d", c.pids, ceil.Pids)
	case c.tmpBytes > ceil.TmpBytes:
		return nil, exceeded("resources.tmp %d bytes exceeds the runner ceiling %d", c.tmpBytes, ceil.TmpBytes)
	case c.openFiles > ceil.OpenFiles:
		return nil, exceeded("resources.open_files %d exceeds the runner ceiling %d", c.openFiles, ceil.OpenFiles)
	case c.timeout > ceil.Timeout:
		return nil, exceeded("timeout %v exceeds the runner ceiling %v", c.timeout, ceil.Timeout)
	case c.maxOutputBytes > ceil.MaxOutputBytes:
		return nil, exceeded("max_output_bytes %d exceeds the runner ceiling %d", c.maxOutputBytes, ceil.MaxOutputBytes)
	}
	return c, nil
}

func parseArgs(v any) ([]string, *paramError) {
	if v == nil {
		return nil, nil
	}
	list, ok := asStringList(v)
	if !ok {
		return nil, invalid("args must be an array of strings")
	}
	for _, a := range list {
		if strings.ContainsRune(a, 0) {
			return nil, invalid("args must not contain NUL bytes")
		}
	}
	return list, nil
}

func parseNames(v any, field string) ([]string, *paramError) {
	if v == nil {
		return nil, nil
	}
	list, ok := asStringList(v)
	if !ok {
		return nil, invalid("%s must be an array of strings", field)
	}
	for _, n := range list {
		if n == "" {
			return nil, invalid("%s must not contain empty names", field)
		}
	}
	return list, nil
}

func parseEnv(v any) ([]string, *paramError) {
	if v == nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		if ms, ok2 := v.(map[string]string); ok2 {
			m = make(map[string]any, len(ms))
			for k, s := range ms {
				m[k] = s
			}
		} else {
			return nil, invalid("env must be an object of string values")
		}
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if !envKeyPattern.MatchString(k) {
			return nil, invalid("env key %q must match ^[A-Z_][A-Z0-9_]*$", k)
		}
		s, ok := m[k].(string)
		if !ok {
			return nil, invalid("env value for %q must be a string", k)
		}
		if strings.ContainsRune(s, 0) {
			return nil, invalid("env value for %q must not contain NUL bytes", k)
		}
		out = append(out, k+"="+s)
	}
	return out, nil
}

func asStringList(v any) ([]string, bool) {
	switch t := v.(type) {
	case []string:
		return append([]string(nil), t...), true
	case []any:
		out := make([]string, 0, len(t))
		for _, e := range t {
			s, ok := e.(string)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	}
	return nil, false
}

func toFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case float64:
		return t, !math.IsNaN(t)
	case float32:
		return float64(t), true
	case int:
		return float64(t), true
	case int64:
		return float64(t), true
	case int32:
		return float64(t), true
	case uint64:
		return float64(t), true
	}
	return 0, false
}

// toInt accepts integer-valued numbers only.
func toInt(v any) (int64, bool) {
	switch t := v.(type) {
	case int:
		return int64(t), true
	case int32:
		return int64(t), true
	case int64:
		return t, true
	case uint64:
		if t > math.MaxInt64 {
			return 0, false
		}
		return int64(t), true
	case float64:
		if t != math.Trunc(t) || math.IsInf(t, 0) || math.Abs(t) > 1<<53 {
			return 0, false
		}
		return int64(t), true
	}
	return 0, false
}

func toDuration(v any) (time.Duration, bool) {
	if s, ok := v.(string); ok {
		d, err := time.ParseDuration(s)
		return d, err == nil
	}
	f, ok := toFloat(v)
	if !ok || f > float64(math.MaxInt64/int64(time.Second)) {
		return 0, false
	}
	return time.Duration(f * float64(time.Second)), true
}

var quantityUnits = map[string]int64{"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40}

// parseQuantity reads a byte quantity: a positive integer number of bytes or a
// string such as "256Mi".
func parseQuantity(v any, field string) (int64, *paramError) {
	if s, ok := v.(string); ok {
		mult := int64(1)
		num := s
		if len(s) > 2 {
			if m, ok := quantityUnits[s[len(s)-2:]]; ok {
				mult, num = m, s[:len(s)-2]
			}
		}
		n, err := strconv.ParseInt(num, 10, 64)
		if err != nil || n <= 0 || n > math.MaxInt64/mult {
			return 0, invalid("%s must be a positive byte quantity such as \"256Mi\"", field)
		}
		return n * mult, nil
	}
	n, ok := toInt(v)
	if !ok || n <= 0 {
		return 0, invalid("%s must be a positive byte quantity such as \"256Mi\"", field)
	}
	return n, nil
}
