package execution

import (
	"sort"
	"strings"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

// redactedValue replaces a collected secret in any outward-facing string.
const redactedValue = "[REDACTED]"

// sensitiveKey names a credential/parameter key whose value is secret-bearing.
// Matching is case-insensitive and ignores '_' and '-', so api_key, API-Key and
// apikey are the same key.
var sensitiveKey = map[string]struct{}{
	"token":         {},
	"password":      {},
	"secret":        {},
	"apikey":        {},
	"dsn":           {},
	"privatekey":    {},
	"authorization": {},
	"accesskey":     {},
	"secretkey":     {},
	"bearer":        {},
	"value":         {},
}

func normalizeSecretKey(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	key = strings.ReplaceAll(key, "_", "")
	key = strings.ReplaceAll(key, "-", "")
	return key
}

func isSensitiveKey(key string) bool {
	_, ok := sensitiveKey[normalizeSecretKey(key)]
	return ok
}

// secretCollector accumulates only the string values that are actually
// secret-bearing: values under a sensitive key, and values of parameters the
// handler declares Secret. Generic credential fields such as driver, host,
// region or username are deliberately not collected — scrubbing the substring
// "postgres" out of every error would destroy diagnostics without protecting a
// secret.
type secretCollector struct {
	values map[string]struct{}
}

func newSecretCollector() *secretCollector {
	return &secretCollector{values: map[string]struct{}{}}
}

func (c *secretCollector) add(value string) {
	if c == nil || value == "" {
		return
	}
	c.values[value] = struct{}{}
}

func (c *secretCollector) empty() bool {
	return c == nil || len(c.values) == 0
}

func (c *secretCollector) list() []string {
	if c == nil || len(c.values) == 0 {
		return nil
	}
	out := make([]string, 0, len(c.values))
	for v := range c.values {
		out = append(out, v)
	}
	// Longest first, so a secret that contains another collected value is
	// replaced whole rather than leaving the shorter secret's tail visible.
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

func (c *secretCollector) redact(s string) string {
	if c == nil || s == "" || len(c.values) == 0 {
		return s
	}
	for _, secret := range c.list() {
		if secret == "" {
			continue
		}
		s = strings.ReplaceAll(s, secret, redactedValue)
	}
	return s
}

// addCredentialMap walks a resolved credential map and records values held
// under sensitive keys. It never records the map's structural fields.
func (c *secretCollector) addCredentialMap(m map[string]any) {
	c.addValue(m, 0)
}

func (c *secretCollector) addValue(v any, depth int) {
	if c == nil || depth > 16 {
		return
	}
	switch value := v.(type) {
	case string:
		// A bare string reached here through a generic key. Only values under a
		// sensitive key are secret; collecting this would redact "postgres" and
		// "us-east-1" out of every diagnostic.
		return
	case map[string]any:
		for k, child := range value {
			if isSensitiveKey(k) {
				c.collectSecretSubtree(child, depth+1)
				continue
			}
			c.addValue(child, depth+1)
		}
	case []any:
		for _, child := range value {
			c.addValue(child, depth+1)
		}
	case []string:
		// A []string reached through a generic key is still not sensitive.
		return
	}
}

// collectSecretSubtree records every string below a sensitive key, including
// nested maps and arrays. A sensitive key makes its whole value secret, so a
// nested "value" or an array of tokens are all collected.
func (c *secretCollector) collectSecretSubtree(v any, depth int) {
	if c == nil || depth > 16 {
		return
	}
	switch value := v.(type) {
	case string:
		c.add(value)
	case map[string]any:
		for _, child := range value {
			c.collectSecretSubtree(child, depth+1)
		}
	case []any:
		for _, child := range value {
			c.collectSecretSubtree(child, depth+1)
		}
	case []string:
		for _, child := range value {
			c.add(child)
		}
	}
}

// addSecretParams records values of parameters the handler's descriptor marks
// Secret. Nested object/array fields are followed so a secret field inside an
// options object is collected without collecting its sibling fields.
func (c *secretCollector) addSecretParams(desc types.Descriptor, params map[string]any) {
	if c == nil || len(params) == 0 {
		return
	}
	collectSecretParams(c, desc.Params, params)
}

func collectSecretParams(c *secretCollector, specs []types.ParamSpec, values map[string]any) {
	for _, spec := range specs {
		v, ok := values[spec.Name]
		if !ok {
			continue
		}
		if spec.Secret {
			c.collectSecretSubtree(v, 0)
			continue
		}
		switch value := v.(type) {
		case map[string]any:
			if len(spec.Fields) > 0 {
				collectSecretParams(c, spec.Fields, value)
			}
		case []any:
			if spec.Item != nil {
				for _, item := range value {
					if m, ok := item.(map[string]any); ok {
						if spec.Item.Secret {
							c.collectSecretSubtree(m, 0)
						} else if len(spec.Item.Fields) > 0 {
							collectSecretParams(c, spec.Item.Fields, m)
						}
					}
				}
			}
		}
	}
}

// scrubAny returns a copy of v with every collected secret replaced. Maps and
// slices are copied rather than mutated: outputs and params may be shared with
// the engine's persisted state or with another node.
func (c *secretCollector) scrubAny(v any) any {
	if c == nil || len(c.values) == 0 {
		return v
	}
	switch value := v.(type) {
	case string:
		return c.redact(value)
	case map[string]any:
		if value == nil {
			return value
		}
		out := make(map[string]any, len(value))
		for k, child := range value {
			out[k] = c.scrubAny(child)
		}
		return out
	case []any:
		if value == nil {
			return value
		}
		out := make([]any, len(value))
		for i, child := range value {
			out[i] = c.scrubAny(child)
		}
		return out
	case []string:
		if value == nil {
			return value
		}
		out := make([]string, len(value))
		for i, child := range value {
			out[i] = c.redact(child)
		}
		return out
	case map[string]string:
		if value == nil {
			return value
		}
		out := make(map[string]string, len(value))
		for k, child := range value {
			out[k] = c.redact(child)
		}
		return out
	default:
		return value
	}
}

// scrubError clones the classified errors the runner authors and redacts their
// text. A shared sentinel error is never mutated: ClassifiedError and
// ExecutorFailure values are copied before their fields are touched.
func (c *secretCollector) scrubError(err error) error {
	if err == nil || c == nil || len(c.values) == 0 {
		return err
	}
	switch e := err.(type) {
	case *types.ClassifiedError:
		cp := *e
		cp.Message = c.redact(cp.Message)
		if len(cp.Details) > 0 {
			if scrubbed, ok := c.scrubAny(cp.Details).(map[string]any); ok {
				cp.Details = scrubbed
			}
		}
		return &cp
	case *ExecutorFailure:
		cp := *e
		cp.Err = c.scrubError(e.Err)
		return &cp
	default:
		message := err.Error()
		scrubbed := c.redact(message)
		if scrubbed == message {
			return err
		}
		// A wrapper preserves errors.Is/As for callers that classify the
		// underlying error, while Error() never renders the secret.
		return &scrubbedError{err: err, message: scrubbed}
	}
}

type scrubbedError struct {
	err     error
	message string
}

func (e *scrubbedError) Error() string { return e.message }
func (e *scrubbedError) Unwrap() error { return e.err }

// scrubTaskResult redacts the output and error of one attempt.
func (c *secretCollector) scrubTaskResult(result engine.TaskResult) engine.TaskResult {
	if c == nil || len(c.values) == 0 {
		return result
	}
	result.Error = c.scrubError(result.Error)
	if result.Output != nil {
		out := *result.Output
		if out.Data != nil {
			if scrubbed, ok := c.scrubAny(out.Data).(map[string]any); ok {
				out.Data = scrubbed
			}
		}
		if out.State != nil {
			if scrubbed, ok := c.scrubAny(out.State).(map[string]any); ok {
				out.State = scrubbed
			}
		}
		if out.Error != nil {
			business := *out.Error
			business.Message = c.redact(business.Message)
			out.Error = &business
		}
		result.Output = &out
	}
	return result
}

// RedactText replaces known secrets in text. It is exported for the sub-graph
// executor, whose results are assembled outside this package.
func RedactText(text string, secrets []string) string {
	if text == "" || len(secrets) == 0 {
		return text
	}
	c := newSecretCollector()
	for _, secret := range secrets {
		c.add(secret)
	}
	return c.redact(text)
}

// CollectSensitiveStrings returns the secret-bearing strings found in a JSON-like
// value. It is the same precision rule the per-attempt collector uses: only
// values under sensitive keys are returned, never generic fields.
func CollectSensitiveStrings(v any) []string {
	c := newSecretCollector()
	c.addValue(v, 0)
	return c.list()
}

// RedactError redacts known secrets from an error without mutating it.
func RedactError(err error, secrets []string) error {
	if err == nil || len(secrets) == 0 {
		return err
	}
	c := newSecretCollector()
	for _, secret := range secrets {
		c.add(secret)
	}
	return c.scrubError(err)
}
