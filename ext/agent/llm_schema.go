package agent

import (
	"fmt"
	"math"
	"reflect"
)

// schemaViolationError describes the first place a JSON value failed the
// supported JSON Schema subset. Messages name the path and the expectation,
// never the offending value, so a model's output cannot smuggle a secret into
// an error through a validation diagnostic.
type schemaViolationError struct {
	path    string
	message string
}

func (e *schemaViolationError) Error() string { return e.message }

func violation(path, format string, args ...any) *schemaViolationError {
	return &schemaViolationError{path: path, message: fmt.Sprintf("%s: %s", path, fmt.Sprintf(format, args...))}
}

// validateJSONSchema validates value against the structured-output subset the
// xflow.llm node supports: type, properties, required, enum, items and
// additionalProperties. Unknown keywords are ignored, mirroring the permissive
// projection in the API's JSON Schema export.
func validateJSONSchema(schema map[string]any, value any, path string) *schemaViolationError {
	if rawType, ok := schema["type"]; ok {
		if err := validateSchemaType(rawType, value, path); err != nil {
			return err
		}
	}

	if rawEnum, ok := schema["enum"]; ok {
		values, ok := schemaEnumValues(rawEnum)
		if !ok {
			return violation(path, "schema enum must be an array")
		}
		matched := false
		for _, candidate := range values {
			if jsonEqual(candidate, value) {
				matched = true
				break
			}
		}
		if !matched {
			return violation(path, "value is not one of the allowed enum values")
		}
	}

	if object, ok := value.(map[string]any); ok {
		properties, hasProperties := asSchemaMap(schema["properties"])
		if required, ok := schema["required"]; ok {
			for _, name := range schemaStringList(required) {
				if _, present := object[name]; !present {
					return violation(path+"/"+name, "required property %q is missing", name)
				}
			}
		}
		if hasProperties {
			for key, rawProperty := range properties {
				item, present := object[key]
				if !present {
					continue
				}
				property, ok := asSchemaMap(rawProperty)
				if !ok {
					continue
				}
				if err := validateJSONSchema(property, item, path+"/"+key); err != nil {
					return err
				}
			}
		}
		if rawAdditional, ok := schema["additionalProperties"]; ok {
			switch additional := rawAdditional.(type) {
			case bool:
				if !additional {
					for key := range object {
						if _, known := properties[key]; !known {
							return violation(path+"/"+key, "additional property %q is not allowed", key)
						}
					}
				}
			case map[string]any:
				for key, item := range object {
					if _, known := properties[key]; known {
						continue
					}
					if err := validateJSONSchema(additional, item, path+"/"+key); err != nil {
						return err
					}
				}
			}
		}
	}

	if array, ok := value.([]any); ok {
		if rawItems, ok := schema["items"]; ok {
			items, ok := asSchemaMap(rawItems)
			if !ok {
				return violation(path, "schema items must be an object")
			}
			for index, item := range array {
				if err := validateJSONSchema(items, item, fmt.Sprintf("%s[%d]", path, index)); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func validateSchemaType(rawType any, value any, path string) *schemaViolationError {
	switch typed := rawType.(type) {
	case string:
		if !knownSchemaType(typed) {
			return violation(path, "unsupported schema type %q", typed)
		}
		if !matchesSchemaType(typed, value) {
			return violation(path, "expected %s", typed)
		}
		return nil
	case []any:
		for _, item := range typed {
			name, ok := item.(string)
			if !ok {
				return violation(path, "schema type array must contain strings")
			}
			if !knownSchemaType(name) {
				return violation(path, "unsupported schema type %q", name)
			}
			if matchesSchemaType(name, value) {
				return nil
			}
		}
		names := make([]string, 0, len(typed))
		for _, item := range typed {
			names = append(names, fmt.Sprint(item))
		}
		return violation(path, "expected one of %v", names)
	case []string:
		for _, name := range typed {
			if !knownSchemaType(name) {
				return violation(path, "unsupported schema type %q", name)
			}
			if matchesSchemaType(name, value) {
				return nil
			}
		}
		return violation(path, "expected one of %v", typed)
	default:
		return violation(path, "schema type must be a string or an array of strings")
	}
}

func knownSchemaType(name string) bool {
	switch name {
	case "object", "array", "string", "number", "integer", "boolean", "null":
		return true
	default:
		return false
	}
}

func matchesSchemaType(name string, value any) bool {
	switch name {
	case "object":
		_, ok := value.(map[string]any)
		return ok
	case "array":
		_, ok := value.([]any)
		return ok
	case "string":
		_, ok := value.(string)
		return ok
	case "number":
		_, ok := numberValue(value)
		return ok
	case "integer":
		number, ok := numberValue(value)
		return ok && number == math.Trunc(number)
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "null":
		return value == nil
	default:
		return false
	}
}

func asSchemaMap(raw any) (map[string]any, bool) {
	switch typed := raw.(type) {
	case map[string]any:
		return typed, true
	case map[string]map[string]any:
		out := make(map[string]any, len(typed))
		for key, value := range typed {
			out[key] = value
		}
		return out, true
	default:
		return nil, false
	}
}

func schemaEnumValues(raw any) ([]any, bool) {
	switch typed := raw.(type) {
	case []any:
		return typed, true
	case []string:
		out := make([]any, len(typed))
		for i, value := range typed {
			out[i] = value
		}
		return out, true
	default:
		return nil, false
	}
}

func schemaStringList(raw any) []string {
	switch typed := raw.(type) {
	case []string:
		return typed
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if name, ok := item.(string); ok {
				out = append(out, name)
			}
		}
		return out
	default:
		return nil
	}
}

func jsonEqual(a, b any) bool {
	aNumber, aOK := numberValue(a)
	bNumber, bOK := numberValue(b)
	if aOK && bOK {
		return aNumber == bNumber
	}
	return reflect.DeepEqual(a, b)
}
