package graph

import (
	"strings"
	"testing"

	"github.com/xbcio/xflow/types"
)

func exprIssueKeys(issues []ExprIssue) []string {
	out := make([]string, 0, len(issues))
	for _, issue := range issues {
		out = append(out, issue.Code+" "+issue.Severity+" "+issue.Message)
	}
	return out
}

func TestCheckExprASTAcceptsIdiomaticBareIdentifiers(t *testing.T) {
	for _, code := range []string{
		"age > 18",
		"items",
		"item.price * quantity",
		"function.params.total",
		"$input.amount >= 100 && sprintf(\"%.2f\", $input.amount) != \"\"",
		"len(items) > 0",
		"items[0].price",
	} {
		t.Run(code, func(t *testing.T) {
			for _, issue := range CheckExprAST(code, ExprScope{WarnUnknownNames: true}) {
				if issue.Code == ExprIssueCodeSyntax {
					t.Fatalf("unexpected syntax issue: %+v", issue)
				}
			}
		})
	}
}

func TestCheckExprASTUnknownFunctionIsAnErrorWithHint(t *testing.T) {
	issues := CheckExprAST("toJson($input)", ExprScope{WarnUnknownNames: true})
	if len(issues) != 1 {
		t.Fatalf("issues = %v, want exactly one", exprIssueKeys(issues))
	}
	if issues[0].Code != ExprIssueCodeUnknownFunction || issues[0].Severity != ParamIssueError {
		t.Fatalf("issue = %+v, want unknown_function error", issues[0])
	}
	if !strings.Contains(issues[0].Hint, "toJSON") {
		t.Fatalf("hint = %q, want the registered toJSON suggestion", issues[0].Hint)
	}

	// A $ function call is caught by the root rule: a $-name is never a valid
	// callee, and the message says so.
	issues = CheckExprAST("$now()", ExprScope{})
	if len(issues) != 1 || issues[0].Code != ExprIssueCodeUnknownRoot {
		t.Fatalf("$now: issues = %v, want unknown_root", exprIssueKeys(issues))
	}
}

func TestCheckExprASTRootScope(t *testing.T) {
	base := CheckExprAST("$input.x + $nodes['a'].y + $workflow.name", ExprScope{})
	if len(base) != 0 {
		t.Fatalf("base roots rejected: %v", exprIssueKeys(base))
	}

	for _, code := range []string{"$ctx.x", "$secret", "$node('a')"} {
		issues := CheckExprAST(code, ExprScope{})
		if len(issues) != 1 || issues[0].Code != ExprIssueCodeUnknownRoot {
			t.Fatalf("%s: issues = %v, want unknown_root", code, exprIssueKeys(issues))
		}
	}

	// $item is only legal in the map scope.
	if issues := CheckExprAST("$item.price", ExprScope{}); len(issues) != 1 || issues[0].Code != ExprIssueCodeUnknownRoot {
		t.Fatalf("$item outside map: issues = %v", exprIssueKeys(issues))
	}
	if issues := CheckExprAST("$item.price + $index", ExprScope{Roots: []string{"$item", "$index", "$items"}}); len(issues) != 0 {
		t.Fatalf("$item in map: issues = %v", exprIssueKeys(issues))
	}

	if issues := CheckExprAST("$child.result", ExprScope{Roots: []string{"$child"}}); len(issues) != 0 {
		t.Fatalf("$child in subworkflow output: issues = %v", exprIssueKeys(issues))
	}
}

func TestCheckExprASTBareNameHintIsWarningOnly(t *testing.T) {
	issues := CheckExprAST("age > 18", ExprScope{WarnUnknownNames: true})
	if len(issues) != 1 || issues[0].Code != ExprIssueCodeUnknownName || issues[0].Severity != ParamIssueWarning {
		t.Fatalf("issues = %v, want one unknown_name warning", exprIssueKeys(issues))
	}
	if !strings.Contains(issues[0].Hint, "$input.age") {
		t.Fatalf("hint = %q, want $input.age suggestion", issues[0].Hint)
	}

	// Bound identifiers and non-variable positions stay quiet.
	if issues := CheckExprAST("item.amount >= 100", ExprScope{Identifiers: []string{"item"}, WarnUnknownNames: true}); len(issues) != 0 {
		t.Fatalf("bound item warned: %v", exprIssueKeys(issues))
	}
	if issues := CheckExprAST(`{"key": 1, value: 2}`, ExprScope{WarnUnknownNames: true}); len(issues) != 0 {
		t.Fatalf("map literal keys warned: %v", exprIssueKeys(issues))
	}
}

func TestValidateParamsStrictUnknownField(t *testing.T) {
	desc := types.Descriptor{Type: "xflow.http", Params: []types.ParamSpec{
		{Name: "url", Type: types.ParamString},
		{Name: "options", Type: types.ParamObject, Fields: []types.ParamSpec{
			{Name: "timeout", Type: types.ParamString},
		}},
	}}

	// Non-strict keeps the historical behavior: no unknown-field finding.
	if issues := ValidateParams(desc, map[string]any{"url": "https://x", "options": map[string]any{"timeot": "5s"}}); len(issues) != 0 {
		t.Fatalf("non-strict issues = %+v, want none", issues)
	}

	issues := ValidateParamsStrict(desc, map[string]any{"url": "https://x", "options": map[string]any{"timeot": "5s"}})
	if len(issues) != 1 {
		t.Fatalf("issues = %+v, want one", issues)
	}
	if issues[0].Code != ParamIssueCodeUnknownField || issues[0].Severity != ParamIssueError {
		t.Fatalf("issue = %+v, want unknown_field error on a builtin", issues[0])
	}
	if issues[0].Path != "/parameters/options/timeot" {
		t.Fatalf("path = %q", issues[0].Path)
	}
	if !strings.Contains(issues[0].Hint, "timeout") {
		t.Fatalf("hint = %q, want 'did you mean timeout'", issues[0].Hint)
	}

	// A custom descriptor cannot prove its own closedness, so the same typo is
	// a warning.
	custom := desc
	custom.Type = "custom.node"
	issues = ValidateParamsStrict(custom, map[string]any{"url": "https://x", "options": map[string]any{"timeot": "5s"}})
	if len(issues) != 1 || issues[0].Severity != ParamIssueWarning {
		t.Fatalf("custom issues = %+v, want one warning", issues)
	}
}

func TestValidateParamsStrictOpenObjectsAndAdditionalProperties(t *testing.T) {
	desc := types.Descriptor{Type: "xflow.http", Params: []types.ParamSpec{
		{Name: "free", Type: types.ParamObject},
		{Name: "open", Type: types.ParamObject, AdditionalProperties: true, Fields: []types.ParamSpec{
			{Name: "known", Type: types.ParamString},
		}},
	}}
	issues := ValidateParamsStrict(desc, map[string]any{
		"free": map[string]any{"anything": true},
		"open": map[string]any{"known": "x", "extra": true},
	})
	if len(issues) != 0 {
		t.Fatalf("open objects reported unknown fields: %+v", issues)
	}

	// Descriptor.AdditionalProperties opens the top level (xflow.script).
	open := types.Descriptor{Type: "xflow.script", AdditionalProperties: true, Params: []types.ParamSpec{
		{Name: "code", Type: types.ParamString},
	}}
	if issues := ValidateParamsStrict(open, map[string]any{"code": "return 1", "custom": "ok"}); len(issues) != 0 {
		t.Fatalf("open descriptor reported unknown fields: %+v", issues)
	}
}

func TestValidateParamsStrictSafeTypeChecks(t *testing.T) {
	desc := types.Descriptor{Type: "xflow.http", Params: []types.ParamSpec{
		{Name: "options", Type: types.ParamObject, Fields: []types.ParamSpec{{Name: "timeout", Type: types.ParamString}}},
		{Name: "tags", Type: types.ParamArray, Item: &types.ParamSpec{Type: types.ParamString}},
	}}
	issues := ValidateParamsStrict(desc, map[string]any{"options": []any{"x"}, "tags": map[string]any{"a": 1}})
	if len(issues) != 2 {
		t.Fatalf("issues = %+v, want object and array type errors", issues)
	}
	for _, is := range issues {
		if is.Code != ParamIssueCodeType || is.Severity != ParamIssueError {
			t.Errorf("issue = %+v, want type error", is)
		}
	}

	// A string is never type-checked: cast-based handlers accept it, and it may
	// be a template the caller rendered before validation.
	if issues := ValidateParamsStrict(desc, map[string]any{"options": "$input.options", "tags": "$input.tags"}); len(issues) != 0 {
		t.Fatalf("string values were type-checked: %+v", issues)
	}

	// xflow.database.data accepts an array for insert_many.
	db := types.Descriptor{Type: "xflow.database", Params: []types.ParamSpec{
		{Name: "data", Type: types.ParamObject},
	}}
	if issues := ValidateParamsStrict(db, map[string]any{"data": []any{map[string]any{"id": 1}}}); len(issues) != 0 {
		t.Fatalf("database.data array rejected: %+v", issues)
	}
}

func TestValidateParamsExpressionAST(t *testing.T) {
	desc := types.Descriptor{Type: "xflow.if", Params: []types.ParamSpec{
		{Name: "condition", Type: types.ParamString, Constraints: &types.Constraints{Format: FormatExpression}},
	}}
	issues := ValidateParamsStrict(desc, map[string]any{"condition": "toJson($input)"})
	if len(issues) != 1 || issues[0].Code != ParamIssueCodeUnknownFunction {
		t.Fatalf("issues = %+v, want unknown_function", issues)
	}

	issues = ValidateParamsStrict(desc, map[string]any{"condition": "$ctx.ok"})
	if len(issues) != 1 || issues[0].Code != ParamIssueCodeUnknownRoot {
		t.Fatalf("issues = %+v, want unknown_root", issues)
	}

	// A syntax error keeps expr's position and reason, not a generic message.
	issues = ValidateParamsStrict(desc, map[string]any{"condition": "a +"})
	if len(issues) != 1 || !strings.Contains(issues[0].Message, "(1:") {
		t.Fatalf("issues = %+v, want the parser position in the message", issues)
	}
}

func TestValidateParamsExpressionScopes(t *testing.T) {
	mapDesc := types.Descriptor{Type: "xflow.map", Params: []types.ParamSpec{
		{Name: "expression", Type: types.ParamString, Constraints: &types.Constraints{Format: FormatExpression}},
	}}
	if issues := ValidateParamsStrict(mapDesc, map[string]any{"expression": "$item.price"}); len(issues) != 0 {
		t.Fatalf("$item in map expression rejected: %+v", issues)
	}

	sub := types.Descriptor{Type: "xflow.subworkflow", Params: []types.ParamSpec{
		{Name: "output", Type: types.ParamObject},
	}}
	if issues := ValidateParamsStrict(sub, map[string]any{"output": map[string]any{"id": "$child.id"}}); len(issues) != 0 {
		t.Fatalf("$child in subworkflow output rejected: %+v", issues)
	}
	if issues := ValidateParamsStrict(sub, map[string]any{"output": map[string]any{"id": "$input.id + $item.id"}}); len(issues) != 1 || issues[0].Code != ParamIssueCodeUnknownRoot {
		t.Fatalf("$item outside map accepted: %+v", issues)
	}
}
