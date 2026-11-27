package graph

import (
	"fmt"
	"sort"
	"strings"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"

	"github.com/xbcio/xflow/exprx"
)

// ExprIssue is one AST-level finding about an authored expression. It is
// intentionally narrower than ParamIssue: the caller (ValidateParamsStrict)
// knows the node and JSON Pointer, and adds them.
type ExprIssue struct {
	Code     string
	Message  string
	Hint     string
	Severity string
}

// Expr scope codes.
const (
	ExprIssueCodeUnknownFunction = "unknown_function"
	ExprIssueCodeUnknownRoot     = "unknown_root"
	ExprIssueCodeUnknownName     = "unknown_name"
	ExprIssueCodeSyntax          = "syntax"
)

// BaseExprRoots are the expression roots BuildExprEnv publishes for every node:
// $input, $inputs, $vars, $config, $params, $runtime, $supplies, $nodes,
// $execution and $workflow.
var BaseExprRoots = []string{
	"$input",
	"$inputs",
	"$vars",
	"$config",
	"$params",
	"$runtime",
	"$supplies",
	"$nodes",
	"$execution",
	"$workflow",
}

// ExprScope describes what an expression may name at one node/parameter.
//
// Roots are added to BaseExprRoots: $item/$index/$items inside xflow.map, and
// $child inside xflow.subworkflow's output mapping. Identifiers are bare names
// the handler binds for this expression (item/index in xflow.transform.filter,
// keys of xflow.function's params, earlier keys of xflow.transform.set).
type ExprScope struct {
	Roots       []string
	Identifiers []string
	// WarnUnknownNames enables the bare-identifier hint. It is set for builtin
	// descriptors, whose scopes are known; a custom/runner type is opaque here.
	WarnUnknownNames bool
}

// CheckExprAST walks an expression's AST and reports three findings:
//
//   - unknown function names (error): every plain call's callee must be an
//     expr-lang builtin or an exprx-registered function. Method calls on an
//     object are left alone.
//   - unknown $-roots (error): every identifier beginning with "$" must be in
//     the base roots or the caller's scope. This catches $ctx, $secret, $node.
//   - unknown bare identifiers (warning): an unbound identifier is almost
//     always a payload field flattened into the env, so it is a hint suggesting
//     $input.<name>, never an error.
//
// It does not replace exprx.CheckExprSyntax: that compiles the expression and
// catches syntax and arity errors. Callers run the syntax check first and only
// call this for an expression that compiles.
func CheckExprAST(code string, scope ExprScope) []ExprIssue {
	tree, err := parser.Parse(code)
	if err != nil {
		return []ExprIssue{{
			Code:     ExprIssueCodeSyntax,
			Message:  sanitizeExprError(err),
			Severity: ParamIssueError,
		}}
	}

	allowedRoots := make(map[string]struct{}, len(BaseExprRoots)+len(scope.Roots))
	for _, root := range BaseExprRoots {
		allowedRoots[root] = struct{}{}
	}
	for _, root := range scope.Roots {
		allowedRoots[root] = struct{}{}
	}
	bound := make(map[string]struct{}, len(scope.Identifiers))
	for _, name := range scope.Identifiers {
		bound[name] = struct{}{}
	}

	// First pass: record identifiers that are not variable references, so the
	// second pass does not warn on a function name, a member property or a
	// map-literal key.
	skip := map[ast.Node]struct{}{}
	declared := map[string]struct{}{}
	calls := map[ast.Node]string{}
	ast.Walk(&tree.Node, visitorFunc(func(node *ast.Node) {
		switch n := (*node).(type) {
		case *ast.CallNode:
			if id, ok := n.Callee.(*ast.IdentifierNode); ok {
				skip[id] = struct{}{}
				calls[id] = id.Value
			}
		case *ast.MemberNode:
			skip[n.Property] = struct{}{}
		case *ast.PairNode:
			skip[n.Key] = struct{}{}
		case *ast.VariableDeclaratorNode:
			declared[n.Name] = struct{}{}
		}
	}))

	seen := map[string]struct{}{}
	issues := make([]ExprIssue, 0, 4)
	add := func(issue ExprIssue) {
		key := issue.Code + "\x00" + issue.Message
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		issues = append(issues, issue)
	}

	for _, name := range calls {
		if strings.HasPrefix(name, "$") {
			add(ExprIssue{
				Code:     ExprIssueCodeUnknownRoot,
				Message:  fmt.Sprintf("unknown expression root %q used as a function", name),
				Severity: ParamIssueError,
			})
			continue
		}
		if exprx.IsRegisteredFunction(name) {
			continue
		}
		add(ExprIssue{
			Code:     ExprIssueCodeUnknownFunction,
			Message:  fmt.Sprintf("unknown function %q", name),
			Hint:     closestNameHint(name, exprx.RegisteredFunctionNames()),
			Severity: ParamIssueError,
		})
	}

	ast.Walk(&tree.Node, visitorFunc(func(node *ast.Node) {
		id, ok := (*node).(*ast.IdentifierNode)
		if !ok {
			return
		}
		if _, ok := skip[id]; ok {
			return
		}
		if _, ok := declared[id.Value]; ok {
			return
		}
		if strings.HasPrefix(id.Value, "$") {
			if _, ok := allowedRoots[id.Value]; ok {
				return
			}
			allowed := make([]string, 0, len(allowedRoots))
			for root := range allowedRoots {
				allowed = append(allowed, root)
			}
			sort.Strings(allowed)
			add(ExprIssue{
				Code:     ExprIssueCodeUnknownRoot,
				Message:  fmt.Sprintf("unknown expression root %q; allowed roots are: %s", id.Value, strings.Join(allowed, ", ")),
				Severity: ParamIssueError,
			})
			return
		}
		if _, ok := bound[id.Value]; ok {
			return
		}
		if !scope.WarnUnknownNames {
			return
		}
		add(ExprIssue{
			Code:     ExprIssueCodeUnknownName,
			Message:  fmt.Sprintf("unknown identifier %q", id.Value),
			Hint:     fmt.Sprintf("if %q is an upstream field, write \"$input.%s\"", id.Value, id.Value),
			Severity: ParamIssueWarning,
		})
	}))

	return issues
}

type visitorFunc func(*ast.Node)

func (f visitorFunc) Visit(node *ast.Node) { f(node) }

// closestNameHint returns "did you mean 'x'?" for the nearest registered name
// within edit distance 2, or "" when none is close enough.
func closestNameHint(name string, candidates []string) string {
	best := ""
	bestDistance := 3
	for _, candidate := range candidates {
		d := levenshtein(strings.ToLower(name), strings.ToLower(candidate))
		if d < bestDistance {
			bestDistance = d
			best = candidate
		}
	}
	if best == "" {
		return ""
	}
	return fmt.Sprintf("did you mean '%s'?", best)
}

// levenshtein is the standard two-row edit distance.
func levenshtein(a, b string) int {
	if a == b {
		return 0
	}
	if len(a) == 0 {
		return len(b)
	}
	if len(b) == 0 {
		return len(a)
	}
	prev := make([]int, len(b)+1)
	curr := make([]int, len(b)+1)
	for j := 0; j <= len(b); j++ {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		curr[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			curr[j] = min(prev[j]+1, min(curr[j-1]+1, prev[j-1]+cost))
		}
		prev, curr = curr, prev
	}
	return prev[len(b)]
}

// sanitizeExprError keeps expr's message (which names the parse position and
// reason) and drops the source snippet and caret: the caller already names the
// node and parameter, and a multi-line snippet makes an error envelope hard to
// read. The expression itself is authored configuration, not a parameter value,
// so its syntax message carries no credential.
func sanitizeExprError(err error) string {
	msg := err.Error()
	if i := strings.IndexByte(msg, '\n'); i >= 0 {
		msg = strings.TrimSpace(msg[:i])
	}
	return msg
}
