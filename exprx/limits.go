package exprx

import (
	"fmt"
	"math"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/conf"
	"github.com/expr-lang/expr/parser"
)

// Expression hardening limits. These exist because an expression is evaluated
// before a node's handler runs and, without a bound, a single authored
// expression can exhaust the runner: `sprintf("%999999999s", "a")` drives a
// ~1 GB allocation, `1..100000000` and `repeat("x", 100000000)` do the same
// with a loop, and a deeply nested expression can exhaust the parser's stack.
//
// The values are deliberately generous for real workflows (a 16 KiB expression,
// 4096 AST nodes and 64 nesting levels are far beyond hand-authored content)
// and small enough that one abusive node cannot take down a process.
const (
	// DefaultMaxSprintfBytes bounds one sprintf result.
	DefaultMaxSprintfBytes = 64 << 10
	// DefaultMaxExprSourceBytes bounds one expression's source length.
	DefaultMaxExprSourceBytes = 16 << 10
	// DefaultMaxExprASTNodes bounds the parsed AST node count.
	DefaultMaxExprASTNodes = 4096
	// DefaultMaxExprDepth bounds nesting, measured from the root.
	DefaultMaxExprDepth = 64
	// DefaultMaxRangeItems bounds a literal `a..b` range.
	DefaultMaxRangeItems = 10000
	// DefaultMaxRepeatCount bounds a literal repeat("x", n) count.
	DefaultMaxRepeatCount = 10000
)

// errExprLimit formats a non-retryable authoring error. The expression VALUE is
// never echoed: an expression can read a credential into its result.
func errExprLimit(format string, args ...any) error {
	return fmt.Errorf("expression limit: "+format, args...)
}

// validateExprSource rejects an expression whose source is larger than the
// ceiling. It runs before the cache lookup so an oversized expression never
// occupies a cache slot or reaches the parser.
func validateExprSource(code string) error {
	if len(code) > DefaultMaxExprSourceBytes {
		return errExprLimit("expression source is %d bytes, exceeding the %d-byte ceiling",
			len(code), DefaultMaxExprSourceBytes)
	}
	return nil
}

// validateExprAST parses code with a hard node budget and then checks nesting
// depth plus the two allocation-amplifying constructs that expr evaluates
// internally: a literal range (`1..N`) and `repeat(s, n)`. Parsing here is
// separate from expr.Compile because the compiler's own node budget defaults to
// 10000 and its optimizer rewrites nodes before we could see them.
func validateExprAST(code string) error {
	cfg := conf.CreateNew()
	cfg.MaxNodes = DefaultMaxExprASTNodes
	tree, err := parser.ParseWithConfig(code, cfg)
	if err != nil {
		return err
	}
	if tree == nil || tree.Node == nil {
		return nil
	}
	if _, err := inspectExprNode(tree.Node, 1); err != nil {
		return err
	}
	return nil
}

// inspectExprNode walks one AST node, returning its subtree height. depth is
// the nesting level of n (root = 1).
func inspectExprNode(n ast.Node, depth int) (int, error) {
	if n == nil {
		return 0, nil
	}
	if depth > DefaultMaxExprDepth {
		return 0, errExprLimit("nesting depth exceeds the %d-level ceiling", DefaultMaxExprDepth)
	}
	switch node := n.(type) {
	case *ast.NilNode, *ast.IdentifierNode, *ast.IntegerNode, *ast.FloatNode,
		*ast.BoolNode, *ast.StringNode, *ast.BytesNode, *ast.ConstantNode,
		*ast.PointerNode:
		return 1, nil
	case *ast.UnaryNode:
		h, err := inspectExprNode(node.Node, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + h, nil
	case *ast.BinaryNode:
		if err := checkLiteralRange(node); err != nil {
			return 0, err
		}
		l, err := inspectExprNode(node.Left, depth+1)
		if err != nil {
			return 0, err
		}
		r, err := inspectExprNode(node.Right, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + max(l, r), nil
	case *ast.ChainNode:
		h, err := inspectExprNode(node.Node, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + h, nil
	case *ast.MemberNode:
		a, err := inspectExprNode(node.Node, depth+1)
		if err != nil {
			return 0, err
		}
		b, err := inspectExprNode(node.Property, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + max(a, b), nil
	case *ast.SliceNode:
		h, err := inspectExprNode(node.Node, depth+1)
		if err != nil {
			return 0, err
		}
		for _, child := range []ast.Node{node.From, node.To} {
			if child == nil {
				continue
			}
			ch, err := inspectExprNode(child, depth+1)
			if err != nil {
				return 0, err
			}
			h = max(h, ch)
		}
		return 1 + h, nil
	case *ast.CallNode:
		if err := checkRepeatCall(node.Callee, node.Arguments); err != nil {
			return 0, err
		}
		h, err := inspectExprNode(node.Callee, depth+1)
		if err != nil {
			return 0, err
		}
		for _, arg := range node.Arguments {
			ah, err := inspectExprNode(arg, depth+1)
			if err != nil {
				return 0, err
			}
			h = max(h, ah)
		}
		return 1 + h, nil
	case *ast.BuiltinNode:
		if err := checkRepeatCall(&ast.IdentifierNode{Value: node.Name}, node.Arguments); err != nil {
			return 0, err
		}
		h := 0
		for _, arg := range node.Arguments {
			ah, err := inspectExprNode(arg, depth+1)
			if err != nil {
				return 0, err
			}
			h = max(h, ah)
		}
		return 1 + h, nil
	case *ast.PredicateNode:
		h, err := inspectExprNode(node.Node, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + h, nil
	case *ast.VariableDeclaratorNode:
		a, err := inspectExprNode(node.Value, depth+1)
		if err != nil {
			return 0, err
		}
		b, err := inspectExprNode(node.Expr, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + max(a, b), nil
	case *ast.SequenceNode:
		h, err := inspectNodes(node.Nodes, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + h, nil
	case *ast.ConditionalNode:
		h, err := inspectExprNode(node.Cond, depth+1)
		if err != nil {
			return 0, err
		}
		for _, child := range []ast.Node{node.Exp1, node.Exp2} {
			ch, err := inspectExprNode(child, depth+1)
			if err != nil {
				return 0, err
			}
			h = max(h, ch)
		}
		return 1 + h, nil
	case *ast.ArrayNode:
		h, err := inspectNodes(node.Nodes, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + h, nil
	case *ast.MapNode:
		h, err := inspectNodes(node.Pairs, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + h, nil
	case *ast.PairNode:
		a, err := inspectExprNode(node.Key, depth+1)
		if err != nil {
			return 0, err
		}
		b, err := inspectExprNode(node.Value, depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + max(a, b), nil
	default:
		// An unknown node shape is not ours to reject: future expr versions
		// may add one, and a false rejection would break valid workflows. The
		// parser's node budget still bounds its overall size.
		return 1, nil
	}
}

func inspectNodes(nodes []ast.Node, depth int) (int, error) {
	h := 0
	for _, child := range nodes {
		ch, err := inspectExprNode(child, depth)
		if err != nil {
			return 0, err
		}
		h = max(h, ch)
	}
	return h, nil
}

// checkLiteralRange rejects a constant `a..b` whose item count exceeds the
// ceiling. A dynamic range still has expr's VM memory budget as a backstop; a
// literal one is knowable here and rejected without evaluating it.
func checkLiteralRange(node *ast.BinaryNode) error {
	if node.Operator != ".." {
		return nil
	}
	left, lok := node.Left.(*ast.IntegerNode)
	right, rok := node.Right.(*ast.IntegerNode)
	if !lok || !rok {
		return nil
	}
	size := int64(right.Value) - int64(left.Value)
	if size < 0 {
		size = -size
	}
	size++
	if size > DefaultMaxRangeItems {
		return errExprLimit("literal range has %d items, exceeding the %d-item ceiling",
			size, DefaultMaxRangeItems)
	}
	return nil
}

// checkRepeatCall rejects repeat("x", N) with a constant N over the ceiling.
// Both the parser's CallNode and the compiler's BuiltinNode shape are accepted,
// because this check can see either depending on when it runs.
func checkRepeatCall(callee ast.Node, args []ast.Node) error {
	name := ""
	switch c := callee.(type) {
	case *ast.IdentifierNode:
		name = c.Value
	case nil:
		return nil
	}
	if name != "repeat" || len(args) < 2 {
		return nil
	}
	count, ok := args[1].(*ast.IntegerNode)
	if !ok {
		return nil
	}
	if count.Value < 0 || int64(count.Value) > DefaultMaxRepeatCount {
		return errExprLimit("repeat count %d exceeds the %d-item ceiling", count.Value, DefaultMaxRepeatCount)
	}
	return nil
}

// checkSprintfFormat bounds the allocation an authored format string can drive
// before fmt.Sprintf performs it. Width and precision are the amplification
// knobs: `%999999999s` asks fmt to allocate that many bytes, so the format is
// inspected first and rejected with a clear error. A post-check in the sprintf
// wrapper covers the remaining case of many large arguments.
func checkSprintfFormat(format string, args []any) error {
	argIndex := 0
	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		i++
		if i >= len(format) {
			return nil
		}
		if format[i] == '%' {
			continue
		}
		// Flags.
		for i < len(format) && isFormatFlag(format[i]) {
			i++
		}
		// Argument indexes (`%[2]d`, `%[2]*[1]s`) may precede the width and the
		// precision. Skipping them is load-bearing: `%[1]999999999s` is a
		// valid format whose width would otherwise be missed, and `%[2]*s`
		// takes its width from the second argument, not the first.
		if explicit, idx := skipFormatIndex(format, &i); explicit {
			argIndex = idx
		}
		// Width, either digits or '*'.
		if i < len(format) && format[i] == '*' {
			value, ok := sprintfIntArg(args, argIndex)
			argIndex++
			if ok && absInt64(value) > DefaultMaxSprintfBytes {
				return errExprLimit("sprintf width %d exceeds the %d-byte ceiling",
					absInt64(value), DefaultMaxSprintfBytes)
			}
			i++
			if explicit, idx := skipFormatIndex(format, &i); explicit {
				argIndex = idx
			}
		} else if width, ok := scanFormatNumber(format, &i); ok && width > DefaultMaxSprintfBytes {
			return errExprLimit("sprintf width %d exceeds the %d-byte ceiling",
				width, DefaultMaxSprintfBytes)
		}
		// Precision, either digits or '*'.
		if i < len(format) && format[i] == '.' {
			i++
			if explicit, idx := skipFormatIndex(format, &i); explicit {
				argIndex = idx
			}
			if i < len(format) && format[i] == '*' {
				value, ok := sprintfIntArg(args, argIndex)
				argIndex++
				if ok && absInt64(value) > DefaultMaxSprintfBytes {
					return errExprLimit("sprintf precision %d exceeds the %d-byte ceiling",
						absInt64(value), DefaultMaxSprintfBytes)
				}
				i++
				_, _ = skipFormatIndex(format, &i)
			} else {
				if precision, ok := scanFormatNumber(format, &i); ok && precision > DefaultMaxSprintfBytes {
					return errExprLimit("sprintf precision %d exceeds the %d-byte ceiling",
						precision, DefaultMaxSprintfBytes)
				}
			}
		}
		// The verb itself is left to fmt.Sprintf, which rejects an invalid one.
	}
	return nil
}

func isFormatFlag(b byte) bool {
	switch b {
	case '+', '-', '#', ' ', '0':
		return true
	}
	return false
}

// skipFormatIndex advances past one `[n]` explicit argument index, when present,
// and returns its 0-based argument position.
func skipFormatIndex(format string, i *int) (bool, int) {
	if *i >= len(format) || format[*i] != '[' {
		return false, 0
	}
	end := *i + 1
	for end < len(format) && format[end] != ']' {
		end++
	}
	if end >= len(format) {
		return false, 0
	}
	n := 0
	for _, c := range format[*i+1 : end] {
		if c < '0' || c > '9' {
			return false, 0
		}
		n = n*10 + int(c-'0')
	}
	if n < 1 {
		return false, 0
	}
	*i = end + 1
	return true, n - 1
}

func scanFormatNumber(format string, i *int) (int64, bool) {
	var value int64
	found := false
	for *i < len(format) && format[*i] >= '0' && format[*i] <= '9' {
		found = true
		if value <= math.MaxInt64/10 {
			value = value*10 + int64(format[*i]-'0')
		}
		*i = *i + 1
	}
	return value, found
}

func sprintfIntArg(args []any, index int) (int64, bool) {
	if index < 0 || index >= len(args) {
		return 0, false
	}
	switch v := args[index].(type) {
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		return int64(v), true
	case float32:
		return int64(v), true
	}
	return 0, false
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
