// Package exprx provides expression evaluation helpers originally used only by
// builtin nodes (xflow.if, xflow.switch, xflow.map, xflow.function,
// xflow.script).
//
// It was promoted from node/internal/utils/exprx to a top-level package because
// the execution layer needs to perform template evaluation at the handler
// boundary — the single common entry point — and Go's internal-package rule
// forbids execution/ from importing node/internal/.
package exprx

import (
	"errors"
	"fmt"
	"math"
	"reflect"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/vm"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/xbcio/xflow/node/supply"
	"github.com/xbcio/xflow/types"
)

// DefaultExprCacheSize bounds the compiled-expression LRU cache. Expressions
// are static configuration content, so the working set is normally small; the
// bound protects high-cardinality deployments from unbounded growth.
const DefaultExprCacheSize = 256

// exprCache holds compiled expr programs keyed by source code (plus the
// compile-mode flag). expr.Env is only used for type inference at compile
// time — the resulting *vm.Program is safe for concurrent reuse across
// different env values, so caching by code avoids recompiling the same
// expression on every node execution (e.g. once per xflow.map iteration).
// Bounded by an LRU so a deployment with high expression churn stays
// memory-bounded instead of growing without limit.
var exprCache = newExprCache(DefaultExprCacheSize)

type exprCacheKey struct {
	code   string
	asBool bool
}

type exprCacheStore struct {
	c *lru.Cache[exprCacheKey, *vm.Program]
}

func newExprCache(size int) *exprCacheStore {
	c, err := lru.New[exprCacheKey, *vm.Program](size)
	if err != nil {
		panic(err)
	}
	return &exprCacheStore{c: c}
}

// CompileExpr compiles code into a *vm.Program, reusing a cached program for
// identical (code, asBool) pairs instead of recompiling on every call.
func CompileExpr(code string, env map[string]any, asBool bool) (*vm.Program, error) {
	if err := validateExprSource(code); err != nil {
		return nil, err
	}
	key := exprCacheKey{code: code, asBool: asBool}
	if cached, ok := exprCache.c.Get(key); ok {
		return cached, nil
	}
	if err := validateExprAST(code); err != nil {
		return nil, err
	}

	// exprFunctions must be included on EVERY compile, not just the ones whose
	// source appears to use them: a program is cached by (code, asBool), so a
	// program compiled without them would be reused for later evaluations of
	// the same code and fail with "unknown name". See functions.go for why
	// they are compile options rather than env entries.
	opts := make([]expr.Option, 0, len(exprFunctions)+3)
	opts = append(opts, expr.Env(env))
	opts = append(opts, expr.MaxNodes(DefaultMaxExprASTNodes))
	opts = append(opts, exprFunctions...)
	if asBool {
		opts = append(opts, expr.AsBool())
	}
	program, err := expr.Compile(code, opts...)
	if err != nil {
		return nil, err
	}

	// LRU.Add is atomic and thread-safe; concurrent compilers of the same key
	// may both compile but only one entry is retained.
	exprCache.c.Add(key, program)
	return program, nil
}

// CheckExprSyntax reports whether code compiles as an expression, without an
// environment: every identifier is allowed (the roots $input, item, ... only
// exist at evaluation time), so only syntax and the registered functions'
// arity are checked. It is for design-time validation of authored
// expressions (engine/graph.ValidateParams, Format "expression").
//
// It deliberately bypasses the program cache. CompileExpr caches by (code,
// asBool) regardless of env, so caching a program compiled here -- without an
// env -- would hand the runtime a program its own env never type-checked.
func CheckExprSyntax(code string) error {
	if err := validateExprSource(code); err != nil {
		return err
	}
	if err := validateExprAST(code); err != nil {
		return err
	}
	opts := make([]expr.Option, 0, len(exprFunctions)+2)
	opts = append(opts, expr.AllowUndefinedVariables())
	opts = append(opts, expr.MaxNodes(DefaultMaxExprASTNodes))
	opts = append(opts, exprFunctions...)
	_, err := expr.Compile(code, opts...)
	return err
}

// CheckExprSyntaxInEnv is CheckExprSyntax against a concrete environment.
//
// The difference matters for a name the expression language does not know:
// CheckExprSyntax allows ANY undefined identifier (it exists for expressions
// whose roots are only present at evaluation time), so `toJson(...)` -- one
// letter off the builtin `toJSON` -- passes it and fails on the first
// evaluation instead. Compiling against an environment rejects that name at
// design time, which is what an authoring check needs.
//
// Callers pass an environment shaped like the runtime one (the roots as empty
// maps). Like CheckExprSyntax it bypasses the program cache, and for the same
// reason: a cached program would be reused for a real evaluation whose env was
// never consulted here.
func CheckExprSyntaxInEnv(code string, env map[string]any) error {
	if err := validateExprSource(code); err != nil {
		return err
	}
	if err := validateExprAST(code); err != nil {
		return err
	}
	opts := make([]expr.Option, 0, len(exprFunctions)+2)
	opts = append(opts, expr.Env(env))
	opts = append(opts, expr.MaxNodes(DefaultMaxExprASTNodes))
	opts = append(opts, exprFunctions...)
	_, err := expr.Compile(code, opts...)
	return err
}

// EvalExpr compiles (with caching) and runs code against env, returning the
// result. Set asBool to require the expression to evaluate to a boolean
// (used by conditional nodes like xflow.if and rules-mode xflow.switch).
func EvalExpr(code string, env map[string]any, asBool bool) (any, error) {
	program, err := CompileExpr(code, env, asBool)
	if err != nil {
		return nil, fmt.Errorf("compile expression: %w", err)
	}

	result, err := expr.Run(program, env)
	if err != nil {
		return nil, fmt.Errorf("evaluate expression: %w", err)
	}
	return result, nil
}

// ErrNonFinite is returned by CheckFinite for a value that cannot cross the
// runner protocol: JSON has no NaN or ±Inf literal, so encoding a node result
// that holds one fails at report time and surfaces as an opaque transport
// error. Handlers reject it where the expression is evaluated instead.
var ErrNonFinite = errors.New("expression result contains a non-finite number (NaN or Inf), e.g. division by zero")

// CheckFinite returns ErrNonFinite when v is a NaN or infinite float, or
// contains one anywhere inside a nested map, slice or array.
//
// Expression engines return these values happily — 1 / 0 is +Inf, 0 / 0 is
// NaN — and they are valid Go float64 values, but they are not valid JSON.
// Checking the evaluated result (not the serialized bytes) keeps the failure
// attached to the node and expression that produced it.
func CheckFinite(v any) error {
	if hasNonFinite(v) {
		return ErrNonFinite
	}
	return nil
}

// hasNonFinite walks maps, slices and arrays looking for a non-finite float.
// It is deliberately reflection-based so concrete containers such as
// []float64 and map[string]float64 are covered, not just the interface-typed
// shapes expr itself produces. Structs are not descended into: they are not an
// expression result shape.
func hasNonFinite(v any) bool {
	switch value := v.(type) {
	case float64:
		return math.IsNaN(value) || math.IsInf(value, 0)
	case float32:
		return math.IsNaN(float64(value)) || math.IsInf(float64(value), 0)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Map:
		iter := rv.MapRange()
		for iter.Next() {
			if hasNonFinite(iter.Value().Interface()) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < rv.Len(); i++ {
			if hasNonFinite(rv.Index(i).Interface()) {
				return true
			}
		}
	}
	return false
}

// BuildExprEnv constructs the expression evaluation environment from node input.
// Available variables: $input (Data), $inputs (multi-port), $vars, $config,
// $params, $runtime, $supplies, $nodes, $execution, and $workflow. The extra
// map, when non-nil, is merged into the env top level (overwriting same-named
// keys) so callers can inject additional variables — e.g. xflow.function
// spreads its "params" and xflow.script adds $credentials/$credential — without
// re-implementing the base environment.
func BuildExprEnv(input *types.Input, extra map[string]any) map[string]any {
	env := make(map[string]any, 16)

	if input.Data != nil {
		for k, v := range input.Data {
			env[k] = v
		}
	}

	env["$input"] = input.Data
	env["$inputs"] = input.Inputs
	env["$vars"] = input.Vars
	env["$config"] = input.Config
	env["$params"] = input.Params
	env["$runtime"] = RuntimeEnv(input)
	// $supplies is deliberately separate from $config: $config is immutable and
	// travels with the definition version, whereas a supply is mutable, versioned,
	// and may be stale — and stale is a first-class state a caller must be able to
	// tell apart. Merging them would also make name collisions unresolvable and
	// would flatten the failure semantics.
	//
	// The value is the registry's published shared map for the input's own
	// namespace, not a copy: this is one pointer assignment per message
	// regardless of how large the content is. Decoding happened once, when the
	// content changed.
	//
	// The namespace comes from the input, which the runner fills from the
	// lease's authoritative namespace before the handler runs. A cross-namespace
	// supply reference is deliberately not expressible: $supplies only ever
	// resolves names declared in the executing workflow's own namespace.
	env["$supplies"] = supply.Default.Decoded(input.Namespace())
	// $nodes holds the outputs of nodes referenced via $nodes['name'] in this
	// node's parameters. Populated by buildInput from the compile-time reference
	// set. nil when the node declares no $nodes references.
	env["$nodes"] = input.Nodes
	// $execution and $workflow are UNCONDITIONAL: both roots exist on every
	// call, holding empty strings when the underlying fields are unset. An
	// absent root is a compile error ("unknown name $execution") that fails the
	// whole node, so making them conditional would mean an expression that
	// compiles in one execution fails in another. $nodes can be nil because it
	// is a map value, not a missing key.
	env["$execution"] = map[string]any{
		"id": input.ExecutionID,
	}
	env["$workflow"] = map[string]any{
		"name":    input.WorkflowName,
		"version": input.WorkflowVersion,
	}

	for k, v := range extra {
		env[k] = v
	}

	return env
}

// RuntimeEnv builds the $runtime sub-environment from node input.
func RuntimeEnv(input *types.Input) map[string]any {
	env := map[string]any{
		"vars": map[string]any(nil),
	}
	if input.Runtime != nil {
		env["vars"] = input.Runtime.Vars
	}
	return env
}
