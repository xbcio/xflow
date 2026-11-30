package xflow

import (
	"context"
	"io"
	"time"

	backendlocal "github.com/xbcio/xflow/backend/providers/local"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/execution/subgraph"
)

// bodyPackageCacheEntries bounds the projected-body cache. A body is projected
// once per map node at compile time, so the entry count tracks distinct map
// nodes across the workflows one engine hosts, not executions or items.
const bodyPackageCacheEntries = 64

// newBatchBodyExecutor builds the executor that runs a map node's body once per
// item, or nil when the registry cannot supply the handler inventory a body
// package must be validated against.
//
// artifactCode is the digest -> script bytes resolver (nil when the engine has
// no artifact store). It must be threaded in explicitly: the body runs on the
// FRESH backend built below, not on the engine's own, so the resolver the
// engine's backend received via NewLocal/NewCluster does not reach a body
// member. A ScriptFile node inside a map body then read a nil resolver and
// failed permanently with script.artifact_unavailable.
//
// Both modes get one. A batch escapes to a runner only where the control plane
// opts into it (engine.WithBatchEscape); everywhere else — every sdk engine,
// every inner sub-graph execution — the batch runs in this process and needs a
// body executor here, or ExecuteBatch refuses with ErrNoBatchBodyExecutor and
// the map node waits forever on a child generation that never reports.
//
// Each body attempt gets a FRESH local backend rather than the engine's own:
// the inner execution's tasks must not land on the outer queue, where the outer
// scheduler would drain them as if they belonged to the outer graph. This
// mirrors service/runner's group runtime, which does the same for group units.
//
// hooks, when non-nil, observes the inner engine each body attempt runs on.
// Without it a body item's nodes emit nothing: the inner engine is a different
// engine from the one WithHooks configured, so the outer receiver never sees
// them. It must be a receiver distinct from the outer one — a map over N items
// runs N inner executions — which is why it arrives as its own parameter rather
// than being read off the same config field.
func newBatchBodyExecutor(reg engine.HandlerRegistry, suspendDisabled bool, artifactCode func(ctx context.Context, digest string) ([]byte, error), artifactStream func(ctx context.Context, digest string, w io.Writer) error, hooks engine.Hooks) engine.BatchBodyExecutor {
	concrete, ok := reg.(*execution.Registry)
	if !ok {
		// A body package is validated against the registry's handler inventory
		// before it runs (subgraph.registryInventory). A registry that is not
		// the concrete type cannot supply one, so there is nothing to validate
		// against and no executor to build.
		return nil
	}
	var execOpts []subgraph.ExecutorOption
	if hooks != nil {
		execOpts = append(execOpts, subgraph.WithHooks(hooks))
	}
	cache := subgraph.NewPackageCache(subgraph.PackageCacheConfig{MaxEntries: bodyPackageCacheEntries})
	executor := subgraph.NewExecutor(concrete, cache, func() subgraph.Backend {
		opts := []backendlocal.Option{backendlocal.WithRegistry(concrete), backendlocal.WithConcurrency(1)}
		if artifactCode != nil {
			opts = append(opts, backendlocal.WithArtifactCodeResolver(artifactCode))
		}
		if artifactStream != nil {
			opts = append(opts, backendlocal.WithArtifactStreamResolver(artifactStream))
		}
		return backendlocal.New(opts...)
	}, execOpts...)
	// No outer deadline to forward: this executor is built once at engine
	// startup, before any per-call Request exists (see MapBodyExecutor's
	// deadline field doc in execution/subgraph/map_body.go).
	return subgraph.NewMapBodyExecutor(executor, suspendDisabled, time.Time{})
}
