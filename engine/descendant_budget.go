package engine

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// ErrDescendantLimit is returned when one root execution tree has spawned more
// sub-executions than the server ceiling allows. It is permanent: the tree's
// shape is the definition's shape, so retrying the same expansion cannot
// succeed.
var ErrDescendantLimit = fmt.Errorf("descendant execution ceiling reached: %w", types.ErrPermanent)

// ErrNamespaceExecutionLimit is returned when a namespace already has the
// configured number of active executions. It is transient: a slot will free
// when a running execution concludes.
var ErrNamespaceExecutionLimit = fmt.Errorf("namespace active execution ceiling reached")

// descendantTracker counts the sub-executions one root execution tree has
// spawned. The count is process-local: it bounds the amplification a single
// replica can observe, which is the DoS shape at issue (one submission fanning
// out into thousands of children / map items). A multi-replica deployment gets
// a per-replica share, exactly like APILimits' local mode.
type descendantTracker struct {
	mu        sync.Mutex
	used      map[types.ExecutionID]int
	rootOf    map[types.ExecutionID]types.ExecutionID
	lastUsed  map[types.ExecutionID]time.Time
	lastSweep time.Time
}

func newDescendantTracker() *descendantTracker {
	return &descendantTracker{
		used:     make(map[types.ExecutionID]int),
		rootOf:   make(map[types.ExecutionID]types.ExecutionID),
		lastUsed: make(map[types.ExecutionID]time.Time),
	}
}

// reserve charges n descendants to the root tree that owns id. It walks the
// ParentID chain (bounded, because the sub-workflow depth is bounded) and
// caches the answer, so a map node's every expansion pays one map lookup.
func (e *Engine) reserveDescendants(ctx context.Context, id types.ExecutionID, n int, limit int) error {
	if e == nil || e.descendants == nil || n <= 0 || limit <= 0 {
		return nil
	}
	root, err := e.rootExecution(ctx, id)
	if err != nil {
		return err
	}
	t := e.descendants
	t.mu.Lock()
	defer t.mu.Unlock()
	used := t.used[root] + n
	if used > limit {
		return fmt.Errorf("%w: root %q would spawn %d sub-executions, exceeding the %d ceiling",
			ErrDescendantLimit, root, used, limit)
	}
	t.used[root] = used
	t.rootOf[id] = root
	t.rootOf[root] = root
	t.lastUsed[root] = time.Now()
	t.sweepLocked(time.Now())
	return nil
}

// rootExecution resolves the top of id's parent chain, caching each hop.
func (e *Engine) rootExecution(ctx context.Context, id types.ExecutionID) (types.ExecutionID, error) {
	t := e.descendants
	t.mu.Lock()
	if root, ok := t.rootOf[id]; ok {
		t.mu.Unlock()
		return root, nil
	}
	t.mu.Unlock()

	root := id
	current := id
	for depth := 0; depth < 64; depth++ {
		snap, err := e.state.GetExecution(ctx, current)
		if err != nil {
			return "", fmt.Errorf("resolve root execution for %q: %w", id, err)
		}
		if snap == nil || snap.ParentID == "" {
			root = current
			break
		}
		current = snap.ParentID
	}
	t.mu.Lock()
	t.rootOf[id] = root
	t.mu.Unlock()
	return root, nil
}

// sweepLocked bounds the tracker's own memory on a long-lived process. A root
// idle for an hour is dropped; a tree still actively spawning has touched its
// entry recently.
func (t *descendantTracker) sweepLocked(now time.Time) {
	if len(t.used) < 4096 || now.Sub(t.lastSweep) < time.Minute {
		return
	}
	t.lastSweep = now
	for root := range t.used {
		if now.Sub(t.lastUsed[root]) < time.Hour {
			continue
		}
		delete(t.used, root)
		delete(t.lastUsed, root)
		delete(t.rootOf, root)
		for child, childRoot := range t.rootOf {
			if childRoot == root {
				delete(t.rootOf, child)
			}
		}
	}
}

// releaseDescendantTracking is called from EvictExecution. Only a root's own
// eviction clears the counter; evicting a child just forgets its cache entry,
// because the root is still alive and its budget must stay spent.
func (e *Engine) releaseDescendantTracking(id types.ExecutionID) {
	if e == nil || e.descendants == nil {
		return
	}
	t := e.descendants
	t.mu.Lock()
	defer t.mu.Unlock()
	if root, ok := t.rootOf[id]; ok && root == id {
		delete(t.used, id)
		delete(t.lastUsed, id)
		for child, childRoot := range t.rootOf {
			if childRoot == id {
				delete(t.rootOf, child)
			}
		}
	}
	delete(t.rootOf, id)
}

// admitNamespaceExecution reserves one active-execution slot in ns, when the
// engine was configured with WithMaxActiveExecutionsPerNamespace. The slot is
// released by EvictExecution when the execution's records are evicted.
func (e *Engine) admitNamespaceExecution(ns string) error {
	if e == nil || e.maxActivePerNamespace <= 0 {
		return nil
	}
	e.activeMu.Lock()
	defer e.activeMu.Unlock()
	if e.activeByNS == nil {
		e.activeByNS = make(map[string]int)
	}
	if e.activeByNS[ns] >= e.maxActivePerNamespace {
		return fmt.Errorf("%w: namespace %q already has %d active executions (ceiling %d)",
			ErrNamespaceExecutionLimit, ns, e.activeByNS[ns], e.maxActivePerNamespace)
	}
	e.activeByNS[ns]++
	return nil
}

func (e *Engine) trackExecutionNamespace(id types.ExecutionID, ns string) {
	e.activeMu.Lock()
	defer e.activeMu.Unlock()
	if e.activeExecNS == nil {
		e.activeExecNS = make(map[types.ExecutionID]string)
	}
	e.activeExecNS[id] = ns
}

func (e *Engine) releaseExecutionNamespace(id types.ExecutionID) {
	if e == nil {
		return
	}
	e.activeMu.Lock()
	defer e.activeMu.Unlock()
	ns, ok := e.activeExecNS[id]
	if !ok {
		return
	}
	delete(e.activeExecNS, id)
	if e.activeByNS[ns] > 0 {
		e.activeByNS[ns]--
	}
	if e.activeByNS[ns] == 0 {
		delete(e.activeByNS, ns)
	}
}

// executionNamespace is the namespace a submission is scoped to. The snapshot
// is authoritative when it carries one; the submitting context is the fallback
// for the paths that do not stamp it.
func executionNamespace(ctx context.Context, snap *ExecutionSnapshot) string {
	if snap != nil && snap.Namespace != "" {
		return snap.Namespace
	}
	return string(namespace.FromContext(ctx))
}

// withExecutionLimits wraps the start path with the per-namespace active
// execution ceiling. It must be called before the store persists anything.
func (e *Engine) withExecutionLimits(ctx context.Context, snap *ExecutionSnapshot) error {
	if e == nil || e.maxActivePerNamespace <= 0 {
		return nil
	}
	ns := executionNamespace(ctx, snap)
	if err := e.admitNamespaceExecution(ns); err != nil {
		return err
	}
	e.trackExecutionNamespace(snap.ID, ns)
	return nil
}
