package engine

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// expandsIntoSubExecutions reports whether this node's successful output is a
// fan-out descriptor to expand rather than a value to commit.
//
// The answer is a structural property of the graph, not of the payload: a node
// expands exactly when the compiler projected a sub-graph body for it. That is
// decidable at compile time, so it is decided there —
// engine/graph.projectNodeBodies puts the body on the node, and the snapshot
// decoder refuses to load a node that declares a body without one, which is
// what makes BodyAt authoritative here.
//
// The previous criterion sniffed the payload for "_loop"/"_split" marker keys.
// Payloads cannot answer this question: any handler can name a field "_loop",
// and doing so turned it into a fan-out node whose batches then had no body to
// run — every batch failed, retried, and the execution hung until its deadline.
// The markers were removed rather than renamed, because a key that must be
// present for correctness but that nothing can validate is a liability whatever
// it is called.
func expandsIntoSubExecutions(g *graph.Graph, nodeIdx int) bool {
	return g != nil && g.BodyAt(nodeIdx) != nil
}

// taskResultExpands narrows expandsIntoSubExecutions to the results that
// actually fan out. Only a success does: a map node that failed, or that routed
// to its error port, is an ordinary node failure. The payload-sniffing criterion
// got this for free, because a failed task carries no output to sniff; a
// criterion read off the graph has to say it.
//
// Measured: dropping the narrowing changes no observable behaviour today. A
// failing map then reaches commitLegacyTaskResult instead, and since both entry
// points now delegate to one shared verdict sequence
// (commitTaskResultWithStrategy), its error branch is not merely the same shape
// as the acyclic one — it is the same code. The terminal commit then redirects
// back to commitAcyclicNode for any acyclic graph, so the two paths converge.
// The narrowing is kept because the last leg of that convergence is still
// incidental: it rests on commitLegacyNodeWithClassification's !AllowCycles
// redirect rather than on anything structural, and a failure has no business
// entering an expansion path to begin with.
func taskResultExpands(g *graph.Graph, lease *TaskLease, result TaskResult) bool {
	if result.Error != nil || result.Output == nil || result.Output.Error != nil {
		return false
	}
	if outputPortRetryError(result.Output) != nil {
		return false
	}
	return expandsIntoSubExecutions(g, lease.Task.NodeIdx)
}

// expandLoopSplit starts one lease-fenced child generation. The parent stays
// waiting with its original lease metadata, so the normal sweeper can reclaim
// a crash between child creation, batch delivery, and parent finalization.
func (e *Engine) expandLoopSplit(ctx context.Context, lease *TaskLease, g *graph.Graph, data map[string]any) error {
	if lease == nil {
		return ErrInvalidLeaseToken
	}
	batches, err := loopSplitBatches(data)
	if err != nil {
		return fmt.Errorf("decode loop/split batches for %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	if len(batches) == 0 {
		return e.completeLoopSplit(ctx, lease, g, []map[string]any{}, nil)
	}
	totalItems := 0
	for _, batch := range batches {
		totalItems += len(batch)
	}
	if limits := g.Limits(); limits != nil {
		if err := enforceMapItemCeiling(limits, totalItems); err != nil {
			return err
		}
		if err := e.reserveDescendants(ctx, lease.Task.ExecutionID, totalItems, limits.MaxDescendantExecutions); err != nil {
			return err
		}
	}

	expander, ok := e.state.(DurableLeaseExpander)
	if !ok {
		return ErrAtomicCommitUnsupported
	}
	children := make([]SubExecution, 0, len(batches))
	entries := make([]OutboxEntry, 0, len(batches))
	for i, batch := range batches {
		childID := expansionChildID(lease, i)
		children = append(children, SubExecution{
			ParentExecID: lease.Task.ExecutionID,
			ParentNode:   lease.Task.NodeName,
			ChildExecID:  childID,
			BatchIndex:   i,
			Status:       types.ExecutionStatusRunning,
		})
		entries = append(entries, OutboxEntry{
			ID:   expansionOutboxID(lease, i),
			Task: expansionBatchTask(lease, childID, i, batch, data),
		})
	}
	if err := e.externalizeExpansionBatches(ctx, lease.Task.ExecutionID, data, batches, entries); err != nil {
		return fmt.Errorf("externalize loop/split batch items %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	started, err := expander.BeginTaskExpansionWithOutbox(ctx, lease, children, entries)
	if err != nil {
		return fmt.Errorf("begin durable loop/split expansion %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	if !started {
		return ErrInvalidLeaseToken
	}
	if err := e.FlushOutbox(ctx, lease.Task.ExecutionID); err != nil {
		return fmt.Errorf("deliver loop/split batches for %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	return nil
}

// enforceMapItemCeiling rejects an expansion whose total item count exceeds the
// compiled graph's ceiling. It is the runtime half of the xflow.map fan-out
// bound: the compile pass sees only a literal items array, while the handler
// can produce its list from an expression.
func enforceMapItemCeiling(limits *graph.CompileLimits, total int) error {
	if limits == nil || limits.MaxMapItems <= 0 || total <= limits.MaxMapItems {
		return nil
	}
	return types.NewPermanentError("map.items_limit",
		fmt.Sprintf("xflow.map expanded %d items, exceeding the %d-item ceiling", total, limits.MaxMapItems))
}

// loopSplitBatches accepts both native Go batches and the []any representation
// produced when a runner result is decoded from JSON.
func loopSplitBatches(data map[string]any) ([][]any, error) {
	raw, exists := data["batches"]
	if !exists || raw == nil {
		return nil, nil
	}
	if batches, ok := raw.([][]any); ok {
		return batches, nil
	}
	rows, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("batches has type %T, want array", raw)
	}
	batches := make([][]any, 0, len(rows))
	for index, row := range rows {
		if row == nil {
			batches = append(batches, nil)
			continue
		}
		items, ok := row.([]any)
		if !ok {
			return nil, fmt.Errorf("batch %d has type %T, want array", index, row)
		}
		batches = append(batches, items)
	}
	return batches, nil
}

// expansionBatchTask builds one batch's durable task. data is the map node's own
// output, from which the batch carries forward what the body needs but cannot
// derive: batch_size (to turn a position within a batch into a global item
// index) and the whole items array (exposed to the body as $items).
//
// These travel on every batch rather than being read back from the map node's
// stored output because at expansion time that output does not exist yet — the
// map node is still Waiting and only terminalizes once every batch has reported.
// The cost is one copy of the items array per batch, which the design accepts:
// $items is a promised DSL root, and making it lazy is a later optimization.
func expansionBatchTask(lease *TaskLease, childID types.ExecutionID, batchIndex int, items []any, data map[string]any) Task {
	payload := map[string]any{
		"_batch_exec":          true,
		"parent_exec_id":       string(lease.Task.ExecutionID),
		"parent_node":          lease.Task.NodeName,
		"parent_node_idx":      lease.Task.NodeIdx,
		"parent_lease_id":      string(lease.LeaseID),
		"parent_lease_token":   string(lease.LeaseToken),
		"parent_attempt":       lease.Attempt,
		"parent_activation_id": lease.Task.ActivationID,
		"parent_auto_depth":    lease.Task.AutoDepth,
		"child_exec_id":        string(childID),
		"batch_index":          batchIndex,
		"items":                items,
	}
	if size, err := batchPayloadInt(data, "batch_size"); err == nil && size > 0 {
		payload["batch_size"] = size
	}
	// The parent's issue time anchors the batch deadline (batchDeadline). It
	// travels on the task, not read back from node state, so every rebuild of
	// the batch lease -- first issue or response-loss recovery -- derives the
	// same instant instead of granting itself a fresh budget from now.
	if !lease.IssuedAt.IsZero() {
		payload["parent_issued_at"] = lease.IssuedAt.UTC().Format(time.RFC3339Nano)
	}
	// The parent's namespace travels the same way and for the same reason: the
	// batch runs on the far side of a queue boundary whose worker ctx starts
	// from context.Background() (or, on a runner, in another process), so the
	// rebuilt lease is the only carrier left. runBatchBody re-anchors the body
	// ctx off lease.Namespace; without this field that branch is dead and the
	// re-anchor can only fall back to the engine's own namespace, which is not
	// the parent's in a multi-namespace process.
	if lease.Namespace != "" {
		payload["parent_namespace"] = string(lease.Namespace)
	}
	if all, ok := data["items"].([]any); ok {
		payload["all_items"] = all
	}
	return Task{
		ExecutionID: lease.Task.ExecutionID,
		NodeName:    fmt.Sprintf("%s/_batch/%d", lease.Task.NodeName, batchIndex),
		NodeIdx:     lease.Task.NodeIdx,
		Type:        TaskTypeNodeBatch,
		// The parent's activation and depth ride on the task itself, not only in
		// the payload: BuildSubgraphLease hands a runner this task verbatim, and
		// CommitSubgraphResult fences the batch report on lease.Task's
		// activation. Left zero, every report from a parent at activation 1 —
		// any execution started by Invoke — is refused and the map node waits
		// forever.
		ActivationID: lease.Task.ActivationID,
		AutoDepth:    lease.Task.AutoDepth,
		Payload:      &types.SignalPayload{Data: payload},
	}
}

func expansionOutboxID(lease *TaskLease, batchIndex int) string {
	return fmt.Sprintf("expand/%s/%s/%s/%d", lease.Task.ExecutionID, lease.Task.NodeName, lease.LeaseID, batchIndex)
}

func expansionChildID(lease *TaskLease, batchIndex int) types.ExecutionID {
	return types.ExecutionID(fmt.Sprintf("%s/sub/%s/%s/%d", lease.Task.ExecutionID, lease.Task.NodeName, lease.LeaseID, batchIndex))
}

// ExecuteBatch runs one batch of a loop/split expansion in process: it executes
// the body sub-graph once per item and reports the batch through the expansion
// barrier. Its parent lease fence makes delayed or duplicate old batches
// harmless after recovery has issued a newer parent lease.
//
// Deployments that route batches to a runner never reach this path (see
// WithRemoteBatchExecution); the runner's own body runtime does the same work
// and reports through CommitSubgraphResult.
func (e *Engine) ExecuteBatch(ctx context.Context, t *Task) (err error) {
	lease, childExecID, items, err := expansionBatchLease(t)
	if err != nil {
		return err
	}
	// One xflow.map.batch span per BATCH, never one per item. A map over N
	// items is N sub-executions, so a per-item span would multiply the span
	// count by exactly the fan-out the batch exists to bound. item_count is
	// this batch's width; batch_count is the expansion's total, recovered from
	// the payload that stamped it (all_items/batch_size); batch_index is this
	// batch's position in that total. The three say where a batch sits in the
	// whole map without reading an item.
	//
	// The span is opened on the task's ctx after the same carrier re-anchor as
	// every other engine span: a batch is delivered by the outbox dispatcher on
	// a background context, and without the submission carrier this half of the
	// map would be a detached root.
	allItems, batchSize := mapBatchingContext(t, len(items))
	batchCount := 1
	if batchSize > 0 && len(allItems) > 0 {
		batchCount = (len(allItems) + batchSize - 1) / batchSize
	}
	// batch_index is parsed before the span so the span can carry it: it is what
	// pairs a batch span with the xflow.map.body span that ran the same batch. A
	// malformed payload still opens the span (batch_index 0) and records the
	// error through the deferred RecordError below.
	batchIndex, batchIndexErr := batchIndexOf(t)
	ctx, span := e.startExecutionSpan(ctx, lease.Task.ExecutionID, "xflow.map.batch",
		"node_name", lease.Task.NodeName,
		"item_count", len(items),
		"batch_count", batchCount,
		"batch_index", batchIndex,
	)
	defer span.End()
	defer func() {
		if err != nil {
			span.RecordError(err)
		}
	}()
	// Everything in this function runs on the TASK's ctx. Its namespace is
	// the one the execution's records live under — the same namespace every
	// other task path addresses them with. The batch lease's own namespace
	// (the tenant the BODY resolves supplies and packages for) is deliberately
	// NOT applied to it: the two can legitimately differ — a cluster engine
	// whose SDK namespace differs from the namespace its executions are
	// submitted under — and overriding the state ctx with the lease's would
	// point loadActiveGraph and the lease fences below at a namespace where
	// the execution does not exist, failing the batch as ErrExecutionInactive
	// and stranding the map node. The re-anchor happens only where the body
	// runtime is entered, in runBatchBody.
	if batchIndexErr != nil {
		return batchIndexErr
	}

	// The graph and the map node's own output are loaded BEFORE the body runs:
	// batch_size and the full items array live there, not in the batch payload,
	// and an inactive execution should not run body side effects at all.
	g, active, err := e.loadActiveGraph(ctx, lease.Task.ExecutionID)
	if err != nil {
		return fmt.Errorf("load graph for loop/split parent %q: %w", lease.Task.ExecutionID, err)
	}
	if !active {
		return ErrExecutionInactive
	}

	// Check the parent fence BEFORE running the body. CompleteExpandedSubExecution
	// rejects a stale batch afterwards, which was enough while the batch was a
	// pass-through with nothing to undo — now the body has side effects, and a
	// batch from a superseded generation would apply them before being told it no
	// longer counts.
	//
	// This is best-effort, not a claim: there is no atomic "claim this batch"
	// primitive, so a parent reclaimed in the window between this check and the
	// body still gets duplicate side effects. That narrows the window rather than
	// closing it, which is why body nodes with side effects must be idempotent on
	// a business key from $item.
	if stale, err := e.batchLeaseIsStale(ctx, lease); err != nil {
		return err
	} else if stale {
		return nil
	}

	// Stored items are read back in only now, after the checks that make this
	// batch a no-op: an inactive or superseded batch must not cost a store read,
	// nor fail on one. view is t with the array restored; t itself is not
	// modified. When t carries its items inline view is t and nothing is re-read.
	view, err := e.resolveBatchView(ctx, t)
	if err != nil {
		// A permanent read failure (the blob is gone, damaged or not ours) cannot
		// be fixed by running this task again: returning it would send the queue
		// through every retry and then archive the task, with the map node stuck
		// Waiting behind a batch that never reports. Settle the batch as failed
		// instead, so the map node reaches a verdict. Anything not marked
		// permanent keeps the old behaviour and is retried.
		if types.IsPermanent(err) {
			return e.settleUnreadableBatch(ctx, lease, childExecID, t, err)
		}
		return err
	}
	if view != t {
		if _, _, items, err = expansionBatchLease(view); err != nil {
			return err
		}
	}

	result, err := e.runBatchBody(ctx, g, lease, view, batchIndex, items)
	if err != nil {
		return err
	}

	expander, ok := e.state.(LeaseExpander)
	if !ok {
		return ErrAtomicCommitUnsupported
	}
	status := types.ExecutionStatusSuccess
	if _, failed := result[batchErrorKey]; failed {
		status = types.ExecutionStatusFailed
	}
	allDone, accepted, results, err := expander.CompleteExpandedSubExecution(ctx, lease, childExecID, status, result)
	if err != nil {
		return err
	}
	if !accepted || !allDone {
		return nil
	}
	return e.completeLoopSplit(ctx, lease, g, results, t)
}

// batchLeaseIsStale reports whether the parent generation this batch belongs to
// has already been superseded — the same condition CompleteExpandedSubExecution
// enforces authoritatively, checked early so the body does not run for a batch
// whose result will be discarded.
func (e *Engine) batchLeaseIsStale(ctx context.Context, lease *TaskLease) (bool, error) {
	node, err := e.state.GetNode(ctx, lease.Task.ExecutionID, lease.Task.NodeName)
	if err != nil {
		return false, fmt.Errorf("read loop/split parent %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	if node == nil {
		return true, nil
	}
	return node.Status != types.NodeStatusWaiting ||
		node.LeaseID != lease.LeaseID ||
		node.LeaseToken != lease.LeaseToken ||
		node.Attempt != lease.Attempt ||
		node.ActivationID != lease.Task.ActivationID, nil
}

// runBatchBody executes the body once per item and folds the outcomes into the
// batch result the expansion barrier stores.
//
// A batch whose items all failed is itself a failed batch. A batch with SOME
// failed items under continue_on_error is a successful batch carrying
// {_error, _index} placeholders: the map node stays successful and downstream
// filters them out, which is the whole point of the setting.
func (e *Engine) runBatchBody(ctx context.Context, g *graph.Graph, lease *TaskLease, t *Task, batchIndex int, items []any) (map[string]any, error) {
	if e.batchBodyExecutor == nil {
		return nil, batchBodyError(lease.Task.NodeName, batchIndex, ErrNoBatchBodyExecutor)
	}
	if lease.Task.NodeIdx < 0 || lease.Task.NodeIdx >= g.NodeCount() {
		return nil, batchBodyError(lease.Task.NodeName, batchIndex,
			fmt.Errorf("parent node index %d is out of range", lease.Task.NodeIdx))
	}
	meta := g.NodeAt(lease.Task.NodeIdx)
	body := g.BodyAt(lease.Task.NodeIdx)
	if body == nil {
		// Unreachable by construction: a batch exists only because this node
		// expanded, and expandsIntoSubExecutions expands only what has a body.
		// Kept as an assertion rather than a nil dereference two lines down.
		return nil, batchBodyError(lease.Task.NodeName, batchIndex,
			fmt.Errorf("node %q expanded into batches without a projected body", meta.Name))
	}

	allItems, batchSize := mapBatchingContext(t, len(items))
	continueOnError := mapContinueOnError(meta)
	// The outer submission's Runtime.Vars are the half of $vars that does not
	// travel inside the projected body package (Context.Vars does), and its trace
	// identity is what keeps the body's sub-execution on the outer trace. Read
	// from the execution snapshot -- the same source buildInput uses for a
	// regular node -- because a batch task carries no input of its own.
	submission, err := e.executionSubmissionContext(ctx, lease.Task.ExecutionID)
	if err != nil {
		return nil, batchBodyError(lease.Task.NodeName, batchIndex, err)
	}
	execDeadline, err := e.executionDeadline(ctx, lease.Task.ExecutionID, g)
	if err != nil {
		return nil, batchBodyError(lease.Task.NodeName, batchIndex, err)
	}
	// Snapshotted here, at scheduling time, for the reason in the method's doc.
	outerNodes, err := e.bodyOuterNodesSnapshot(ctx, lease.Task.ExecutionID, g, lease.Task.NodeIdx)
	if err != nil {
		return nil, batchBodyError(lease.Task.NodeName, batchIndex, err)
	}
	// Seeded here, immediately around the body run, so the collector's lifetime
	// is exactly one batch: the same ctx goes into the body and the same
	// collector is read out below.
	ctx, uses := types.WithArtifactUseCollector(ctx)
	// Re-anchor the batch's namespace onto the ctx the body runtime receives —
	// and ONLY onto that one. It was already lost once: this task came off a
	// queue whose worker starts from context.Background(), so the map node's
	// own execution ctx — which did carry the namespace — is not an ancestor
	// of this one. The parent lease carries it as data (stamped when the
	// parent's lease was built, rebuilt from the batch payload); the engine's
	// own namespace is the fallback for a parent that predates the field. The
	// body runtime reads the namespace back off this ctx to seed the inner
	// engine, whose own queue will drop it again — this is the chain of
	// custody, not a convenience. The state reads above keep the task's
	// original ctx, for the reason in ExecuteBatch.
	bodyCtx := ctx
	if lease.Namespace != "" {
		bodyCtx = namespace.WithNamespace(bodyCtx, lease.Namespace)
	} else if e.namespace != "" {
		bodyCtx = namespace.WithNamespace(bodyCtx, e.namespace)
	}
	itemResults, err := e.batchBodyExecutor.ExecuteBatchBody(bodyCtx, BatchBodyRequest{
		ExecutionID:     string(lease.Task.ExecutionID),
		ParentNode:      lease.Task.NodeName,
		Body:            body.Package,
		BodyHash:        body.Hash,
		BatchIndex:      batchIndex,
		BatchSize:       batchSize,
		Items:           items,
		AllItems:        allItems,
		ContinueOnError: continueOnError,
		BodyConcurrency: mapBodyConcurrency(meta, g),
		Runtime:         submission.Runtime,
		OuterNodes:      outerNodes,
		TraceID:         submission.TraceID,
		SpanID:          submission.SpanID,
		// The same bound BuildSubgraphLease ships to a runner, so an in-process
		// body cannot outlive the map node either.
		Deadline: e.batchLeaseDeadline(t, meta, execDeadline),
	})
	if err != nil {
		// The body could not be RUN — compile failure, missing handler, backend
		// construction. Distinct from a body that ran and failed, and the
		// distinction is why this is a returned error: it is a system fault, so
		// the task's normal error path decides whether a retry is worth trying.
		return nil, batchBodyError(lease.Task.NodeName, batchIndex, err)
	}

	e.observeItemFailures(g.Name(), lease.Task.NodeName, itemResults)
	result, failure := BatchResultForCommit(itemResults, continueOnError, uses.Uses())
	if failure != nil {
		result[batchErrorKey] = failure.Error()
	}
	return result, nil
}

// observeItemFailures reports this batch's failed-item count.
//
// It fires for a partially-failed batch as well as a wholly-failed one — the
// partial case is the one that needs it, because that batch commits as a success
// and the execution reports Success. A wholly-failed batch is already visible
// through the map node's own failure.
func (e *Engine) observeItemFailures(workflow, nodeName string, results []BatchItemResult) {
	if e.itemFailureObserver == nil {
		return
	}
	failed := 0
	for _, r := range results {
		if r.Err != nil {
			failed++
		}
	}
	if failed == 0 {
		return
	}
	e.itemFailureObserver.ObserveItemFailures(ObservedItemFailures{
		Workflow: workflow,
		NodeName: nodeName,
		Failed:   failed,
		Total:    len(results),
	})
}

// mapBatchingContext recovers the two things a body needs that its own items
// slice does not carry: the map node's whole items array (exposed as $items) and
// its batch_size (needed to turn a position within a batch into a global index).
//
// Both are read from the batch task's payload, where expansion stamped them.
// They cannot be read back from the map node's stored output: at the time a batch
// runs, the map node is still Waiting and has no output — it terminalizes only
// once every batch has reported.
//
// A payload missing them degrades rather than fails the batch: batch_size falls
// back to this batch's own length, which is exactly right for a single-batch
// expansion and merely makes $index batch-relative otherwise. Failing work that
// would otherwise succeed is the worse trade.
func mapBatchingContext(t *Task, batchLen int) ([]any, int) {
	if t == nil || t.Payload == nil || t.Payload.Data == nil {
		return nil, batchLen
	}
	data := t.Payload.Data
	allItems, _ := data["all_items"].([]any)
	batchSize, err := batchPayloadInt(data, "batch_size")
	if err != nil || batchSize <= 0 {
		batchSize = batchLen
	}
	return allItems, batchSize
}

// mapContinueOnError reads the map node's continue_on_error parameter. Only a
// literal true enables it: an unevaluated expression is not a promise that
// failures are tolerable.
func mapContinueOnError(meta graph.NodeMeta) bool {
	if meta.Parameters == nil {
		return false
	}
	enabled, _ := meta.Parameters["continue_on_error"].(bool)
	return enabled
}

// mapBodyConcurrency reads the map node's body_concurrency parameter: how many
// of a batch's items may run at the same time.
//
// Only a literal number counts, for mapContinueOnError's reason -- parameters
// are read here, at scheduling time, where no per-item environment exists to
// evaluate an expression against. int and float64 are both accepted because a
// definition that round-tripped through JSON carries float64 where an SDK caller
// wrote int, and honouring only one of those would make the parameter work from
// Go and silently do nothing from every registered workflow.
//
// Anything else -- absent, a string, a non-positive number -- yields 1, which is
// serial. A non-positive cap is not a cap: reading it as "unbounded" would turn
// one typo into as many concurrent sub-executions as the batch is long.
func mapBodyConcurrency(meta graph.NodeMeta, graphs ...*graph.Graph) int {
	if meta.Parameters == nil {
		return 1
	}
	var value int
	switch raw := meta.Parameters["body_concurrency"].(type) {
	case int:
		value = raw
	case int64:
		value = int(raw)
	case float64:
		value = int(raw)
	default:
		return 1
	}
	if value < 1 {
		return 1
	}
	// Server-enforced ceiling: body_concurrency is a fan-out multiplier, so a
	// DSL value above the ceiling is clamped rather than honoured. The compile
	// pass rejects it for a definition compiled under limits; this branch also
	// covers graphs decoded from an older snapshot.
	if len(graphs) > 0 {
		if limits := graphs[0].Limits(); limits != nil && limits.MaxMapBodyConcurrency > 0 && value > limits.MaxMapBodyConcurrency {
			return limits.MaxMapBodyConcurrency
		}
	}
	return value
}

// batchPayloadInt coerces one of the expansion payload's integer fields. A
// payload that round-tripped through JSON carries float64 where the expansion
// layer wrote int, so every reader has to accept all three.
func batchPayloadInt(data map[string]any, name string) (int, error) {
	switch value := data[name].(type) {
	case int:
		return value, nil
	case int64:
		return int(value), nil
	case float64:
		return int(value), nil
	default:
		return 0, fmt.Errorf("batch task has invalid %s", name)
	}
}

// batchParentIssuedAt reads the parent map node's lease issue time that
// expansionBatchTask stamped on the batch. Zero when absent or unparseable, in
// which case batchDeadline drops the node-timeout half of the bound.
func batchParentIssuedAt(t *Task) time.Time {
	if t == nil || t.Payload == nil || t.Payload.Data == nil {
		return time.Time{}
	}
	raw, _ := t.Payload.Data["parent_issued_at"].(string)
	if raw == "" {
		return time.Time{}
	}
	issuedAt, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}
	}
	return issuedAt
}

// batchDeadline is the absolute instant past which a batch's body must stop:
// the parent map node's timeout measured from the parent lease's ORIGINAL issue
// time, tightened by the engine's outer deadline and by the execution's own
// deadline (settings.timeout; zero when it has none). Zero means unbounded.
//
// Without it a map node's timeout bounded only the node's own handler run; the
// expansion that follows had no bound at all, so a body could outlive the node
// that spawned it. It mirrors BuildTaskLease's ExecutionDeadline arithmetic so
// the batch inherits exactly the budget the parent lease was issued with.
func batchDeadline(parentIssuedAt time.Time, timeout time.Duration, outer, execDeadline time.Time) time.Time {
	var deadline time.Time
	if !parentIssuedAt.IsZero() && timeout > 0 {
		deadline = parentIssuedAt.Add(timeout)
	}
	if !outer.IsZero() && (deadline.IsZero() || outer.Before(deadline)) {
		deadline = outer
	}
	return clampToExecutionDeadline(execDeadline, deadline)
}

// batchLeaseDeadline is batchDeadline for one batch task of the map node meta,
// given the stored execution deadline. It is the single statement of which bound
// a batch is issued with, so that the runner's cut-off (BuildSubgraphLease), the
// in-process body (runBatchBody) and the verdict on a timed-out batch
// (completeLoopSplit) cannot disagree about it.
func (e *Engine) batchLeaseDeadline(t *Task, meta graph.NodeMeta, execDeadline time.Time) time.Time {
	return batchDeadline(batchParentIssuedAt(t), e.resolveNodeTimeout(meta.Timeout), e.outerDeadline, execDeadline)
}

func expansionBatchLease(t *Task) (*TaskLease, types.ExecutionID, []any, error) {
	if t == nil || t.Payload == nil || t.Payload.Data == nil {
		return nil, "", nil, fmt.Errorf("batch task missing payload")
	}
	data := t.Payload.Data
	stringField := func(name string) (string, error) {
		value, ok := data[name].(string)
		if !ok || value == "" {
			return "", fmt.Errorf("batch task has invalid %s", name)
		}
		return value, nil
	}
	intField := func(name string) (int, error) { return batchPayloadInt(data, name) }

	parentExecID, err := stringField("parent_exec_id")
	if err != nil {
		return nil, "", nil, err
	}
	parentNode, err := stringField("parent_node")
	if err != nil {
		return nil, "", nil, err
	}
	childID, err := stringField("child_exec_id")
	if err != nil {
		return nil, "", nil, err
	}
	leaseID, err := stringField("parent_lease_id")
	if err != nil {
		return nil, "", nil, err
	}
	leaseToken, err := stringField("parent_lease_token")
	if err != nil {
		return nil, "", nil, err
	}
	nodeIdx, err := intField("parent_node_idx")
	if err != nil {
		return nil, "", nil, err
	}
	attempt, err := intField("parent_attempt")
	if err != nil {
		return nil, "", nil, err
	}
	activationID, err := intField("parent_activation_id")
	if err != nil {
		return nil, "", nil, err
	}
	autoDepth, err := intField("parent_auto_depth")
	if err != nil {
		return nil, "", nil, err
	}
	// Optional on purpose: a batch task queued before parent_namespace existed
	// has no field, and an empty value means "unstamped" everywhere Namespace
	// is read — runBatchBody then falls back to the engine's own namespace,
	// exactly as it did when this field did not exist.
	parentNamespace, _ := data["parent_namespace"].(string)
	items, _ := data["items"].([]any)
	return &TaskLease{
		LeaseID:    LeaseID(leaseID),
		LeaseToken: LeaseToken(leaseToken),
		Attempt:    attempt,
		Namespace:  namespace.Namespace(parentNamespace),
		Task: Task{
			ExecutionID:  types.ExecutionID(parentExecID),
			NodeName:     parentNode,
			NodeIdx:      nodeIdx,
			Type:         TaskTypeNodeBatch,
			ActivationID: activationID,
			AutoDepth:    autoDepth,
		},
	}, types.ExecutionID(childID), items, nil
}

// batchErrorKey marks a batch result as a failure. It travels inside the batch's
// own result map because that map is the only thing CompleteExpandedSubExecution
// hands back at the all-done barrier: the batch that reports last is usually not
// the batch that failed, so the verdict cannot be derived from the final
// commit's own TaskResult.
const batchErrorKey = "_error"

// batchTimeoutKey marks a batch result in which an item ran out of time. It
// travels the same way batchErrorKey does, for the same reason: completeLoopSplit
// sees only the per-batch result maps, so a verdict that must outlive the commit
// that produced it has to ride inside the map. It is written by
// BatchResultForCommit at the top level of the result, never inside items, so
// the guest body cannot forge it.
//
// A runner that predates it never sends it, and its batches fail through
// failLoopSplit as they always did.
const batchTimeoutKey = "_timeout"

// anyBatchTimedOut reports whether any batch result carries batchTimeoutKey.
func anyBatchTimedOut(results []map[string]any) bool {
	for _, result := range results {
		if timedOut, _ := result[batchTimeoutKey].(bool); timedOut {
			return true
		}
	}
	return false
}

// failedBatchErrors collects the error messages stamped on failed batches, in
// batch order. Empty means every batch succeeded.
func failedBatchErrors(results []map[string]any) []string {
	var msgs []string
	for _, result := range results {
		if result == nil {
			continue
		}
		if msg, ok := result[batchErrorKey].(string); ok {
			msgs = append(msgs, msg)
		}
	}
	return msgs
}

// flattenBatchResults turns the barrier's per-BATCH results into the per-ITEM
// array downstream sees. The barrier hands back one entry per batch, in batch
// order, each carrying its own items array — so concatenating them in order
// yields the items in their original order.
//
// This is what keeps batch_size invisible to semantics: count is the item count,
// so raising batch_size changes how many sub-executions ran and nothing about
// the array downstream reads. A failed item keeps its slot as {_error, _index},
// which is what makes count equal the input length even when items failed.
func flattenBatchResults(results []map[string]any) []any {
	flat := make([]any, 0, len(results))
	for _, batch := range results {
		if batch == nil {
			continue
		}
		items, ok := batch["items"].([]any)
		if !ok {
			// A batch that reports no items array at all — a failed batch whose
			// body never produced one. Keep the batch result itself so the
			// failure is visible rather than silently dropping a slot.
			flat = append(flat, batch)
			continue
		}
		flat = append(flat, items...)
	}
	return flat
}

// mergeBatchArtifacts unions the per-batch artifact attestations into the one
// list the map node reports.
//
// It is the artifact analogue of flattenBatchResults, and it exists for the
// same reason: batch_size must stay invisible to semantics. The same items
// split across two batches produce two lists; the map node must report the same
// set either way, so the merge deduplicates. Two batches legitimately disagree
// when an artifact was hot-swapped mid-execution — both digests then appear,
// which is the honest answer.
func mergeBatchArtifacts(results []map[string]any) []types.ArtifactUse {
	seen := make(map[types.ArtifactUse]struct{})
	for _, batch := range results {
		if batch == nil {
			continue
		}
		for _, u := range types.ArtifactUsesFromData(batch["artifacts"]) {
			seen[u] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]types.ArtifactUse, 0, len(seen))
	for u := range seen {
		out = append(out, u)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		return out[i].Digest < out[j].Digest
	})
	return out
}

// timedOutBatchDeadline is the bound the timed-out batches were cut off at,
// rebuilt on the server from the graph, the stored execution deadline and the
// batch task the commit arrived on. batch is the task of any one batch: they all
// carry the parent's issue time, so they all share one bound, whichever batch
// happened to report last. The marker that says a batch timed out rides in the
// batch's result and a runner can write it; the bound it is judged against does
// not, which is why it is not read from the result. Without a batch task (an
// expansion with no batches has nothing that could have timed out) the bound is
// unknown and the guard stays exact.
func (e *Engine) timedOutBatchDeadline(ctx context.Context, lease *TaskLease, g *graph.Graph, batch *Task) (time.Time, error) {
	nodeIdx := lease.Task.NodeIdx
	if batch == nil || nodeIdx < 0 || nodeIdx >= g.NodeCount() {
		return time.Time{}, nil
	}
	execDeadline, err := e.executionDeadline(ctx, lease.Task.ExecutionID, g)
	if err != nil {
		return time.Time{}, err
	}
	return e.batchLeaseDeadline(batch, g.NodeAt(nodeIdx), execDeadline), nil
}

// completeLoopSplit terminalizes a fully completed child generation through
// the same token-fenced commit path as other node results. In an acyclic graph
// that also writes the durable downstream advance intent.
//
// A generation with any failed batch is a failed map node: its results array has
// a hole where that batch's items should be, and committing success would fire
// downstream on silently incomplete data. The map node's own OnError decides
// what a failure means, exactly as it does for a node that failed directly.
func (e *Engine) completeLoopSplit(ctx context.Context, lease *TaskLease, g *graph.Graph, results []map[string]any, batch *Task) error {
	// A batch whose body ran out of time at the execution's own deadline is the
	// execution's timeout, not a map failure on_error may route around: stop would
	// fail the execution, continue and error_output would keep it running past its
	// budget. Judged on the batches' marker, not their text. NotDue (the batch's
	// own budget ran out first) falls through to the failure handling below.
	if anyBatchTimedOut(results) {
		cutoff, err := e.timedOutBatchDeadline(ctx, lease, g, batch)
		if err != nil {
			return err
		}
		if handled, err := e.expireIfLeaseTimeoutReached(ctx, lease.Task.ExecutionID, g, time.Now(), cutoff); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	flat := flattenBatchResults(results)
	output := map[string]any{
		"results": flat,
		"count":   len(flat),
	}
	// Sibling of results, for the reason in batchResultData: a guest's value can
	// only reach results[i], so this key is one only the host can write.
	if list := types.ArtifactUsesAsData(mergeBatchArtifacts(results)); list != nil {
		output["artifacts"] = list
	}
	if failures := failedBatchErrors(results); len(failures) > 0 {
		return e.failLoopSplit(ctx, lease, g, output, failures, len(results))
	}
	outcome, err := e.commitLegacyNode(ctx, lease, privateOutputForTask(g, &lease.Task), types.NodeStatusSuccess, output, "main", "", false)
	if outcome == CommitOutcomeStaleToken || outcome == CommitOutcomeDuplicateTerminal || outcome == CommitOutcomeExecutionInactive {
		return nil
	}
	if err != nil {
		return fmt.Errorf("finalize loop/split node %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	return nil
}

// failLoopSplit terminalizes a map node whose generation contained a failed
// batch. It routes through ApplyOnError so "stop" aborts the execution while
// error_output/main_output/continue keep it running with the error attached,
// matching what any other failing node in the graph does.
//
// It deliberately does not retry. tryRetryWithAttempt would re-run the map node
// itself, re-expanding every batch — including the ones that already succeeded
// and already had their side effects. Retrying a partially applied expansion is
// a decision for the workflow author, not a default.
func (e *Engine) failLoopSplit(ctx context.Context, lease *TaskLease, g *graph.Graph, output map[string]any, failures []string, batchCount int) error {
	cause := fmt.Errorf("%d of %d batches failed: %s", len(failures), batchCount, strings.Join(failures, "; "))
	if lease.Task.NodeIdx < 0 || lease.Task.NodeIdx >= g.NodeCount() {
		return fmt.Errorf("finalize failed loop/split node %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, cause)
	}
	meta := g.NodeAt(lease.Task.NodeIdx)
	// ApplyOnError's non-fatal strategies copy output.Data before merging the
	// error in, so the results array survives: a downstream error branch can
	// still see which batches did produce items.
	decision := ApplyOnError(meta.OnError, cause, nil, &types.Output{Data: output})
	outcome, err := e.commitLegacyNodeWithClassification(ctx, lease, privateOutputForTask(g, &lease.Task), decision.NodeStatus, decision.Output,
		decision.RoutePort, decision.ErrorMessage, decision.ExecFatal,
		buildEffectiveClassification(cause, nil, false))
	if outcome == CommitOutcomeStaleToken || outcome == CommitOutcomeDuplicateTerminal || outcome == CommitOutcomeExecutionInactive {
		return nil
	}
	if err != nil {
		return fmt.Errorf("finalize failed loop/split node %q/%q: %w", lease.Task.ExecutionID, lease.Task.NodeName, err)
	}
	return nil
}

// batchExecutionContext is the slice of an execution's snapshot a batch task
// cannot read for itself. A batch is dispatched from the parent's expansion
// rather than from a submission, so everything a submission would have carried
// has to be re-read from the snapshot here and forwarded on the body request.
type batchExecutionContext struct {
	// Runtime is the submission's runtime, the half of $vars that does not
	// travel inside the projected body package (Context.Vars does).
	Runtime *types.Runtime
	// TraceID and SpanID keep the body's sub-execution on the outer trace. The
	// sub-execution is submitted fresh, so without them its snapshot has no
	// trace identity at all and every span the body emits is detached.
	TraceID string
	SpanID  string
}

// executionSubmissionContext reads the submission-scoped values a body needs
// from the parent execution's snapshot.
//
// A missing snapshot is not an error here: the caller has already established
// the execution is active via loadActiveGraph, and an execution that finished in
// the window between simply has nothing left to forward.
func (e *Engine) executionSubmissionContext(ctx context.Context, id types.ExecutionID) (batchExecutionContext, error) {
	snap, err := e.state.GetExecution(ctx, id)
	if err != nil {
		return batchExecutionContext{}, fmt.Errorf("get execution %q: %w", id, err)
	}
	if snap == nil {
		return batchExecutionContext{}, nil
	}
	return batchExecutionContext{
		Runtime: cloneRuntime(snap.Runtime),
		TraceID: snap.TraceID,
		SpanID:  snap.SpanID,
	}, nil
}

// bodyOuterNodesSnapshot reads the outputs of the outer-graph nodes a map node's
// body references through $nodes, so the body's members can be handed them.
//
// It is taken ONCE, here, when the batch is scheduled -- not per item and not
// re-read inside the sub-execution. The spec's semantics are a snapshot as of
// entering the map node: every item of every batch sees the same values, and an
// outer node that somehow changed mid-loop cannot make two items disagree.
//
// A miss is not an error. GetOutput returns (nil, nil) for a node that has not
// run, and validateBodyOuterRefs has already rejected the references that could
// never run (downstream, unrelated branch); what remains is a conditional
// ancestor a branch may legitimately have skipped, which the spec's ?? guard is
// meant to absorb. The typed-nil map that lands in the result is the same shape
// prefetchNodesRefs stores for the same case.
//
// A read FAILURE is an error, and it carries the execution ID, the map node, and
// the referenced node name -- never the output. An upstream node's output is
// routinely an HTTP response body carrying credentials, so it must not reach a
// log line or a wrapped error.
func (e *Engine) bodyOuterNodesSnapshot(ctx context.Context, id types.ExecutionID, g *graph.Graph, nodeIdx int) (map[string]any, error) {
	refs := g.BodyOuterRefsFor(nodeIdx)
	if len(refs) == 0 {
		return nil, nil
	}
	nodes := make(map[string]any, len(refs))
	for _, ref := range refs {
		if _, done := nodes[ref.Node]; done {
			continue
		}
		data, err := e.state.GetOutput(ctx, id, ref.Node)
		if err != nil {
			return nil, fmt.Errorf("get body $nodes output %q/%q referenced by body of %q: %w",
				id, ref.Node, g.NodeName(nodeIdx), err)
		}
		nodes[ref.Node] = StripNodeState(data)
	}
	return nodes, nil
}
