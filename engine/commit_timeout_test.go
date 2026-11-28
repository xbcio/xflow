package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

// TestCommitTaskTimeoutRespectsOnErrorContinue: a node with on_error "continue"
// terminated by the SERVER must get the same outcome as one terminated by the
// runner -- Continued, not a fatal Failed. This is the split CommitTaskFailure
// would have introduced.
func TestCommitTaskTimeoutRespectsOnErrorContinue(t *testing.T) {
	def := &types.WorkflowDef{
		Name: "timeout-onerror",
		Nodes: []types.NodeDef{
			{Name: "start", Type: "test.echo", OnError: "continue"},
			{Name: "next", Type: "test.echo"},
		},
		Connections: types.Connections{
			"start": {"main": {Targets: []types.Connection{{Node: "next", Input: "main"}}}},
		},
	}
	g, err := graph.Compile(def)
	if err != nil {
		t.Fatal(err)
	}

	state := newFakeState()
	queue := &fakeQueue{}
	eng := New(state, queue)
	ctx := context.Background()

	id, err := eng.Submit(ctx, g, nil)
	if err != nil {
		t.Fatal(err)
	}
	state.InitInDegrees(id, g)

	tasks := queue.Drain()
	if len(tasks) != 1 || tasks[0].NodeName != "start" {
		t.Fatalf("expected start task, got %v", taskNames(tasks))
	}

	lease, err := eng.BuildTaskLease(ctx, tasks[0])
	if err != nil {
		t.Fatal(err)
	}

	cause := types.NewPermanentError("node.timeout", "node execution exceeded its deadline")
	err = eng.CommitTaskTimeout(ctx, lease, cause)
	if err != nil {
		t.Fatalf("CommitTaskTimeout() error = %v", err)
	}

	// The node should be Continued (on_error: continue), NOT Failed.
	node, _ := state.GetNode(ctx, id, "start")
	if node == nil {
		t.Fatal("node snapshot is nil after CommitTaskTimeout")
	}
	if node.Status != types.NodeStatusContinued {
		t.Fatalf("node status = %q, want %q (on_error: continue must produce Continued, not Failed)",
			node.Status, types.NodeStatusContinued)
	}

	// The execution must still be running (non-fatal), and downstream must
	// have been scheduled.
	exec, _ := state.GetExecution(ctx, id)
	if exec.Status != types.ExecutionStatusRunning {
		t.Fatalf("execution status = %q, want Running (on_error: continue is non-fatal)", exec.Status)
	}
}

// TestCommitTaskTimeoutOnCyclicGraphAppliesOnError is the allow_cycles half of
// the same guarantee: a cyclic node terminated by the SERVER must obey its
// on_error policy rather than being forced into an unconditional fatal commit.
func TestCommitTaskTimeoutOnCyclicGraphAppliesOnError(t *testing.T) {
	cases := []struct {
		name       string
		onError    string
		wantStatus types.NodeStatus
		wantPort   string
	}{
		{name: "continue", onError: "continue", wantStatus: types.NodeStatusContinued, wantPort: "main"},
		{name: "error_output", onError: "error_output", wantStatus: types.NodeStatusSuccess, wantPort: "error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			def := &types.WorkflowDef{
				Name:    "cyclic-timeout-onerror-" + tc.name,
				Options: &types.WorkflowOptions{AllowCycles: true, MaxAutoDepth: 4},
				Nodes: []types.NodeDef{
					{Name: "start", Type: "xflow.start", OnError: tc.onError},
					{Name: "next", Type: "test.echo"},
					{Name: "fallback", Type: "test.echo"},
				},
				Connections: types.Connections{
					"start": {"main": {Targets: []types.Connection{{Node: "next", Input: "main"}}},
						"error": {Targets: []types.Connection{{Node: "fallback", Input: "main"}}}},
					"next": {"main": {Targets: []types.Connection{{Node: "next", Input: "main"}}}},
				},
			}
			g, err := graph.Compile(def)
			if err != nil {
				t.Fatal(err)
			}

			state := newFakeState()
			queue := &fakeQueue{}
			eng := New(state, queue)
			ctx := context.Background()

			id, err := eng.Submit(ctx, g, nil)
			if err != nil {
				t.Fatal(err)
			}
			state.InitInDegrees(id, g)

			tasks := queue.Drain()
			if len(tasks) != 1 || tasks[0].NodeName != "start" {
				t.Fatalf("expected start task, got %v", taskNames(tasks))
			}
			if tasks[0].ActivationID == 0 {
				t.Fatal("cyclic start task carries no activation id")
			}
			lease, err := eng.BuildTaskLease(ctx, tasks[0])
			if err != nil {
				t.Fatal(err)
			}

			cause := types.NewPermanentError(types.NodeTimeoutErrorCode, "node execution exceeded its deadline")
			if err := eng.CommitTaskTimeout(ctx, lease, cause); err != nil {
				t.Fatalf("CommitTaskTimeout() error = %v", err)
			}

			node, err := state.GetNode(ctx, id, "start")
			if err != nil || node == nil {
				t.Fatalf("GetNode(start) = %v, %v", node, err)
			}
			if node.Status != tc.wantStatus {
				t.Fatalf("node status = %q, want %q (on_error: %s must be applied on a cyclic graph)",
					node.Status, tc.wantStatus, tc.onError)
			}
			if node.Port != tc.wantPort {
				t.Fatalf("node port = %q, want %q", node.Port, tc.wantPort)
			}
			exec, _ := state.GetExecution(ctx, id)
			if exec.Status != types.ExecutionStatusRunning {
				t.Fatalf("execution status = %q, want Running (on_error: %s is non-fatal)", exec.Status, tc.onError)
			}
		})
	}
}

// TestCommitTaskTimeoutDoesNotRetry: a node with Retry{MaxAttempts:3}
// terminated by timeout must not be re-enqueued. Permanent short-circuits it.
func TestCommitTaskTimeoutDoesNotRetry(t *testing.T) {
	def := &types.WorkflowDef{
		Name: "timeout-noretry",
		Nodes: []types.NodeDef{
			{Name: "start", Type: "test.echo", Retry: &types.RetrySettings{MaxAttempts: 3, InitialInterval: 1000}},
		},
	}
	g, err := graph.Compile(def)
	if err != nil {
		t.Fatal(err)
	}

	state := newFakeState()
	queue := &fakeQueue{}
	eng := New(state, queue)
	ctx := context.Background()

	id, err := eng.Submit(ctx, g, nil)
	if err != nil {
		t.Fatal(err)
	}
	state.InitInDegrees(id, g)

	tasks := queue.Drain()
	if len(tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(tasks))
	}
	lease, err := eng.BuildTaskLease(ctx, tasks[0])
	if err != nil {
		t.Fatal(err)
	}

	cause := types.NewPermanentError("node.timeout", "node execution exceeded its deadline")
	err = eng.CommitTaskTimeout(ctx, lease, cause)
	if err != nil {
		t.Fatalf("CommitTaskTimeout() error = %v", err)
	}

	// A permanent error must not be retried, even when retry is configured.
	node, _ := state.GetNode(ctx, id, "start")
	if node == nil {
		t.Fatal("node snapshot is nil")
	}
	if node.Status == types.NodeStatusPending || node.Status == types.NodeStatusRunning {
		t.Fatalf("node status = %q, expected terminal (permanent should skip retry)", node.Status)
	}

	// The queue must not have received a retry task.
	retryTasks := queue.Drain()
	for _, rt := range retryTasks {
		if rt.NodeName == "start" && rt.Type == TaskTypeNodeExec {
			t.Fatalf("found retry task for start node, but permanent timeout must not retry")
		}
	}
}

// TestCommitTaskTimeoutIsIdempotent: committing twice with the same lease token
// is not an error (the runner's report and the server's backstop can race).
func TestCommitTaskTimeoutIsIdempotent(t *testing.T) {
	def := &types.WorkflowDef{
		Name: "timeout-idempotent",
		Nodes: []types.NodeDef{
			{Name: "start", Type: "test.echo"},
		},
	}
	g, err := graph.Compile(def)
	if err != nil {
		t.Fatal(err)
	}

	state := newFakeState()
	queue := &fakeQueue{}
	eng := New(state, queue)
	ctx := context.Background()

	id, err := eng.Submit(ctx, g, nil)
	if err != nil {
		t.Fatal(err)
	}
	state.InitInDegrees(id, g)

	tasks := queue.Drain()
	lease, err := eng.BuildTaskLease(ctx, tasks[0])
	if err != nil {
		t.Fatal(err)
	}

	cause := types.NewPermanentError("node.timeout", "node execution exceeded its deadline")
	// First commit should succeed.
	if err := eng.CommitTaskTimeout(ctx, lease, cause); err != nil {
		t.Fatalf("first CommitTaskTimeout() error = %v", err)
	}

	// Second commit with the same lease: should NOT return an error.
	// The race between runner and server is expected; the loser is not an alarm.
	err = eng.CommitTaskTimeout(ctx, lease, cause)
	if err != nil {
		t.Fatalf("second CommitTaskTimeout() error = %v, want nil (idempotent)", err)
	}

	// Node must still be in terminal state.
	node, _ := state.GetNode(ctx, id, "start")
	if node == nil || !types.IsTerminalNodeStatus(node.Status) {
		t.Fatalf("node not terminal after double commit: %+v", node)
	}
}

// TestCommitTaskTimeoutNilCausePinsNodeTimeoutCode: a nil cause makes
// CommitTaskTimeout build its own permanent timeout error. The engine renders
// that error to text for the node snapshot, so the structured Code survives
// only on the commit's runtime-evidence receipt (EffectiveClassification.Code).
// Both are asserted against the literal wire value rather than
// types.NodeTimeoutErrorCode, so this test pins the production string
// independently of the constant: the execution-level timeout split recognises
// a node timeout by this code.
func TestCommitTaskTimeoutNilCausePinsNodeTimeoutCode(t *testing.T) {
	buf := NewRuntimeEvidenceBuffer(8)
	eng, queue := newTestEngineWithBuffer(t, buf)
	lease := buildAcceptedLeaseForTest(t, eng, queue, "start")
	ctx := context.Background()

	if err := eng.CommitTaskTimeout(ctx, lease, nil); err != nil {
		t.Fatalf("CommitTaskTimeout(nil cause) error = %v", err)
	}

	var receipt *RuntimeEvidenceEvent
drain:
	for {
		select {
		case ev := <-buf.Events():
			if ev.Type == RuntimeEvidenceCommit {
				ev := ev
				receipt = &ev
			}
		default:
			break drain
		}
	}
	if receipt == nil {
		t.Fatal("no commit receipt published for the nil-cause timeout commit")
	}
	if receipt.ErrorCode != "node.timeout" {
		t.Fatalf("commit receipt ErrorCode = %q, want %q", receipt.ErrorCode, "node.timeout")
	}
	if receipt.Permanent == nil || !*receipt.Permanent {
		t.Fatalf("commit receipt Permanent = %v, want true (a timeout must not be retried)", receipt.Permanent)
	}

	node, err := eng.state.GetNode(ctx, lease.Task.ExecutionID, "start")
	if err != nil || node == nil {
		t.Fatalf("GetNode() = %v, %v", node, err)
	}
	if want := "node.timeout: node execution exceeded its deadline"; node.Error != want {
		t.Fatalf("node snapshot Error = %q, want %q", node.Error, want)
	}
}

// TestCommitTaskTimeoutRejectsGroupLease: CommitTaskTimeout is a node-only
// commit path (g.NodeAt(t.NodeIdx) → commitAcyclicNodeError). A group unit
// leases through its own state (group:<unitIdx>:status/meta), not through the
// entry node's — sending it down the node path fences against a node that
// never entered "running" and returns a misleading stale-token error. The
// guard refuses group leases explicitly so the backstop cannot strand a group
// unit on the node path.
//
// This guard is defense in depth. Today no group lease carries
// ExecutionDeadline (BuildGroupLease and RecoverGroupLease never set it), so
// the renewLease backstop cannot reach this method with one — measured: the
// field is set only by BuildTaskLease/RecoverTaskLease (the node paths). The
// guard makes that invariant a deliberate refusal rather than a load-bearing
// accident.
//
// Without the guard, CommitTaskTimeout falls through to the node path and
// returns ErrInvalidLeaseToken (accidental, because the entry node never
// entered running with the group lease's token). The test pins the deliberate
// guard error, not the accidental one, so deleting the guard turns this red.
func TestCommitTaskTimeoutRejectsGroupLease(t *testing.T) {
	eng, g, execID := setupGroupLeaseTest(t)
	ctx := context.Background()

	gm := g.Groups()[0]
	task := &Task{
		ExecutionID:  execID,
		NodeName:     gm.Name,
		NodeIdx:      gm.EntryIdx,
		UnitIdx:      gm.UnitIdx,
		Type:         TaskTypeGroupExec,
		ActivationID: 0,
	}

	lease, _, err := eng.BuildGroupLease(ctx, task)
	if err != nil {
		t.Fatalf("BuildGroupLease: %v", err)
	}

	cause := types.NewPermanentError("node.timeout", "node execution exceeded its deadline")
	err = eng.CommitTaskTimeout(ctx, lease, cause)
	if !errors.Is(err, ErrGroupLeaseNotSupported) {
		t.Fatalf("CommitTaskTimeout() error = %v, want ErrGroupLeaseNotSupported "+
			"(group leases must be refused by the guard, not the accidental stale-token path)", err)
	}

	// The entry node must NOT have been written terminal by a failed commit.
	// A silent no-op commit here is the exact corruption the guard prevents.
	node, _ := eng.state.GetNode(ctx, execID, gm.Name)
	if node != nil && types.IsTerminalNodeStatus(node.Status) {
		t.Fatalf("entry node %q was written terminal by a group-lease CommitTaskTimeout; "+
			"the guard must reject before any state mutation", gm.Name)
	}
}

// TestCommitTaskResultWithOutcomeRejectsGroupLease proves the identical guard
// on CommitTaskResultWithOutcome (the ReportResult commit path): a group lease
// handed to it — e.g. because a gRPC runner dropped GroupResult and reported
// the group's TaskResult as an ordinary node result — is refused with the
// deliberate ErrGroupLeaseNotSupported, not the accidental, misleading
// stale-token error the unguarded node-commit path used to produce.
//
// It also pins the capacity-release side effect: the zero-value outcome this
// guard returns must report ReleasesLeasedCapacity() == false, matching
// CommitGroupResult's own validation-failure returns (e.g. "unknown group
// outcome %q") rather than CommitOutcomeStaleToken's "yes, release" verdict.
// A malformed/misrouted report was never classified; treating it as settled
// would release the runner's capacity for work the server never actually
// committed.
func TestCommitTaskResultWithOutcomeRejectsGroupLease(t *testing.T) {
	eng, g, execID := setupGroupLeaseTest(t)
	ctx := context.Background()

	gm := g.Groups()[0]
	task := &Task{
		ExecutionID:  execID,
		NodeName:     gm.Name,
		NodeIdx:      gm.EntryIdx,
		UnitIdx:      gm.UnitIdx,
		Type:         TaskTypeGroupExec,
		ActivationID: 0,
	}

	lease, _, err := eng.BuildGroupLease(ctx, task)
	if err != nil {
		t.Fatalf("BuildGroupLease: %v", err)
	}

	outcome, err := eng.CommitTaskResultWithOutcome(ctx, lease, TaskResult{})
	if !errors.Is(err, ErrGroupLeaseNotSupported) {
		t.Fatalf("CommitTaskResultWithOutcome() error = %v, want ErrGroupLeaseNotSupported "+
			"(group leases must be refused by the guard, not the accidental stale-token path)", err)
	}
	if outcome.ReleasesLeasedCapacity() {
		t.Fatalf("CommitTaskResultWithOutcome() outcome = %q releases capacity, want it not to "+
			"(an unclassified/misrouted report must not be treated as a settled lease)", outcome)
	}

	// The entry node must NOT have been written terminal by a failed commit.
	node, _ := eng.state.GetNode(ctx, execID, gm.Name)
	if node != nil && types.IsTerminalNodeStatus(node.Status) {
		t.Fatalf("entry node %q was written terminal by a group-lease CommitTaskResultWithOutcome; "+
			"the guard must reject before any state mutation", gm.Name)
	}
}
