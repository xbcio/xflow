package control

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/backend/providers/distributed"
	backendlocal "github.com/xbcio/xflow/backend/providers/local"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/observability/metrics"
	"github.com/xbcio/xflow/types"
)

func TestNewControlPlaneRequiresBackend(t *testing.T) {
	_, err := NewControlPlane(Config{})
	if err == nil {
		t.Fatal("NewControlPlane(Config{}) error = nil, want error for missing Backend")
	}
}

// TestNewControlPlaneRequireRunnerAuthFailsClosed verifies the M3 fail-closed
// switch: with RequireRunnerAuth set, a nil Auth is a hard error rather than a
// silent fallback to the permissive DisabledAuthenticator.
func TestNewControlPlaneRequireRunnerAuthFailsClosed(t *testing.T) {
	_, err := NewControlPlane(Config{Backend: backendlocal.New(), RequireRunnerAuth: true})
	if err == nil {
		t.Fatal("NewControlPlane(RequireRunnerAuth without Auth) error = nil, want fail-closed error")
	}
}

// TestNewControlPlaneRequireRunnerAuthAllowsConfiguredAuth verifies that a
// genuinely configured Auth (not the DisabledAuthenticator{} sentinel)
// satisfies the fail-closed requirement. This fixture used to pass
// DisabledAuthenticator{} here and assert success — that pinned the very
// sentinel bypass this gate exists to close (see
// TestNewControlPlaneRequireRunnerAuthRejectsDisabledSentinel below), so it
// was fixed to use a real Authenticator instead.
func TestNewControlPlaneRequireRunnerAuthAllowsConfiguredAuth(t *testing.T) {
	auth, err := NewStaticTokenAuthenticator("runner-", "test-token", []string{"default"}, []string{"*"})
	if err != nil {
		t.Fatalf("static token authenticator: %v", err)
	}
	cp, err := NewControlPlane(Config{
		Backend:           backendlocal.New(),
		Auth:              auth,
		RequireRunnerAuth: true,
	})
	if err != nil {
		t.Fatalf("NewControlPlane(RequireRunnerAuth with Auth) error = %v, want success", err)
	}
	if cp == nil {
		t.Fatal("NewControlPlane() returned nil control plane")
	}
}

// TestNewControlPlaneRequireRunnerAuthRejectsDisabledSentinel pins M2:
// DisabledAuthenticator{} is a non-nil Authenticator, so a plain
// `cfg.Auth == nil` check cannot tell "explicitly disabled" apart from
// "really configured". Passing the sentinel alongside RequireRunnerAuth must
// still fail closed — RequireRunnerAuth's whole purpose is that production
// cannot silently serve the runner protocol unauthenticated, and the sentinel
// is exactly the shape an embedder would use to (unknowingly) defeat that.
func TestNewControlPlaneRequireRunnerAuthRejectsDisabledSentinel(t *testing.T) {
	_, err := NewControlPlane(Config{
		Backend:           backendlocal.New(),
		Auth:              DisabledAuthenticator{},
		RequireRunnerAuth: true,
	})
	if err == nil {
		t.Fatal("NewControlPlane(RequireRunnerAuth with Auth: DisabledAuthenticator{}) error = nil, want fail-closed error")
	}
}

// TestNewControlPlaneDisabledSentinelWarnsButSucceeds pins M4: without
// RequireRunnerAuth, an explicit DisabledAuthenticator{} takes the same
// "permissive but warned" path as a nil Auth (see
// TestNewControlPlaneNilAuthWarnsButSucceeds below) rather than being
// silently treated as a configured posture.
func TestNewControlPlaneDisabledSentinelWarnsButSucceeds(t *testing.T) {
	var warned bool
	logger := &warnCapturingLogger{onWarn: func() { warned = true }}
	cp, err := NewControlPlane(Config{Backend: backendlocal.New(), Auth: DisabledAuthenticator{}, Logger: logger})
	if err != nil {
		t.Fatalf("NewControlPlane(Auth: DisabledAuthenticator{}) error = %v, want success (backward compatible)", err)
	}
	if cp == nil {
		t.Fatal("NewControlPlane() returned nil control plane")
	}
	if !warned {
		t.Fatal("NewControlPlane(Auth: DisabledAuthenticator{}) did not emit a warning about the permissive authenticator")
	}
}

// TestNewControlPlaneNilAuthWarnsButSucceeds verifies backward compatibility:
// without RequireRunnerAuth, a nil Auth still builds (logging a warning).
func TestNewControlPlaneNilAuthWarnsButSucceeds(t *testing.T) {
	var warned bool
	logger := &warnCapturingLogger{onWarn: func() { warned = true }}
	cp, err := NewControlPlane(Config{Backend: backendlocal.New(), Logger: logger})
	if err != nil {
		t.Fatalf("NewControlPlane(nil Auth) error = %v, want success (backward compatible)", err)
	}
	if cp == nil {
		t.Fatal("NewControlPlane() returned nil control plane")
	}
	if !warned {
		t.Fatal("NewControlPlane(nil Auth) did not emit a warning about the permissive authenticator")
	}
}

// warnCapturingLogger records whether Warn was invoked. It satisfies the
// engine.Logger interface used by the control plane.
type warnCapturingLogger struct {
	onWarn func()
}

func (l *warnCapturingLogger) Debug(string, ...any)  {}
func (l *warnCapturingLogger) Debugf(string, ...any) {}
func (l *warnCapturingLogger) Info(string, ...any)   {}
func (l *warnCapturingLogger) Infof(string, ...any)  {}
func (l *warnCapturingLogger) Warn(string, ...any) {
	if l.onWarn != nil {
		l.onWarn()
	}
}
func (l *warnCapturingLogger) Warnf(string, ...any)  {}
func (l *warnCapturingLogger) Error(string, ...any)  {}
func (l *warnCapturingLogger) Errorf(string, ...any) {}
func (l *warnCapturingLogger) Panic(string, ...any)  {}
func (l *warnCapturingLogger) Panicf(string, ...any) {}

// TestControlPlaneHandlerServesRunnerProtocol verifies that Handler() wires
// the runner-protocol routes. Stage 3 narrowed control.Server.Handler to the
// runner protocol only; workflow/control routes now live in the apiserver
// workflow-control module.
func TestControlPlaneHandlerServesRunnerProtocol(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := cp.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cp.Shutdown(context.Background()) }()

	req := httptest.NewRequest(http.MethodPost, "/v1/runners/register", nil)
	rec := httptest.NewRecorder()
	cp.Handler().ServeHTTP(rec, req)

	// Empty body -> 400 (invalid JSON), but this proves the route is wired,
	// not 404.
	if rec.Code == http.StatusNotFound {
		t.Fatalf("Handler() did not route /v1/runners/register, got 404")
	}
}

func TestControlPlaneStartStopIsIdempotentSafe(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New()})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := cp.Start(ctx); err != nil {
		t.Fatal(err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cp.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
}

func TestControlPlaneStartReturnsErrorWhenAlreadyStarted(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cp.Shutdown(context.Background()) }()

	if err := cp.Start(context.Background()); !errors.Is(err, ErrControlPlaneStarted) {
		t.Fatalf("second Start() error = %v, want ErrControlPlaneStarted", err)
	}
}

func TestControlPlaneStartReturnsErrorAfterShutdown(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	if err := cp.Start(context.Background()); !errors.Is(err, ErrControlPlaneStopped) {
		t.Fatalf("Start() after Shutdown error = %v, want ErrControlPlaneStopped", err)
	}
}

func TestNewControlPlaneWiresMetricsIntoAuthAndSweeper(t *testing.T) {
	m := metrics.New()
	cp, err := NewControlPlane(Config{Backend: backendlocal.New(), Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	if cp.httpServer.core.authObserver == nil {
		t.Fatal("NewControlPlane() did not wire Config.Metrics into the HTTP auth observer")
	}
	if cp.grpcServer.core.authObserver == nil {
		t.Fatal("NewControlPlane() did not wire Config.Metrics into the gRPC auth observer")
	}
	if cp.sweeper.observer == nil {
		t.Fatal("NewControlPlane() did not wire Config.Metrics into the LeaseSweeper observer")
	}
}

func TestNewControlPlaneWiresPollWait(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New(), PollWait: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if cp.httpServer.core.pollWait != 5*time.Second {
		t.Fatalf("httpServer.core.pollWait = %v, want 5s", cp.httpServer.core.pollWait)
	}
	if cp.grpcServer.core.pollWait != 5*time.Second {
		t.Fatalf("grpcServer.core.pollWait = %v, want 5s", cp.grpcServer.core.pollWait)
	}
}

// TestNewControlPlaneWiresIdentityTTL proves Config.IdentityTTL actually
// reaches the HTTP Core's identityTTL field, through the four-hop chain
// documented on Config.IdentityTTL (Config -> the WithIdentityTTL
// ServerOption appended alongside WithEnroll -> Core). Zero is the default
// AND the value a broken wiring chain would silently produce, so a passing
// green here with a non-zero configured value is the only thing that tells
// the two apart — see Core.identityTTL's doc comment.
//
// gRPC's Core deliberately does NOT get it: grpc_server.go has no Enroll
// method, so there is nothing there for a TTL to affect.
func TestNewControlPlaneWiresIdentityTTL(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New(), IdentityTTL: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if cp.httpServer.core.identityTTL != 24*time.Hour {
		t.Fatalf("httpServer.core.identityTTL = %v, want 24h", cp.httpServer.core.identityTTL)
	}
}

// TestNewControlPlaneDefaultIdentityTTLIsZero pins the deliberate default:
// an unset Config.IdentityTTL must leave the Core's identityTTL at zero
// (never expires), not some other "off" sentinel — Enroll's `c.identityTTL >
// 0` check and Renew's already-expired check both depend on zero meaning
// exactly this.
func TestNewControlPlaneDefaultIdentityTTLIsZero(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New()})
	if err != nil {
		t.Fatal(err)
	}
	if cp.httpServer.core.identityTTL != 0 {
		t.Fatalf("httpServer.core.identityTTL = %v, want 0 (never expires)", cp.httpServer.core.identityTTL)
	}
}

// TestNewControlPlaneActivatesRedisLeaderElection guards against a regression
// where *distributed.Backend only exposed leader election via a
// LeaderElector() getter rather than satisfying backend.LeaderElector itself.
// NewControlPlane detects leader election support via a type assertion on
// cfg.Backend directly (cfg.Backend.(backend.LeaderElector)); if *Backend
// doesn't implement the interface on its own, the assertion silently fails
// and every Redis-backed ControlPlane falls back to backend.AlwaysLeader,
// meaning RedisLeaderElector is never activated and every replica in a
// multi-replica deployment believes itself to be the leader.
func TestNewControlPlaneActivatesRedisLeaderElection(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()

	b, err := distributed.New(mr.Addr(), nil)
	if err != nil {
		t.Fatal(err)
	}

	cp, err := NewControlPlane(Config{Backend: b})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cp.elector.(*distributed.Backend); !ok {
		t.Fatalf("cp.elector = %T, want *distributed.Backend (Redis leader election should activate, not fall back to AlwaysLeader)", cp.elector)
	}
}

func TestControlPlaneIsLeader(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New()})
	if err != nil {
		t.Fatal(err)
	}
	if !cp.IsLeader() {
		t.Fatal("IsLeader() = false for memory backend, want true (AlwaysLeader)")
	}
}

type leaderBackend struct {
	*backendlocal.Backend
	elector *countingElector
}

func (b *leaderBackend) Campaign(ctx context.Context) error { return b.elector.Campaign(ctx) }
func (b *leaderBackend) IsLeader() bool                     { return b.elector.IsLeader() }
func (b *leaderBackend) Resign(ctx context.Context) error   { return b.elector.Resign(ctx) }
func (b *leaderBackend) Notify() <-chan bool                { return b.elector.Notify() }

type countingElector struct {
	campaigns    atomic.Int64
	leader       atomic.Bool
	notifyCh     chan bool
	mu           sync.Mutex
	resigned     bool
	resignCtxErr error
}

func newCountingElector() *countingElector {
	return &countingElector{notifyCh: make(chan bool, 8)}
}

func (e *countingElector) Campaign(context.Context) error {
	e.campaigns.Add(1)
	e.leader.Store(true)
	e.notifyCh <- true
	return nil
}

func (e *countingElector) IsLeader() bool { return e.leader.Load() }

func (e *countingElector) Resign(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.resigned = true
	e.resignCtxErr = ctx.Err()
	e.leader.Store(false)
	return nil
}

// TestShutdownResignsWithExpiredCallerContext pins the independent Resign
// budget: a shutdown caller whose context is already exhausted (a slow
// transport drain can consume the whole deadline) must still release the
// lease, and Resign must see a live context rather than context.Canceled.
func TestShutdownResignsWithExpiredCallerContext(t *testing.T) {
	elector := newCountingElector()
	elector.leader.Store(true)
	cp, err := NewControlPlane(Config{Backend: &leaderBackend{Backend: backendlocal.New(), elector: elector}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := cp.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	elector.mu.Lock()
	defer elector.mu.Unlock()
	if !elector.resigned {
		t.Fatal("Resign was skipped under an expired shutdown context")
	}
	if elector.resignCtxErr != nil {
		t.Fatalf("Resign context error = %v, want an independent live context", elector.resignCtxErr)
	}
}

func (e *countingElector) Notify() <-chan bool { return e.notifyCh }

func TestControlPlaneRecampaignsAfterLeadershipLoss(t *testing.T) {
	elector := newCountingElector()
	cp, err := NewControlPlane(Config{Backend: &leaderBackend{Backend: backendlocal.New(), elector: elector}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := cp.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cp.Shutdown(context.Background()) }()

	waitForCampaigns(t, elector, 1)
	elector.leader.Store(false)
	elector.notifyCh <- false

	waitForCampaigns(t, elector, 2)
}

func waitForCampaigns(t *testing.T, elector *countingElector, want int64) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if elector.campaigns.Load() >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("Campaign called %d times, want at least %d", elector.campaigns.Load(), want)
}

type blockingClaimReclaimerDirectory struct {
	*MemoryRunnerDirectory
	started chan struct{}
	stopped chan struct{}
}

func (d *blockingClaimReclaimerDirectory) ReclaimExpiredClaims(ctx context.Context) error {
	select {
	case d.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case d.stopped <- struct{}{}:
	default:
	}
	return ctx.Err()
}

func TestControlPlaneStartsAndStopsClaimRecoveryLoop(t *testing.T) {
	directory := &blockingClaimReclaimerDirectory{
		MemoryRunnerDirectory: NewMemoryRunnerDirectory(),
		started:               make(chan struct{}, 1),
		stopped:               make(chan struct{}, 1),
	}
	cp, err := NewControlPlane(Config{
		Backend:         backendlocal.New(),
		RunnerDirectory: directory,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	select {
	case <-directory.started:
	case <-time.After(time.Second):
		t.Fatal("claim recovery did not run immediately after Start")
	}

	if err := cp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-directory.stopped:
	case <-time.After(time.Second):
		t.Fatal("claim recovery context was not canceled during Shutdown")
	}
}

// recordingBackend wraps a real *backendlocal.Backend, recording whether the
// control plane reaches it via TaskHandlerBinder (correct) or Provider.Bind
// (the embedded-dispatcher fallback that A1 removes). BindTaskHandler delegates
// to the real backend so the durable outbox dispatcher actually starts and
// stops, exercising the real lifecycle.
type recordingBackend struct {
	*backendlocal.Backend
	mu            sync.Mutex
	bindCalls     int64
	bindTaskCalls int64
	stopCalled    bool
}

func (b *recordingBackend) Bind(eng *engine.Engine) func() {
	b.mu.Lock()
	b.bindCalls++
	b.mu.Unlock()
	return b.Backend.Bind(eng)
}

func (b *recordingBackend) BindTaskHandler(eng *engine.Engine, handler func(context.Context, *engine.Task) error) (func(), error) {
	b.mu.Lock()
	b.bindTaskCalls++
	b.mu.Unlock()
	stop, err := b.Backend.BindTaskHandler(eng, handler)
	if err != nil {
		return nil, err
	}
	return func() {
		b.mu.Lock()
		b.stopCalled = true
		b.mu.Unlock()
		stop()
	}, nil
}

// TestControlPlaneBindsViaTaskHandlerBinderNotBind verifies that Start binds
// the control-plane dispatcher through the TaskHandlerBinder capability and
// never calls Provider.Bind (which would wire the embedded execution
// dispatcher and run handlers in-process, bypassing remote dispatch).
func TestControlPlaneBindsViaTaskHandlerBinderNotBind(t *testing.T) {
	bk := &recordingBackend{Backend: backendlocal.New()}
	cp, err := NewControlPlane(Config{Backend: bk})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := cp.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = cp.Shutdown(context.Background()) }()

	bk.mu.Lock()
	bindTaskCalls, bindCalls := bk.bindTaskCalls, bk.bindCalls
	bk.mu.Unlock()
	if bindTaskCalls != 1 {
		t.Fatalf("BindTaskHandler called %d times, want 1", bindTaskCalls)
	}
	if bindCalls != 0 {
		t.Fatalf("Provider.Bind called %d times, want 0 (control plane must not wire the embedded dispatcher)", bindCalls)
	}
}

// TestControlPlaneShutdownInvokesBinderStop verifies the stop function
// returned by TaskHandlerBinder is invoked during Shutdown.
func TestControlPlaneShutdownInvokesBinderStop(t *testing.T) {
	bk := &recordingBackend{Backend: backendlocal.New()}
	cp, err := NewControlPlane(Config{Backend: bk})
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := cp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
	bk.mu.Lock()
	stopCalled := bk.stopCalled
	bk.mu.Unlock()
	if !stopCalled {
		t.Fatal("TaskHandlerBinder stop function was not called during Shutdown")
	}
}

// nonBinderBackend satisfies backend.Provider but deliberately does NOT
// implement backend.TaskHandlerBinder. It is used to verify the control plane
// fails closed instead of silently falling back to Provider.Bind.
type nonBinderBackend struct {
	b *backendlocal.Backend
}

func (n *nonBinderBackend) State() engine.StateStore         { return n.b.State() }
func (n *nonBinderBackend) Queue() engine.TaskQueue          { return n.b.Queue() }
func (n *nonBinderBackend) Registry() engine.HandlerRegistry { return n.b.Registry() }
func (n *nonBinderBackend) WorkflowRegistry() backend.WorkflowRegistry {
	return n.b.WorkflowRegistry()
}
func (n *nonBinderBackend) TriggerPrimitives() backend.TriggerPrimitives {
	return n.b.TriggerPrimitives()
}
func (n *nonBinderBackend) Bind(eng *engine.Engine) func() { return n.b.Bind(eng) }

// failingBinderBackend is a Provider+TaskHandlerBinder whose BindTaskHandler
// always fails. It verifies the A1 contract at the control-plane level:
// ControlPlane.Start must propagate a binder error and never report ready or
// start leader/sweeper loops when the consumer cannot start.
type failingBinderBackend struct {
	*nonBinderBackend
	bindTaskCalled int64
}

func (f *failingBinderBackend) BindTaskHandler(*engine.Engine, func(context.Context, *engine.Task) error) (func(), error) {
	atomic.AddInt64(&f.bindTaskCalled, 1)
	return nil, errors.New("binder: consumer start failed (simulated)")
}

// TestControlPlaneStartFailsClosedOnBinderError verifies that a binder error
// (e.g. consumer start failure) propagates from Start, that the control plane
// does not proceed to leader election / sweeper startup, and that the failed
// start can be retried (lifecycle reverted to not-started).
func TestControlPlaneStartFailsClosedOnBinderError(t *testing.T) {
	bk := &failingBinderBackend{nonBinderBackend: &nonBinderBackend{b: backendlocal.New()}}
	cp, err := NewControlPlane(Config{Backend: bk})
	if err != nil {
		t.Fatalf("NewControlPlane() error = %v", err)
	}
	if err := cp.Start(context.Background()); err == nil {
		t.Fatal("Start() = nil, want binder error propagated (fail-closed)")
	}
	if got := atomic.LoadInt64(&bk.bindTaskCalled); got != 1 {
		t.Fatalf("BindTaskHandler called %d times, want 1", got)
	}
	// Start failed before wiring unbind; Shutdown must still be safe.
	if err := cp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() after failed Start error = %v", err)
	}
}

// TestControlPlaneStartFailsClosedWithoutTaskHandlerBinder verifies that a
// backend lacking the TaskHandlerBinder capability causes Start to return a
// configuration error rather than silently falling back to Provider.Bind.
func TestControlPlaneStartFailsClosedWithoutTaskHandlerBinder(t *testing.T) {
	bk := &nonBinderBackend{b: backendlocal.New()}
	cp, err := NewControlPlane(Config{Backend: bk})
	if err != nil {
		t.Fatalf("NewControlPlane() error = %v", err)
	}
	if err := cp.Start(context.Background()); err == nil {
		t.Fatal("Start() = nil, want error for backend without TaskHandlerBinder capability")
	}
}

// TestNewControlPlaneThreadsDeadQueuedReapConfig pins the last hop of the
// dead-queued-assignment reaper's configuration: Config -> sweeperCfg ->
// LeaseSweeper. The sweeper's own handling of these values is covered by
// lease_sweeper_queued_test.go; what this covers is that a host setting them on
// the control plane actually reaches the sweeper instead of being silently
// dropped at the config literal.
func TestNewControlPlaneThreadsDeadQueuedReapConfig(t *testing.T) {
	cp, err := NewControlPlane(Config{
		Backend:                        backendlocal.New(),
		DeadQueuedAssignmentReapPeriod: 30 * time.Second,
		DeadQueuedAssignmentReapBatch:  8192,
	})
	if err != nil {
		t.Fatalf("NewControlPlane() error = %v", err)
	}
	if cp.sweeper == nil {
		t.Fatal("sweeper = nil, want a sweeper carrying the configured cadence")
	}
	if cp.sweeper.deadQueuedPeriod != 30*time.Second {
		t.Errorf("dead-queued period = %v, want 30s", cp.sweeper.deadQueuedPeriod)
	}
	if cp.sweeper.deadQueuedBatch != 8192 {
		t.Errorf("dead-queued batch = %d, want 8192", cp.sweeper.deadQueuedBatch)
	}
}

// And the zero case keeps the sweeper defaults, so an embedder that never sets
// the knobs gets exactly the previous behavior.
func TestNewControlPlaneDefaultsDeadQueuedReap(t *testing.T) {
	cp, err := NewControlPlane(Config{Backend: backendlocal.New()})
	if err != nil {
		t.Fatalf("NewControlPlane() error = %v", err)
	}
	if cp.sweeper == nil {
		t.Fatal("sweeper = nil")
	}
	if cp.sweeper.deadQueuedPeriod != DefaultDeadQueuedAssignmentReapPeriod {
		t.Errorf("dead-queued period = %v, want the default %v",
			cp.sweeper.deadQueuedPeriod, DefaultDeadQueuedAssignmentReapPeriod)
	}
	if cp.sweeper.deadQueuedBatch != defaultDeadQueuedAssignmentReapBatch {
		t.Errorf("dead-queued batch = %d, want the default %d",
			cp.sweeper.deadQueuedBatch, defaultDeadQueuedAssignmentReapBatch)
	}
}

func TestNewControlPlaneDiagnosticSnapshots(t *testing.T) {
	ctx := context.Background()
	g, err := graph.Compile(&types.WorkflowDef{
		Name: "diag-wiring",
		Nodes: []types.NodeDef{
			{Name: "in", Type: "xflow.trigger.webhook", Version: 1, Kind: types.NodeKindTrigger},
			{Name: "work", Type: "xflow.function", Version: 1, Kind: types.NodeKindAction, Parameters: map[string]any{"url": "https://example.com"}},
		},
		Connections: types.Connections{
			"in": {"main": types.PortConnections{Targets: []types.Connection{{Node: "work", Input: "main"}}}},
		},
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	run := func(enabled bool) engine.ExecutionDetail {
		cp, err := NewControlPlane(Config{
			Backend:             backendlocal.New(),
			DiagnosticSnapshots: enabled,
		})
		if err != nil {
			t.Fatalf("NewControlPlane(DiagnosticSnapshots=%v): %v", enabled, err)
		}
		execID, err := cp.Engine().Invoke(ctx, g, "in", nil)
		if err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if _, err := cp.Engine().BuildTaskLease(ctx, &engine.Task{
			ExecutionID: execID,
			Type:        engine.TaskTypeNodeExec,
			NodeIdx:     1,
			NodeName:    "work",
		}); err != nil {
			t.Fatalf("BuildTaskLease: %v", err)
		}
		detail, err := cp.SchedulingCore().InspectWithOptions(ctx, execID, engine.InspectOptions{IncludeInputs: true})
		if err != nil {
			t.Fatalf("InspectWithOptions: %v", err)
		}
		return detail
	}

	withDiag := run(true)
	if len(withDiag.Nodes) == 0 {
		t.Fatal("expected nodes in inspection")
	}
	var found bool
	for _, n := range withDiag.Nodes {
		if n.Name == "work" {
			found = n.ResolvedInput != nil && n.ResolvedInput["url"] == "https://example.com"
		}
	}
	if !found {
		t.Fatalf("DiagnosticSnapshots=true did not record ResolvedInput for work: %+v", withDiag.Nodes)
	}

	withoutDiag := run(false)
	for _, n := range withoutDiag.Nodes {
		if n.Name == "work" && n.ResolvedInput != nil {
			t.Fatalf("DiagnosticSnapshots=false unexpectedly recorded ResolvedInput: %+v", n.ResolvedInput)
		}
	}
}
