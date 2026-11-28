package apiserver

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/backend/providers/distributed"
	backendlocal "github.com/xbcio/xflow/backend/providers/local"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/service/control"
)

// newMemoryControlPlane builds a *control.ControlPlane backed by the in-memory
// backend, mirroring what buildControlPlane produces for an empty RedisAddr.
func newMemoryControlPlane(t *testing.T, concurrency int) *control.ControlPlane {
	t.Helper()
	cp, err := control.NewControlPlane(control.Config{
		Backend: backendlocal.New(backendlocal.WithConcurrency(concurrency)),
	})
	if err != nil {
		t.Fatalf("control.NewControlPlane: %v", err)
	}
	return cp
}

// TestNewAPIServerBuildsControlPlaneFromMemoryConfig verifies that New
// constructs an owned ControlPlane when none is injected, and that Handler
// routes /v1/workflows the same way a directly-built control plane does.
func TestNewAPIServerBuildsControlPlaneFromMemoryConfig(t *testing.T) {
	srv, err := New(Config{Concurrency: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if srv.cp == nil {
		t.Fatal("APIServer.cp is nil")
	}
	if !srv.ownsCP {
		t.Fatal("APIServer.ownsCP = false, want true when CP built internally")
	}
	if srv.IsLeader() != true {
		t.Fatal("IsLeader() = false for memory backend, want true")
	}
}

// TestAPIServerHandlerMatchesControlPlane verifies that the runner-protocol
// routes served by the APIServer's module-based Handler match those served by
// a directly-built control.ControlPlane's Handler. Stage 3 moved the
// workflow/control routes out of control.Server and into the apiserver
// workflow-control module, so only the runner protocol is common to both.
func TestAPIServerHandlerMatchesControlPlane(t *testing.T) {
	cp := newMemoryControlPlane(t, 1)
	srv, err := New(Config{Concurrency: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	cases := []struct {
		name string
		req  *http.Request
	}{
		{
			name: "register runner empty body",
			req:  httptest.NewRequest(http.MethodPost, "/v1/runners/register", nil),
		},
		{
			name: "poll task empty body",
			req:  httptest.NewRequest(http.MethodPost, "/v1/runners/poll", nil),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := httptest.NewRecorder()
			cp.Handler().ServeHTTP(want, tc.req)

			got := httptest.NewRecorder()
			srv.Handler().ServeHTTP(got, tc.req)

			if got.Code != want.Code {
				t.Fatalf("%s: status = %d, want %d (matching control plane)", tc.name, got.Code, want.Code)
			}
		})
	}
}

// TestAPIServerHandlerServesWorkflowRoutes verifies that stage 3's
// workflow-control module wires /v1/workflows and /v1/executions/ onto the
// APIServer's Handler (these routes no longer live on control.Server).
func TestAPIServerHandlerServesWorkflowRoutes(t *testing.T) {
	srv, err := New(Config{Concurrency: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	cases := []struct {
		name    string
		req     *http.Request
		notWant int
	}{
		{name: "submit workflow empty body", req: httptest.NewRequest(http.MethodPost, "/v1/workflows", nil), notWant: http.StatusNotFound},
		{name: "execution signal empty body", req: httptest.NewRequest(http.MethodPost, "/v1/executions/exec-1/signals", nil), notWant: http.StatusNotFound},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, tc.req)
			if rec.Code == tc.notWant {
				t.Fatalf("%s: status = %d, want non-404 (module did not mount route)", tc.name, rec.Code)
			}
		})
	}
}

// TestAPIServerHandlerAppliesMiddleware verifies middleware is applied
// around the passthrough handler.
func TestAPIServerHandlerAppliesMiddleware(t *testing.T) {
	srv, err := New(Config{Concurrency: 1}, WithHTTPMiddleware(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Stage1", "yes")
			next.ServeHTTP(w, r)
		})
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/workflows", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if got := rec.Header().Get("X-Stage1"); got != "yes" {
		t.Fatalf("middleware not applied: X-Stage1 = %q, want %q", got, "yes")
	}
}

// TestWithControlPlaneInjectsUnowned verifies that a ControlPlane injected
// via WithControlPlane is reused (not rebuilt) and marked unowned.
func TestWithControlPlaneInjectsUnowned(t *testing.T) {
	cp := newMemoryControlPlane(t, 1)
	srv, err := New(Config{}, WithControlPlane(cp))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if srv.cp != cp {
		t.Fatal("APIServer.cp is not the injected ControlPlane")
	}
	if srv.ownsCP {
		t.Fatal("APIServer.ownsCP = true, want false for injected CP")
	}
}

// TestAPIServerEngineReturnsControlPlaneSchedulingCore verifies that the
// concrete engine exposed for trusted in-process composition is the exact core
// owned by the injected control plane.
func TestAPIServerEngineReturnsControlPlaneSchedulingCore(t *testing.T) {
	cp := newMemoryControlPlane(t, 1)
	srv, err := New(Config{}, WithControlPlane(cp))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if got, want := srv.Engine(), cp.SchedulingCore(); got != want {
		t.Fatalf("APIServer.Engine() = %p, want control-plane scheduling core %p", got, want)
	}
}

// TestBuildControlPlaneUsesRedisConfigPath verifies that when RedisConfig is
// set, buildControlPlane attempts to construct a distributed backend using it.
// An invalid mode fails before any network call, proving the option is wired.
func TestBuildControlPlaneUsesRedisConfigPath(t *testing.T) {
	_, err := buildControlPlane(Config{
		Concurrency: 1,
		RedisConfig: &distributed.RedisConfig{Mode: "bogus"},
	})
	if err == nil {
		t.Fatal("buildControlPlane() error = nil, want error for invalid RedisConfig mode")
	}
	if !strings.Contains(err.Error(), "unsupported redis mode") {
		t.Fatalf("error = %v, want unsupported redis mode", err)
	}
}

// TestBuildControlPlaneRedisConfigPrecedence verifies RedisConfig takes
// precedence over an empty RedisAddr (i.e. it does not fall back to memory).
func TestBuildControlPlaneRedisConfigPrecedence(t *testing.T) {
	_, err := buildControlPlane(Config{
		Concurrency: 1,
		RedisAddr:   "",
		RedisConfig: &distributed.RedisConfig{Mode: "bogus"},
	})
	if err == nil {
		t.Fatal("buildControlPlane() error = nil, want error when RedisConfig is set")
	}
	if !strings.Contains(err.Error(), "unsupported redis mode") {
		t.Fatalf("error = %v, want unsupported redis mode", err)
	}
}

// TestBuildControlPlaneFallsBackToMemoryWhenRedisUnset verifies the in-memory
// backend is selected when both RedisAddr and RedisConfig are absent.
func TestBuildControlPlaneFallsBackToMemoryWhenRedisUnset(t *testing.T) {
	cp, err := buildControlPlane(Config{Concurrency: 1})
	if err != nil {
		t.Fatalf("buildControlPlane: %v", err)
	}
	if cp == nil {
		t.Fatal("buildControlPlane returned nil ControlPlane")
	}
	// Memory backend always reports itself as leader.
	if !cp.IsLeader() {
		t.Fatal("IsLeader() = false for memory backend, want true")
	}
}

// TestBuildControlPlaneKeepsLegacyRedisAddrPath verifies that a non-empty
// RedisAddr still selects the distributed backend path.
func TestBuildControlPlaneKeepsLegacyRedisAddrPath(t *testing.T) {
	_, err := buildControlPlane(Config{
		Concurrency: 1,
		RedisAddr:   "127.0.0.1:1",
	})
	if err == nil {
		t.Fatal("buildControlPlane() error = nil, want error for unreachable RedisAddr")
	}
	// The legacy path creates a redis.Client and pings it; expect a connection error.
	if !strings.Contains(err.Error(), "redis ping") && !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("error = %v, want redis ping / connection refused error", err)
	}
}

// TestNewAPIServerPropagatesEnableRunnerMetricsProxy verifies the outer wiring
// hop: Config.EnableRunnerMetricsProxy flows through buildControlPlane into
// control.Config.EnableMetricsProxy, and the resulting ControlPlane has a
// non-nil MetricsInbox. This test fails if:
//   - EnableRunnerMetricsProxy is not propagated to buildControlPlane
//   - buildControlPlane omits EnableMetricsProxy in control.Config
//
// The mirror case asserts nil when the flag is false — catching an accidental
// always-on default.
func TestNewAPIServerPropagatesEnableRunnerMetricsProxy(t *testing.T) {
	// Enabled: inbox must be non-nil.
	srv, err := New(Config{Concurrency: 1, EnableRunnerMetricsProxy: true})
	if err != nil {
		t.Fatalf("New(EnableRunnerMetricsProxy=true): %v", err)
	}
	if srv.cp.MetricsInbox() == nil {
		t.Fatal("MetricsInbox() = nil; EnableRunnerMetricsProxy did not propagate through buildControlPlane")
	}

	// Disabled: inbox must be nil — no behavior change when the flag is off.
	srv2, err := New(Config{Concurrency: 1, EnableRunnerMetricsProxy: false})
	if err != nil {
		t.Fatalf("New(EnableRunnerMetricsProxy=false): %v", err)
	}
	if srv2.cp.MetricsInbox() != nil {
		t.Fatal("MetricsInbox() != nil; inbox should stay nil when the proxy is disabled")
	}
}

// TestNewAPIServerPropagatesLeaseTTL verifies the full chain for the lease
// TTL: Config.LeaseTTL flows through buildControlPlane into
// control.Config.LeaseTTL, which applies engine.WithDefaultLeaseTTL. Asserted
// on the engine the control plane actually built, so a break anywhere along
// the chain fails here rather than silently pinning every deployment to
// engine.DefaultLeaseTTL.
//
// This is the shape of defect it catches: control.Config.LeaseTTL and its
// wiring into engine options already existed and worked, but apiserver.Config
// had no field for it, so no caller could reach it. Asserting the option
// reaches Config would have passed the whole time.
func TestNewAPIServerPropagatesLeaseTTL(t *testing.T) {
	srv, err := New(Config{Concurrency: 1, LeaseTTL: 90 * time.Second})
	if err != nil {
		t.Fatalf("New(LeaseTTL=90s): %v", err)
	}
	if got := srv.cp.SchedulingCore().LeaseTTL(); got != 90*time.Second {
		t.Fatalf("engine LeaseTTL = %v, want 90s", got)
	}

	// Unset keeps the engine default rather than becoming zero (a zero TTL
	// would expire every lease immediately).
	srvDefault, err := New(Config{Concurrency: 1})
	if err != nil {
		t.Fatalf("New(): %v", err)
	}
	if got := srvDefault.cp.SchedulingCore().LeaseTTL(); got != engine.DefaultLeaseTTL {
		t.Fatalf("engine LeaseTTL = %v, want engine.DefaultLeaseTTL (%v)", got, engine.DefaultLeaseTTL)
	}
}

// TestNewAPIServerPropagatesAssignmentQueueLanes verifies the full chain for
// the queue-lane knobs: Config.AssignmentQueueLanes and
// AssignmentQueueLaneWriteMode flow through buildControlPlane into
// control.Config and reach the runner directory selectRunnerDirectory builds.
// Asserted on that directory — placement and depth are its observable end — so
// a break anywhere along the chain fails here rather than leaving lanes
// configured on every layer and active nowhere.
//
// This is the same shape of defect as TestNewAPIServerPropagatesLeaseTTL: the
// control layer already accepted lanes, but apiserver.Config had no field for
// them, so no caller could reach it.
func TestNewAPIServerPropagatesAssignmentQueueLanes(t *testing.T) {
	const laneType = "xflow.sas.webscan-sink"
	srv, err := New(Config{
		Concurrency:                  1,
		AssignmentQueueLanes:         []string{laneType},
		AssignmentQueueLaneWriteMode: control.LaneWriteDual,
	})
	if err != nil {
		t.Fatalf("New(AssignmentQueueLanes=%q): %v", laneType, err)
	}
	directory := srv.cp.RunnerDirectory()
	reporter, ok := directory.(control.AssignmentQueueDepthReporter)
	if !ok {
		t.Fatalf("runner directory %T does not report queue depths", directory)
	}
	depths, err := reporter.AssignmentQueueDepths(t.Context())
	if err != nil {
		t.Fatalf("AssignmentQueueDepths() error = %v", err)
	}
	if _, ok := depths[laneType]; !ok {
		t.Fatalf("depths = %v, want the configured lane present", depths)
	}

	// Dual mode is what makes the lane reachable for readers that still only
	// walk the legacy queue: one enqueue must land on both.
	if enqueued, err := directory.EnqueueAssignment(t.Context(), control.Assignment{
		AssignmentID: control.AssignmentID("exec-apiserver-lanes/node/activation-1"),
		Routing:      engine.TaskRouting{NodeType: laneType},
	}); err != nil || !enqueued {
		t.Fatalf("EnqueueAssignment() = %v, %v, want true, nil", enqueued, err)
	}
	depths, err = reporter.AssignmentQueueDepths(t.Context())
	if err != nil {
		t.Fatalf("AssignmentQueueDepths() error = %v", err)
	}
	if depths[laneType] != 1 || depths[control.QueueLaneLegacy] != 1 {
		t.Fatalf("depths after one dual enqueue = %v, want lane=1 legacy=1", depths)
	}

	// Unset keeps the single legacy queue: only the legacy entry is reported.
	srvDefault, err := New(Config{Concurrency: 1})
	if err != nil {
		t.Fatalf("New(): %v", err)
	}
	reporter, ok = srvDefault.cp.RunnerDirectory().(control.AssignmentQueueDepthReporter)
	if !ok {
		t.Fatalf("runner directory %T does not report queue depths", srvDefault.cp.RunnerDirectory())
	}
	depths, err = reporter.AssignmentQueueDepths(t.Context())
	if err != nil {
		t.Fatalf("AssignmentQueueDepths() error = %v", err)
	}
	if len(depths) != 1 {
		t.Fatalf("depths = %v, want only the legacy queue", depths)
	}
}

func TestAPIServerAgentRuntimeOptionsReachConfig(t *testing.T) {
	key := []byte("0123456789abcdef")
	srv, err := New(
		Config{Concurrency: 1},
		WithDiagnosticSnapshots(true),
		WithResumeCallbackKey(key),
		WithPublicBaseURL("https://xflow.example"),
	)
	if err != nil {
		t.Fatalf("New(): %v", err)
	}
	if !srv.cfg.DiagnosticSnapshots {
		t.Fatal("srv.cfg.DiagnosticSnapshots = false, want true")
	}
	if string(srv.cfg.ResumeCallbackKey) != string(key) {
		t.Fatalf("srv.cfg.ResumeCallbackKey = %q, want %q", srv.cfg.ResumeCallbackKey, key)
	}
	if srv.cfg.PublicBaseURL != "https://xflow.example" {
		t.Fatalf("srv.cfg.PublicBaseURL = %q, want https://xflow.example", srv.cfg.PublicBaseURL)
	}
}
