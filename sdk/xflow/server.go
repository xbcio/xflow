package xflow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/backend/providers/distributed"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/observability/metrics"
	"github.com/xbcio/xflow/observability/tracing"
	"github.com/xbcio/xflow/service/apiserver"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// ServerConfig configures an embedded xflow control-plane server.
type ServerConfig struct {
	// RedisAddr is the Redis address for the Asynq/Redis backend. Empty means
	// an in-memory backend: single-process use, no external dependency, no
	// leader election (there is only ever one replica).
	RedisAddr string
	// RedisConfig connects to a password-protected, sentinel or cluster Redis.
	// When non-nil it takes precedence over RedisAddr.
	//
	// RedisAddr alone carries no credentials, so an embedded host whose Redis
	// requires AUTH — which is every managed Redis — has no way to reach it
	// through RedisAddr. Set Mode to distributed.RedisModeSingle for the
	// ordinary "one address plus a password" case.
	RedisConfig *distributed.RedisConfig
	// Store is an optional durable metadata store (see ClusterConfig.Store).
	Store store.Store
}

// ErrRunnerAuthPostureUndeclared is returned by NewServer when none of
// WithServerAuth, WithServerInsecureNoRunnerAuth or WithServerEnroll was
// supplied, or when WithServerAuth was supplied but with
// control.DisabledAuthenticator{} — a non-nil Authenticator that is not
// "configured" per control.IsConfigured, and so does not count as declaring a
// posture either.
var ErrRunnerAuthPostureUndeclared = errors.New(
	"xflow: runner-protocol auth posture not declared: pass WithServerAuth(...) with a configured authenticator " +
		"to authenticate runners, WithServerEnroll(...) to authenticate them via enrollment, or " +
		"WithServerInsecureNoRunnerAuth() to run without runner auth on purpose")

type serverConfig struct {
	auth                control.Authenticator
	logger              engine.Logger
	metrics             *metrics.Metrics
	httpAddr            string
	grpcAddr            string
	metricsAddr         string
	metricsPath         string
	tls                 *apiserver.TLSConfig
	artifacts           *store.ArtifactStore
	principalAuth       apiserver.PrincipalAuthenticator
	authorizer          apiserver.Authorizer
	auditSink           apiserver.AuditSink
	workflowAuth        apiserver.WorkflowAuthenticator
	requireWorkflowAuth bool
	// insecureNoRunnerAuth records that the embedder explicitly chose to run
	// the runner protocol without authentication. Set only by
	// WithServerInsecureNoRunnerAuth; see NewServer's posture gate.
	insecureNoRunnerAuth bool
	// registrationCodes / issuedIdentities turn on the runner enrollment
	// endpoint. Set only by WithServerEnroll; see control.EnrollDeclared for
	// the shared "is enrollment on" predicate this pair feeds both here (the
	// posture gate) and in control.NewControlPlane (composing the
	// authenticator, mounting the endpoint).
	registrationCodes           control.RegistrationCodeStore
	issuedIdentities            control.IssuedIdentityStore
	runnerPools                 store.RunnerPoolStore
	runnerInstanceIdleTTL       time.Duration
	runnerInstancePruneInterval time.Duration
	trustedProxies              []netip.Prefix
	// identityTTL is how long a newly enrolled identity authenticates before
	// it must renew. Zero means never expires. Set only by
	// WithServerIdentityTTL.
	identityTTL time.Duration
	// enrollmentRunnerIDPrefix is prepended to IDs minted by enrollment. Empty
	// preserves the legacy runner- prefix; validation happens in control.NewControlPlane.
	enrollmentRunnerIDPrefix string
	// registrationCodeTTL caps how long a registration code minted through the
	// management API may live. Zero means no cap. Set only by
	// WithServerRegistrationCodeTTL.
	//
	// Unlike identityTTL this never reaches control.Config: it is consumed when
	// a code is created, and enforcement of an already-minted deadline lives in
	// the store.
	registrationCodeTTL time.Duration

	// production / productionDecl feed apiserver's production posture gate.
	// Set only by WithServerProduction.
	production     bool
	productionDecl apiserver.ProductionDeclaration

	tracer      tracing.Tracer
	concurrency int
	leaseTTL    time.Duration
	// deadQueuedReapPeriod / deadQueuedReapBatch tune the LeaseSweeper's
	// dead-queued-assignment reaper; see WithServerDeadQueuedAssignmentReap.
	deadQueuedReapPeriod time.Duration
	deadQueuedReapBatch  int
	// assignmentQueueLanes / assignmentQueueLaneWriteMode configure the runner
	// directory's node-type queue lanes; see WithServerAssignmentQueueLanes.
	assignmentQueueLanes         []string
	assignmentQueueLaneWriteMode control.LaneWriteMode
	// entryNamespaces is the entry-activation namespace set the control plane
	// reconciles and the supply hinter enumerates; nil keeps {namespace.Default}.
	// Set only by WithServerEntryNamespaces.
	entryNamespaces []namespace.Namespace
	// ownedNamespaces is the namespace set this deployment owns on shared
	// infrastructure; nil keeps the legacy unscoped behavior. Set only by
	// WithServerNamespaces.
	ownedNamespaces []namespace.Namespace
	// executionDriftRepair is WithServerExecutionDriftRepair's configuration;
	// nil keeps the repair worker off (the default: it writes to the durable
	// projection, so it must be an explicit opt-in).
	executionDriftRepair *executionDriftRepairConfig
	outboxDiscoveryPage  int
	outputCompression    bool
	// queueMaxDepth / queueDepthInterval configure producer-side asynq queue
	// backpressure; see WithServerQueueBackpressure.
	queueMaxDepth            int
	queueDepthInterval       time.Duration
	kafkaQueue               *distributed.KafkaConfig // WithServerKafkaQueue; nil keeps Asynq
	blob                     *distributed.BlobConfig  // WithServerBlob; nil leaves the blob layer off
	enableRunnerMetricsProxy bool
	runnerMetricsInterval    time.Duration
	enableManagement         bool
	supplyKeyRotation        time.Duration
	middleware               []func(http.Handler) http.Handler
	// paramValidation is WithServerParamValidation's mode; empty means
	// types.DefaultParamValidationMode.
	paramValidation types.ParamValidationMode
	// apiLimits is WithServerAPILimits' admission configuration; the zero value
	// is apiserver's default posture.
	apiLimits           apiserver.APILimits
	diagnosticSnapshots bool
	resumeCallbackKey   []byte
	publicBaseURL       string
	// artifactValidators is WithServerArtifactValidator's per-kind upload check.
	artifactValidators map[string]apiserver.ArtifactValidator
	// nodeDescriptors is WithServerNodeDescriptors' declared-only node types.
	nodeDescriptors []types.Descriptor
}

// ServerOption configures a Server.
type ServerOption func(*serverConfig)

// WithServerAuth installs a runner-protocol authenticator. Either this or
// WithServerInsecureNoRunnerAuth must be supplied; NewServer fails otherwise.
//
// For an embedder whose runner credential is minted per process (and so cannot
// live in a policy file), control.NewStaticTokenAuthenticator wraps that token
// with the same matching and namespace-entitlement logic as the file-backed
// control.NewFilePolicyStore.
func WithServerAuth(auth control.Authenticator) ServerOption {
	return func(c *serverConfig) { c.auth = auth }
}

// WithServerInsecureNoRunnerAuth declares that this server intentionally runs
// its runner protocol without authentication. Required when WithServerAuth is
// not supplied — NewServer refuses to construct a server whose runner-auth
// posture was never stated.
//
// The runner protocol's claim / heartbeat / complete routes carry no other
// authentication: WithServerPrincipalAuth gates the workflow and execution HTTP
// routes, not these. So omitting WithServerAuth is the entire decision, and it
// should be a decision someone made rather than one they inherited.
//
// Intended for tests and single-process development. A host that listens on
// anything other than loopback should supply a real Authenticator instead.
func WithServerInsecureNoRunnerAuth() ServerOption {
	return func(c *serverConfig) { c.insecureNoRunnerAuth = true }
}

// WithServerEnroll turns on the runner enrollment endpoint
// (/v1/runners/enroll) and counts as declaring the runner-auth posture on its
// own: NewServer's posture gate accepts codes+ids in place of WithServerAuth
// or WithServerInsecureNoRunnerAuth.
//
// Both stores must be non-nil together — control.EnrollDeclared is the single
// predicate this option, NewServer's posture gate, and
// control.NewControlPlane's authenticator composition all agree on, so no two
// of them can end up disagreeing about whether enrollment is on. Passing
// either as nil is equivalent to not calling this option at all.
//
// codes and ids are typically control.NewMemoryRegistrationCodeStore() /
// control.NewMemoryIssuedIdentityStore() for a single-process deployment; a
// SQL-DSN-backed pair is the durable equivalent for a multi-replica one.
func WithServerEnroll(codes control.RegistrationCodeStore, ids control.IssuedIdentityStore) ServerOption {
	return func(c *serverConfig) {
		c.registrationCodes = codes
		c.issuedIdentities = ids
	}
}

// WithServerRunnerPools installs the store shared by pool management and
// pool-bound enrollment. Nil leaves RunnerPool management unavailable and
// pool-bound registration codes rejected.
func WithServerRunnerPools(pools store.RunnerPoolStore) ServerOption {
	return func(c *serverConfig) { c.runnerPools = pools }
}

// WithServerRunnerInstancePruning configures the leader-only lifecycle worker
// that retires idle pool instances. Zero values keep the control-plane defaults
// (24 hours idle, one-minute sweep cadence).
func WithServerRunnerInstancePruning(idleTTL, interval time.Duration) ServerOption {
	return func(c *serverConfig) {
		c.runnerInstanceIdleTTL = idleTTL
		c.runnerInstancePruneInterval = interval
	}
}

// WithServerTrustedProxies configures the direct-peer CIDRs allowed to supply
// X-Forwarded-For on runner-protocol HTTP requests. Empty preserves the legacy
// RemoteAddr-only behavior.
func WithServerTrustedProxies(prefixes []netip.Prefix) ServerOption {
	return func(c *serverConfig) {
		c.trustedProxies = append([]netip.Prefix(nil), prefixes...)
	}
}

// WithServerEnrollmentRunnerIDPrefix sets the prefix for server-issued
// enrollment runner IDs. An empty value preserves the default "runner-".
// Invalid non-empty values make NewServer return an error before it exposes a
// handler.
func WithServerEnrollmentRunnerIDPrefix(prefix string) ServerOption {
	return func(c *serverConfig) { c.enrollmentRunnerIDPrefix = prefix }
}

// WithServerIdentityTTL sets how long a newly enrolled identity authenticates
// before it must renew (see control.WithIdentityTTL). Zero (the default)
// means the identity never expires, which is the pre-feature behavior:
// switching a running fleet onto a TTL must be a deliberate act, not
// something an upgrade does to it. Meaningful only alongside WithServerEnroll
// — an identity is issued (and therefore has a TTL to stamp) only when
// enrollment is on.
func WithServerIdentityTTL(d time.Duration) ServerOption {
	return func(c *serverConfig) { c.identityTTL = d }
}

// WithServerRegistrationCodeTTL caps how long a pool registration token minted
// through the management API may live. Zero (the default) means no cap.
// The cap is a ceiling shared by tenant and write-global callers.
func WithServerRegistrationCodeTTL(d time.Duration) ServerOption {
	return func(c *serverConfig) { c.registrationCodeTTL = d }
}

// WithServerLogger sets the logger used by the engine, dispatcher, and
// LeaseSweeper.
func WithServerLogger(l engine.Logger) ServerOption {
	return func(c *serverConfig) { c.logger = l }
}

// WithServerMetrics wires Prometheus observers into the engine and
// dispatcher. When WithServerMetricsAddr is also set, the same Metrics
// instance backs the scrape endpoint.
func WithServerMetrics(m *metrics.Metrics) ServerOption {
	return func(c *serverConfig) { c.metrics = m }
}

// WithServerHTTPAddr sets the HTTP listen address for Server.Run. When empty
// (the default) Run does not host an HTTP listener; mount Handler() into a
// host mux instead.
func WithServerHTTPAddr(addr string) ServerOption {
	return func(c *serverConfig) { c.httpAddr = addr }
}

// WithServerGRPCAddr sets the gRPC Runner Protocol listen address for
// Server.Run. When empty Run does not host a gRPC listener.
func WithServerGRPCAddr(addr string) ServerOption {
	return func(c *serverConfig) { c.grpcAddr = addr }
}

// WithServerMetricsAddr sets the Prometheus scrape listen address for
// Server.Run. Requires WithServerMetrics to also be set; otherwise the
// metrics server is skipped.
func WithServerMetricsAddr(addr string, path string) ServerOption {
	return func(c *serverConfig) {
		c.metricsAddr = addr
		c.metricsPath = path
	}
}

// WithServerTLS configures TLS material for the HTTP and gRPC listeners
// started by Server.Run. When cert is empty no TLS is applied. cert and key
// must be provided together; clientCA is optional (enables mTLS when set).
func WithServerTLS(cert, key, clientCA string) ServerOption {
	return func(c *serverConfig) {
		if cert == "" && key == "" && clientCA == "" {
			c.tls = nil
			return
		}
		c.tls = &apiserver.TLSConfig{Cert: cert, Key: key, ClientCA: clientCA}
	}
}

// WithServerArtifacts backs GET/HEAD /v1/artifacts/{digest}, the endpoint a
// runner uses to fetch script bytes it has not cached — the only practical way
// to ship a multi-megabyte wasm guest, since inlining it as a code parameter
// puts a copy of it in every queued message.
//
// The route registers only when WithServerPrincipalAuth is also set: the
// endpoint's entire authorization is "does this caller's namespace reference
// this digest", and without a principal there is no namespace to check. Build
// the store with an index (store.NewArtifactStore(p.ArtifactObjects(),
// p.ArtifactIndex())) — a nil index makes every reference check answer false,
// so the route would 404 unconditionally.
func WithServerArtifacts(as *store.ArtifactStore) ServerOption {
	return func(c *serverConfig) { c.artifacts = as }
}

// WithServerPrincipalAuth enables resource/operation-level authorization for
// the workflow, supply and artifact APIs: requests authenticate to a principal,
// the authorizer decides per operation (default-deny), and the sink records an
// append-only audit entry before each mutation.
//
// All three arrive together because apiserver.New rejects a principal
// authenticator without an authorizer or an audit sink — a missing authorizer
// would deny everything and a missing sink would leave mutations unaudited.
// Separate options would only defer that certain error to run time.
//
// apiserver.NamespaceAwareAuthorizer and apiserver.NewSQLAuditSink are the
// stock implementations; see cmd/server for the reference wiring.
func WithServerPrincipalAuth(auth apiserver.PrincipalAuthenticator, authz apiserver.Authorizer, sink apiserver.AuditSink) ServerOption {
	return func(c *serverConfig) {
		c.principalAuth = auth
		c.authorizer = authz
		c.auditSink = sink
	}
}

// WithServerProduction turns on the production posture gate: NewServer refuses
// to return a server unless every apiserver.ProductionRequirement is met, and
// reports all the unmet ones at once as an *apiserver.ProductionGateError.
//
// Without it an embedded server is a dev server — it will happily run with no
// principal authentication, an in-memory audit sink that forgets every mutation
// on restart, and supply content stored in plaintext. Those defaults exist so
// tests and local runs need no setup; this option is how a deployment says it
// is not one of those.
//
// decl carries the three facts the gate cannot check for itself, because they
// describe how the caller BUILT a dependency rather than anything the
// dependency exposes: whether the audit sink is durable, whether the principal
// authenticator is a multi-token registry rather than one shared token, and
// whether the store was built with supply encryption at rest. Declaring a fact
// that is not true defeats the corresponding check — the declaration is an
// assertion by the embedder, and belongs in code review alongside the wiring it
// describes.
//
// The gate lives in apiserver rather than here so that this SDK and cmd/server,
// which are both façades over apiserver.New, cannot drift apart on what
// production means.
func WithServerProduction(decl apiserver.ProductionDeclaration) ServerOption {
	return func(c *serverConfig) {
		c.production = true
		c.productionDecl = decl
	}
}

// WithServerWorkflowAuth guards the workflow/control API (/v1/workflows,
// /v1/executions/*) behind a bearer authenticator. Without it those routes
// accept every caller, and that API registers definitions and seeds
// executions — an unauthenticated remote code-execution surface, since a
// submitted workflow runs on every connected runner.
//
// require makes a nil authenticator a construction error rather than an open
// API. Pass it whenever the token is sourced from configuration: an env var
// that resolves to empty otherwise yields a silently open server from a config
// that reads as authenticated.
//
// WithServerPrincipalAuth supersedes this for callers that want per-operation
// authorization with audit; this is the bearer-only path, and the one to use
// when the host program already authenticates its callers upstream.
func WithServerWorkflowAuth(auth apiserver.WorkflowAuthenticator, require bool) ServerOption {
	return func(c *serverConfig) {
		c.workflowAuth = auth
		c.requireWorkflowAuth = require
	}
}

// WithServerTracer installs the OTel tracer used for HTTP middleware and
// distributed trace propagation into dispatched tasks. Without one the
// embedded server is a gap in the trace: the caller's span ends at the request
// and the runner's begins with no parent.
//
// The tracer provider's lifecycle stays with the host program — it owns a
// process-global exporter and a shutdown that must outlive the server's
// context, which is why this takes a tracer rather than provider config.
func WithServerTracer(t tracing.Tracer) ServerOption {
	return func(c *serverConfig) { c.tracer = t }
}

// WithServerConcurrency bounds how many tasks the backend dispatches at once.
// Zero (the default) leaves the backend's own default in place.
func WithServerConcurrency(n int) ServerOption {
	return func(c *serverConfig) { c.concurrency = n }
}

// WithServerLeaseTTL sets how long a dispatched task lease stays valid before
// the LeaseSweeper treats the runner holding it as crashed and re-queues the
// task. Zero (the default) keeps engine.DefaultLeaseTTL (60s).
//
// The TTL is a two-sided bound and neither side has a universally right
// answer, which is why it is configurable rather than fixed. It is the delay
// before a crashed runner's work becomes available again, so a deployment that
// wants fast recovery pushes it down. It is also the window a live runner has
// to renew, so a deployment with tasks that stall — a slow HTTP call, a large
// artifact upload — must push it up: below the slowest legitimate task the
// sweeper preempts work that is still running and the node executes twice.
//
// The engine renews a lease well before its deadline, so the TTL bounds
// recovery latency, not the runner's renewal interval.
func WithServerLeaseTTL(d time.Duration) ServerOption {
	return func(c *serverConfig) { c.leaseTTL = d }
}

// WithServerDeadQueuedAssignmentReap tunes the LeaseSweeper's dead-queued-
// assignment reaper: 'queued' assignments whose execution is gone are removed
// from the runner directory at this cadence, up to batch per pass. Zero values
// keep the sweeper defaults (5m, 4096).
//
// The rate is an availability knob, not just housekeeping. Such entries can
// never be claimed — the execution they name no longer exists — but every
// runner's claim scan still walks past them on the way to live work, and they
// accumulate in front of the live entries. A pass rate below the arrival rate
// of dead entries grows that unclaimable prefix without bound, and every resume
// position that resets to the head (a queue shrink does that) must cross it
// again. Raise the batch — or shorten the period — when the assignment queue
// grows despite a healthy claim rate; the cost is Redis load per pass on shared
// state.
func WithServerDeadQueuedAssignmentReap(period time.Duration, batch int) ServerOption {
	return func(c *serverConfig) {
		c.deadQueuedReapPeriod = period
		c.deadQueuedReapBatch = batch
	}
}

// WithServerAssignmentQueueLanes enables node-type queue lanes in the runner
// directory: each listed routing node type gets its own assignment queue, so a
// runner serving one node type no longer queues behind work it cannot claim —
// the queue-latency fix for a high-volume type sharing one queue with a large
// low-volume fleet. Names must match Routing.NodeType exactly.
//
// Rollout: configure the lanes and write in control.LaneWriteDual first — both
// a lane copy and the legacy copy are written, so readers still on older builds
// see the work too — and move to control.LaneWriteLaneOnly only once every
// reader understands lanes. An empty list (the default) keeps the legacy single
// queue; an unrecognized mode falls back to legacy-only.
func WithServerAssignmentQueueLanes(lanes []string) ServerOption {
	return func(c *serverConfig) {
		c.assignmentQueueLanes = append([]string(nil), lanes...)
	}
}

// WithServerAssignmentQueueLaneWriteMode selects which queue keys a newly
// enqueued assignment is offered to while lanes are configured; see
// WithServerAssignmentQueueLanes for the rollout order.
func WithServerAssignmentQueueLaneWriteMode(mode control.LaneWriteMode) ServerOption {
	return func(c *serverConfig) {
		c.assignmentQueueLaneWriteMode = mode
	}
}

// WithServerEntryNamespaces declares the namespace set whose entry activations
// this server's control-plane reconciler owns and whose supplies the heartbeat
// hinter enumerates. Unset (the default) keeps the single-namespace behavior:
// both fall back to {namespace.Default}, exactly as before this option
// existed.
//
// Set it when the embedder registers workflows outside the default namespace.
// A workflow in a namespace the reconciler does not own is never assigned a
// live runner — no runner is told to activate it, and the workflow silently
// never runs with nothing on the registration path reporting why. The hinter
// enumerates the same set (both consumers are fed from the one field this
// option fills), or heartbeat supply hints go missing for exactly those
// workflows. The runners meant to serve these namespaces must have declared
// them at registration (an empty declaration means default only).
func WithServerEntryNamespaces(ns []namespace.Namespace) ServerOption {
	return func(c *serverConfig) {
		c.entryNamespaces = append([]namespace.Namespace(nil), ns...)
	}
}

// WithServerNamespaces declares the namespace set this server owns on
// infrastructure it shares with other deployments (one MySQL, one Redis). It is
// the single switch behind deployment isolation: the leader lease, the
// maintenance sweeps, the queue names, the runner directory and the leader-gated
// workers (audit reconcile, runner-instance prune, workflow-activation
// projection) are all derived from it, so a process that owns {"local-dev"}
// neither contends for nor sweeps the state of a process that owns "default".
//
// The entry-activation namespaces follow the owned set unless
// WithServerEntryNamespaces narrows them; they may not name a namespace outside
// it, since that namespace would be activated here and swept elsewhere.
//
// Unset (the default) keeps every legacy key and queue name byte for byte, which
// is also what a set containing "default" produces: a default-owning process
// campaigns the same leader key as a v0.0.47 process, so the two exclude each
// other during a rolling upgrade. A set with two or more namespaces and no
// "default" is ambiguous and rejected by NewServer.
//
// Deployments sharing infrastructure must own disjoint sets; nothing at runtime
// detects an overlap.
func WithServerNamespaces(ns []namespace.Namespace) ServerOption {
	return func(c *serverConfig) {
		c.ownedNamespaces = append([]namespace.Namespace(nil), ns...)
	}
}

// executionDriftRepairConfig is WithServerExecutionDriftRepair's parameters.
// The worker's runtime dependencies (scanner, status reader, recorder, leader
// gate, namespaces, observer) are resolved by NewServer from the store and the
// control plane; only the policy knobs live here.
type executionDriftRepairConfig struct {
	period     time.Duration
	staleAfter time.Duration
	batch      int
	dryRun     bool
}

// WithServerExecutionDriftRepair turns on the durable-projection repair
// worker: it scans SQL execution rows that still read "running" after the
// staleness window and rewrites the ones whose authoritative Redis status is
// terminal.
//
// Redis is authoritative; the SQL row is a best-effort mirror. A projection
// write that failed (or a process that exited before issuing it) leaves the
// row stale forever, because the failed write is gone. This worker is the only
// path that reconciles those rows.
//
// It is OFF unless this option is supplied, because it writes to the durable
// store. The authority boundary is one-directional: only an explicitly
// terminal Redis status is copied. A non-terminal status is skipped (the row
// is behind, not wrong), and a missing status key is skipped too — the
// execution's retention window elapsed, and absence is not an outcome. dryRun
// classifies candidates and reports them without writing.
//
// Zero or negative period/staleAfter/batch keep the control defaults (1m, 5m,
// 256); batch is one scan page and is capped at control.MaxExecutionDriftBatch,
// because a sweep pages through candidates rather than reading one fixed
// window (an unrepairable row at the head of the order must not starve the rows
// behind it). The scan is scoped to WithServerNamespaces' owned set when one is
// declared, and leader-gated like the other maintenance workers. A store that
// does not implement store.ExecutionDriftScanner (an in-memory one) or a
// backend that does not implement engine.ExecutionStatusReader leaves the
// worker unbuilt; see Server.ExecutionDriftRepair to check.
func WithServerExecutionDriftRepair(period, staleAfter time.Duration, batch int, dryRun bool) ServerOption {
	return func(c *serverConfig) {
		c.executionDriftRepair = &executionDriftRepairConfig{
			period:     period,
			staleAfter: staleAfter,
			batch:      batch,
			dryRun:     dryRun,
		}
	}
}

// LeaderLockKey returns the Redis key under which a server owning ns campaigns
// for control-plane leadership. It exists so tests and tooling derive the key
// from the same rule the server uses instead of hard-coding the literal. The
// set is normalised the way the server does it (empty entries dropped,
// duplicates removed); a set with no usable entry derives the legacy key.
func LeaderLockKey(ns []namespace.Namespace) (string, error) {
	return distributed.LeaderLockKey(ns)
}

// WithServerOutboxDiscoveryPage sizes the durable outbox dispatcher's per-drain
// discovery page. Zero (the default) keeps engine.DefaultOutboxDiscoveryPage.
//
// The page is the dispatcher's discovery ceiling, and that ceiling is what
// decides whether the outbox keeps up with execution creation. Discovery walks
// the Redis keyspace with SCAN, whose COUNT counts keys EXAMINED rather than
// keys matched, so one drain reaches roughly page-over-total-keys of the ready
// backlog and a full cursor round trip takes keys-over-page drains. A keyspace
// that has outgrown the default therefore discovers ready work more slowly than
// the ingress creates it, and the backlog grows monotonically even though
// delivery itself is healthy — the symptom this option exists to fix.
//
// Raise it when xflow_outbox_ready stays high while
// xflow_outbox_drain_discovered is flat. The cost is scan load per tick: the
// page is keys examined per namespace per drain, and a drain flushes every
// execution the page yields. Only the Redis-backed server uses it; the
// in-memory backend discovers from a map and has no keyspace to page through.
func WithServerOutboxDiscoveryPage(page int) ServerOption {
	return func(c *serverConfig) { c.outboxDiscoveryPage = page }
}

// WithServerOutputCompression stores node outputs zstd-compressed in Redis. It
// is off by default.
//
// Node outputs are the largest values a workflow keeps in Redis — one per node —
// and in a pipeline that emits batches of records they are also highly
// redundant, so compressing them shrinks the keyspace several-fold for
// negligible CPU. The compressed form never leaves the store: node handlers and
// every other reader are handed the plain output map.
//
// Reads do not depend on this setting in either direction, because the store
// recognises a compressed value by its frame header. That is what makes the
// rollout safe — ship the code everywhere, then turn this on — and what makes
// turning it back off a no-op rather than a migration. Turn it on only once
// every process that reads this Redis can decode a frame. See
// rstate/output_codec.go.
func WithServerOutputCompression(enabled bool) ServerOption {
	return func(c *serverConfig) { c.outputCompression = enabled }
}

// WithServerKafkaQueue carries tasks over Kafka instead of the default Asynq.
// Without this option the server uses Asynq, exactly as before.
//
// Redis stays the scheduling authority — execution state, the durable outbox
// and task leases all remain there, and Kafka only carries the tasks — so the
// server still needs ServerConfig.RedisAddr or RedisConfig. Setting this option
// on a server with neither makes NewServer return an error rather than
// silently running the in-memory backend, which has no task transport to
// replace.
//
// Every process of one deployment must select the same transport, and tasks
// already waiting in Asynq queues are not moved to Kafka when a running
// deployment switches over; drain them first. Runners are unaffected: they
// receive work from the server over the runner protocol and never touch the
// task queue.
//
// The configuration is validated, and the deployment's topics are checked (and
// created when KafkaConfig.CreateTopics is set), while the server's backend is
// built, so an invalid configuration or an unreachable broker fails NewServer.
// See distributed.WithKafkaQueue for the full contract.
func WithServerKafkaQueue(cfg distributed.KafkaConfig) ServerOption {
	return func(c *serverConfig) { c.kafkaQueue = &cfg }
}

// WithServerBlob keeps batch items above BlobConfig.InlineMax in a blob store
// instead of in Redis, and runs a collector that reclaims blobs nothing
// references any more. Without this option the server behaves exactly as
// before.
//
// The blob layer extends the durable Redis-backed mode, so the server still
// needs ServerConfig.RedisAddr or RedisConfig and a ServerConfig.Store. Setting
// this option on a server with no Redis makes NewServer return an error rather
// than silently running the in-memory backend, which has no blob layer.
//
// BlobConfig.Store and BlobConfig.Index are built by the caller. Enabled stays
// false unless set, and while it is false the server only reads references that
// already exist. When the server has a metrics registry and BlobConfig.Observer
// is nil, the metrics adapter is installed; the configuration passed in is
// copied and never modified. See distributed.WithBlobStore for the full
// contract.
func WithServerBlob(cfg distributed.BlobConfig) ServerOption {
	return func(c *serverConfig) { c.blob = &cfg }
}

// WithServerQueueBackpressure bounds how many tasks may sit in each asynq
// queue before the server stops offering more work to it: once a task's own
// queue holds maxDepth pending+active tasks, the outbox flush receives
// engine.ErrQueueFull, keeps the remaining intent durable in the outbox, and
// resumes on a later drain. maxDepth <= 0 (the default) disables the bound.
//
// The bound is sampled, not exact, and sampleInterval sets the cadence
// (<= 0 means one second). Sampling fails open — an unreadable queue admits —
// so a Redis problem degrades into no backpressure rather than a producer that
// refuses to deliver. It applies to the outbox flush only; Submit's enqueue
// still blocks by design, because it has no durable intent behind it.
//
// This is an availability guard, not a throughput knob: it exists so a fan-out
// wider than the broker queue cannot park every queue worker inside a blocking
// enqueue they alone could relieve. Set it above the queue depth the consumer
// pool normally sustains, so ordinary bursts are not throttled; it only needs
// to catch the unbounded fan-out case. Ignored by the in-memory backend, whose
// lane buffer is already bounded.
func WithServerQueueBackpressure(maxDepth int, sampleInterval time.Duration) ServerOption {
	return func(c *serverConfig) {
		c.queueMaxDepth = maxDepth
		c.queueDepthInterval = sampleInterval
	}
}

// WithServerRunnerMetricsProxy accepts metrics pushed by runners and merges
// them into this server's /metrics.
//
// This is for runners that cannot be scraped — a runner in another network
// domain, which is also the runner least likely to be listening on a metrics
// port. Without it their metrics are simply absent rather than reported as
// missing. Only the HTTP transport can report; a gRPC runner ignores it.
//
// The reporting cadence is a separate option: see
// WithServerRunnerMetricsInterval.
func WithServerRunnerMetricsProxy() ServerOption {
	return func(c *serverConfig) {
		c.enableRunnerMetricsProxy = true
	}
}

// WithServerRunnerMetricsInterval pushes a reporting cadence to runners on
// every heartbeat response. Zero leaves each runner on its own default;
// negative suspends reporting fleet-wide without restarting anything.
//
// Independent of WithServerRunnerMetricsProxy, because the control plane
// annotates heartbeat responses whether or not the inbox is enabled — the
// suspend case is precisely the one an operator reaches for when the proxy is
// off, and binding the two would make it unreachable.
func WithServerRunnerMetricsInterval(d time.Duration) ServerOption {
	return func(c *serverConfig) { c.runnerMetricsInterval = d }
}

// WithServerManagement registers the privileged operator API
// (/v1/management/*), including runner inspection and runner drain/resume.
// It is opt-in because it is not part of the workflow API.
func WithServerManagement() ServerOption {
	return func(c *serverConfig) { c.enableManagement = true }
}

// WithServerSupplyKeyRotation sets how often the supply transport key rotates.
// Zero (the default) adopts the apiserver's own default; negative disables
// rotation.
func WithServerSupplyKeyRotation(d time.Duration) ServerOption {
	return func(c *serverConfig) { c.supplyKeyRotation = d }
}

// WithServerDiagnosticSnapshots toggles opt-in node resolved-input and
// attempt-history snapshots on the server engine. Off by default.
func WithServerDiagnosticSnapshots(enabled bool) ServerOption {
	return func(c *serverConfig) { c.diagnosticSnapshots = enabled }
}

// WithServerResumeCallbackKey sets the HMAC-SHA256 signing key for one-time
// resume callback URLs (>= 16 bytes; copied so callers cannot mutate it).
func WithServerResumeCallbackKey(key []byte) ServerOption {
	return func(c *serverConfig) { c.resumeCallbackKey = append([]byte(nil), key...) }
}

// WithServerPublicBaseURL sets the externally reachable base URL used when
// minting one-time resume callback URLs.
func WithServerPublicBaseURL(base string) ServerOption {
	return func(c *serverConfig) { c.publicBaseURL = base }
}

// WithServerArtifactValidator registers the check POST /v1/artifacts runs on the
// first 64 KiB of an upload of the given kind ("script" or "native") before it
// is stored; a non-nil error rejects the upload with 422 and its message. The
// server cannot know what a native binary is, so the host supplies the check:
// cmd/server passes ext/native's ELF header validation. A native upload is
// refused (501) while no validator is registered for it, so native artifacts
// are never accepted unchecked. Later calls for the same kind replace earlier
// ones.
func WithServerArtifactValidator(kind string, validate func(head []byte) error) ServerOption {
	return func(c *serverConfig) {
		if c.artifactValidators == nil {
			c.artifactValidators = map[string]apiserver.ArtifactValidator{}
		}
		c.artifactValidators[kind] = validate
	}
}

// WithServerNodeDescriptors declares node types the server knows and validates
// without hosting their handlers. They appear in GET /v1/node-types and their
// params are checked when a workflow is registered or validated, but nothing is
// added to the node registry and the server needs none of the runtime the node
// runs on. cmd/server declares native.Descriptors() this way: xflow.native only
// executes on runners that advertise it.
func WithServerNodeDescriptors(descriptors ...types.Descriptor) ServerOption {
	return func(c *serverConfig) { c.nodeDescriptors = append(c.nodeDescriptors, descriptors...) }
}

// WithServerHTTPMiddleware wraps the server's HTTP handler, outermost first.
//
// The management API is the case that needs it: /v1/management/* is registered
// by its own module and does not consult the workflow authenticator, so
// enabling management without wrapping it in
// apiserver.ManagementAuthMiddleware exposes leader identity, runner status and
// execution lookup to every caller that can reach the port. Liveness probes
// (/healthz, /readyz) stay open — the middleware only guards the management
// paths.
func WithServerHTTPMiddleware(mw ...func(http.Handler) http.Handler) ServerOption {
	return func(c *serverConfig) { c.middleware = append(c.middleware, mw...) }
}

// Server is the embeddable xflow control-plane server: it accepts workflow
// submissions and dispatches node execution to remote runners over the
// Runner Protocol. It does not execute node handlers itself.
//
// Mount Handler() into a host program's own http.Server / http.ServeMux, or
// serve it directly via Run. Call Start before serving traffic and Shutdown
// when the host program is stopping.
type Server struct {
	api        *apiserver.APIServer
	logger     engine.Logger
	sdkEngine  *Engine
	supplies   store.Supplies
	artifacts  *store.ArtifactStore
	reconciler *control.AuditReconcileWorker
	drift      *control.ExecutionDriftWorker
	// reconcileOnce keeps the worker to a single goroutine when a caller uses
	// both Start and Run, or calls either twice.
	reconcileOnce sync.Once
	// driftOnce is reconcileOnce's counterpart for the execution drift repair
	// worker; the two workers start independently.
	driftOnce sync.Once
	// claimNow is CanClaim's clock. Nil means time.Now; tests set it to age
	// every registered runner past the liveness window without sleeping.
	claimNow func() time.Time
}

// NewServer creates an embeddable control-plane server. RedisAddr empty means
// an in-memory backend (no external dependency, single process only).
//
// The server delegates to service/apiserver.APIServer so it exposes the same
// module surface (Runner Protocol + workflow/control API) as cmd/server.
//
// Callers must declare a runner-protocol auth posture: either WithServerAuth
// with a real control.Authenticator, or WithServerInsecureNoRunnerAuth to run
// without one on purpose. NewServer returns ErrRunnerAuthPostureUndeclared
// otherwise — the runner protocol's claim/heartbeat/complete routes carry no
// other authentication, so omitting WithServerAuth used to be the whole of a
// silent "accept every runner" decision.
//
// Example:
//
//	auth, err := control.NewStaticTokenAuthenticator("runner-", runnerToken, []string{"default"}, []string{"*"})
//	if err != nil { ... }
//	srv, err := xflow.NewServer(
//		xflow.ServerConfig{RedisAddr: "localhost:6379"},
//		xflow.WithServerAuth(auth))
//	if err != nil { ... }
//	if err := srv.Start(ctx); err != nil { ... }
//	mux.Handle("/xflow/", srv.Handler())
//	defer srv.Shutdown(ctx)
func NewServer(cfg ServerConfig, opts ...ServerOption) (*Server, error) {
	sc := &serverConfig{}
	for _, o := range opts {
		o(sc)
	}
	// Enrollment is a third valid posture, alongside a configured Authenticator
	// and the explicit insecure escape hatch: an enroll-only deployment (no
	// runners.yaml, no static token) authenticates every runner through
	// enroll-issued identities once control.NewControlPlane composes them in,
	// so failing this gate on such a deployment would make it impossible to
	// start at all despite having real runner auth. control.EnrollDeclared is
	// the same predicate control.NewControlPlane uses to decide whether to
	// compose — deliberately not a local `!= nil && != nil` here, so this gate
	// and that composition cannot drift apart on what "enrollment is on" means.
	enrollDeclared := control.EnrollDeclared(sc.registrationCodes, sc.issuedIdentities)
	if !control.IsConfigured(sc.auth) && !sc.insecureNoRunnerAuth && !enrollDeclared {
		return nil, ErrRunnerAuthPostureUndeclared
	}
	// Deliberately asymmetric with the check above: this one asks "did the
	// caller pass two contradictory options", not "is the declared posture
	// secure", so it must keep firing on sc.auth != nil (including the
	// DisabledAuthenticator{} sentinel) rather than control.IsConfigured(sc.auth).
	// WithServerAuth(DisabledAuthenticator{}) + WithServerInsecureNoRunnerAuth()
	// is still two postures declared at once and must stay rejected; swapping
	// this to IsConfigured would let that contradiction through.
	if sc.auth != nil && sc.insecureNoRunnerAuth {
		return nil, errors.New("xflow: WithServerAuth and WithServerInsecureNoRunnerAuth are mutually exclusive")
	}
	// insecureNoRunnerAuth is purely a posture declaration — it has no effect
	// beyond this check and the one above (control.EnrollDeclared already
	// decides what actually gets composed into the runner-protocol
	// authenticator). So WithServerEnroll(...) + WithServerInsecureNoRunnerAuth()
	// does not fail loudly: control.NewControlPlane still composes the
	// issued-identity authenticator and the server ends up enroll-only, a
	// stricter outcome than the caller asked for, not a hole. But that is
	// exactly backwards from every other contradiction this function catches
	// — it silently resolves to a narrower posture at runtime instead of
	// failing at startup, and a runner meant to ride in on
	// WithServerInsecureNoRunnerAuth() alone starts getting rejected once
	// requests actually arrive, not when the process comes up. Reject the
	// combination here so the caller finds out at startup instead.
	if enrollDeclared && sc.insecureNoRunnerAuth {
		return nil, errors.New("xflow: WithServerEnroll and WithServerInsecureNoRunnerAuth are mutually exclusive")
	}

	apiCfg := buildServerAPIConfig(cfg, sc)
	// The management module is registered through an apiserver Option rather
	// than a Config field, so it is forwarded here instead of in
	// buildServerAPIConfig.
	var apiOpts []apiserver.Option
	if sc.enableManagement {
		apiOpts = append(apiOpts, apiserver.WithManagement())
	}
	if len(sc.middleware) > 0 {
		apiOpts = append(apiOpts, apiserver.WithHTTPMiddleware(sc.middleware...))
	}
	api, err := apiserver.New(apiCfg, apiOpts...)
	if err != nil {
		return nil, err
	}
	return &Server{
		api:        api,
		logger:     sc.logger,
		sdkEngine:  newNonOwningEngineFacade(api.Engine(), api.Backend()),
		supplies:   apiCfg.Supplies,
		artifacts:  sc.artifacts,
		reconciler: newAuditReconciler(cfg.Store, api, sc),
		drift:      newExecutionDriftRepairWorker(cfg.Store, api, sc),
	}, nil
}

// newAuditReconciler builds the crash-safe audit reconcile worker, or returns
// nil when there is nothing to reconcile against.
//
// The worker settles admissions that were audited before execution and then
// lost their outcome row to a process exit — a crash between a successful
// mutation and its outcome append. It never re-executes anything: it probes
// authoritative state (the control-plane backend's StateStore) and appends the
// outcome that state implies, idempotently.
//
// It is built here rather than left to the caller because its three
// dependencies are all internal to the server: the store's reconcile
// capability, the backend's StateStore, and the leader gate. A caller who
// passed a durable audit sink and no reconciler got pending rows that nothing
// would ever settle, which is visible only by querying the audit table.
//
// nil is returned when the store is absent or does not implement the reconcile
// scans — in both cases there are no durable admissions to settle, so a worker
// would scan nothing. Callers that require one (production) should check.
//
// The "can this store be reconciled" question is answered by
// apiserver.AuditReconcilable, the same predicate the production posture gate
// uses. One function, two call sites: a server that passed the gate and then
// built no worker would have a pending-audit backlog nothing ever drains, and
// each site would consider itself correct.
func newAuditReconciler(st store.Store, api *apiserver.APIServer, sc *serverConfig) *control.AuditReconcileWorker {
	if !apiserver.AuditReconcilable(st) {
		return nil
	}
	ar, ok := st.(store.AuditReconciler)
	if !ok {
		return nil
	}
	cfg := control.AuditReconcileConfig{
		Logger: sc.logger,
		// Leader-gated so only one replica scans. Idempotent appends make a
		// leader switch safe; the gate is about not doing the work N times.
		Elector: leaderGate(api.IsLeader),
		// The audit table is shared like the rest of the infrastructure: a
		// dedicated deployment must settle only the admissions of the
		// namespaces it owns, not probe another deployment's.
		Namespaces: sc.ownedNamespaces,
	}
	if sc.metrics != nil {
		cfg.Observer = metrics.NewReconcileMetrics(sc.metrics)
	}
	return control.NewAuditReconcileWorker(ar, control.NewExecutionAuthority(api.Backend().State()), cfg)
}

// newExecutionDriftRepairWorker builds the durable-projection repair worker,
// or returns nil when it is not configured or a capability is missing.
//
// The capability question is answered once, here, by type assertion — the same
// shape newAuditReconciler uses for its reconcile scans. A worker built without
// a scanner would scan nothing; one built without an authoritative status
// reader would write nothing. In both cases the option still "looks wired", so
// nil is the honest answer and Server.ExecutionDriftRepair reports it.
//
// The worker's writes are the reason it is opt-in (WithServerExecutionDriftRepair
// sets executionDriftRepair): unlike the audit reconciler, which settles a
// backlog that would otherwise be stuck, this one rewrites rows in the durable
// store, so enabling it is an operator decision.
func newExecutionDriftRepairWorker(st store.Store, api *apiserver.APIServer, sc *serverConfig) *control.ExecutionDriftWorker {
	if st == nil || sc.executionDriftRepair == nil || api == nil || api.Backend() == nil {
		return nil
	}
	scanner, ok := st.(store.ExecutionDriftScanner)
	if !ok {
		return nil
	}
	statuses, ok := api.Backend().State().(engine.ExecutionStatusReader)
	if !ok {
		return nil
	}
	cfg := control.ExecutionDriftConfig{
		Period:     sc.executionDriftRepair.period,
		StaleAfter: sc.executionDriftRepair.staleAfter,
		Batch:      sc.executionDriftRepair.batch,
		DryRun:     sc.executionDriftRepair.dryRun,
		// The durable table is shared like the rest of the infrastructure: a
		// dedicated deployment must repair only the projections of the
		// namespaces it owns.
		Namespaces: sc.ownedNamespaces,
		// Leader-gated so one replica scans and writes; the rewrite is
		// idempotent, so a leader switch is safe.
		Elector: leaderGate(api.IsLeader),
		Logger:  sc.logger,
	}
	if sc.metrics != nil {
		cfg.Observer = metrics.NewExecutionDriftMetrics(sc.metrics)
	}
	return control.NewExecutionDriftWorker(scanner, statuses, st, cfg)
}

// leaderGate adapts APIServer.IsLeader to control.LeaderGate without requiring
// the apiserver to implement the full elector surface.
type leaderGate func() bool

func (g leaderGate) IsLeader() bool {
	if g == nil {
		return false
	}
	return g()
}

// buildServerAPIConfig translates the SDK's config plus options into the
// apiserver config. It is separate from NewServer so the resulting posture can
// be asserted directly: several of its fields have no observable effect until a
// runner fetches a supply or an unauthenticated caller reaches a route, and a
// test that has to stand up both halves to notice a downgrade is a test that
// will not be written for the next field.
func buildServerAPIConfig(cfg ServerConfig, sc *serverConfig) apiserver.Config {
	// Resolve the supply store: cfg.Store satisfies store.Supplies when non-nil.
	var supplies store.Supplies
	if cfg.Store != nil {
		supplies = cfg.Store
	}
	// The same store satisfies the schedule overlay contract when the backend
	// has one (sqlstore does; the in-memory dev store does too). No trigger host
	// is wired here: this process serves the control plane, and the triggers are
	// hosted by runners (or by an embedded engine), so the overlays this server
	// stores are read by whoever hosts the workflow — see control.ScheduleManager
	// and apiserver.Config.Schedules. The manager is nil when the store has no
	// overlay support, and the routes then answer 501 rather than pretending the
	// resource does not exist.
	var overrides store.ScheduleOverrideStore
	if s, ok := cfg.Store.(store.ScheduleOverrideStore); ok {
		overrides = s
	}
	schedules := control.NewScheduleManager(control.ScheduleManagerConfig{Overrides: overrides})

	return apiserver.Config{
		RedisAddr:                   cfg.RedisAddr,
		RedisConfig:                 cfg.RedisConfig,
		Store:                       cfg.Store,
		Supplies:                    supplies,
		Schedules:                   schedules,
		Artifacts:                   sc.artifacts,
		Auth:                        sc.auth,
		RegistrationCodes:           sc.registrationCodes,
		IssuedIdentities:            sc.issuedIdentities,
		RunnerPools:                 sc.runnerPools,
		RunnerInstanceIdleTTL:       sc.runnerInstanceIdleTTL,
		RunnerInstancePruneInterval: sc.runnerInstancePruneInterval,
		TrustedProxies:              sc.trustedProxies,
		IdentityTTL:                 sc.identityTTL,
		EnrollmentRunnerIDPrefix:    sc.enrollmentRunnerIDPrefix,
		RegistrationCodeTTL:         sc.registrationCodeTTL,
		WorkflowAuth:                sc.workflowAuth,
		RequireWorkflowAuth:         sc.requireWorkflowAuth,
		PrincipalAuth:               sc.principalAuth,
		Authorizer:                  sc.authorizer,
		AuditSink:                   sc.auditSink,

		// Production posture. Off unless WithServerProduction was passed, so
		// embedders and tests that never declare it are untouched.
		Production:            sc.production,
		ProductionDeclaration: sc.productionDecl,

		Logger:          sc.logger,
		Metrics:         sc.metrics,
		ParamValidation: sc.paramValidation,
		APILimits:       sc.apiLimits,
		HTTPAddr:        sc.httpAddr,
		GRPCAddr:        sc.grpcAddr,
		MetricsAddr:     sc.metricsAddr,
		MetricsPath:     sc.metricsPath,
		TLS:             sc.tls,
		Tracer:          sc.tracer,
		Concurrency:     sc.concurrency,
		LeaseTTL:        sc.leaseTTL,

		DeadQueuedAssignmentReapPeriod: sc.deadQueuedReapPeriod,
		DeadQueuedAssignmentReapBatch:  sc.deadQueuedReapBatch,
		AssignmentQueueLanes:           sc.assignmentQueueLanes,
		AssignmentQueueLaneWriteMode:   sc.assignmentQueueLaneWriteMode,
		EntryNamespaces:                sc.entryNamespaces,
		OwnedNamespaces:                sc.ownedNamespaces,

		OutboxDiscoveryPage: sc.outboxDiscoveryPage,

		OutputCompression: sc.outputCompression,
		KafkaQueue:        sc.kafkaQueue,
		Blob:              sc.blob,

		QueueMaxDepth:            sc.queueMaxDepth,
		QueueDepthSampleInterval: sc.queueDepthInterval,

		EnableRunnerMetricsProxy: sc.enableRunnerMetricsProxy,
		RunnerMetricsInterval:    sc.runnerMetricsInterval,
		// Unconditional, and deliberately not an option. This encrypts supply
		// content on the server→runner hop, which is the hop that crosses a
		// network boundary and the content that carries credentials. It is
		// independent of at-rest encryption: at-rest needs a master key, this
		// does not, so there is no configuration a caller could be missing that
		// would justify leaving it off — only the chance of forgetting to turn
		// it on. cmd/server sets it the same way for the same reason.
		EnableSupplyEncryption:  true,
		SupplyKeyRotationPeriod: sc.supplyKeyRotation,
		DiagnosticSnapshots:     sc.diagnosticSnapshots,
		ResumeCallbackKey:       append([]byte(nil), sc.resumeCallbackKey...),
		PublicBaseURL:           sc.publicBaseURL,
		ArtifactValidators:      sc.artifactValidators,
		NodeDescriptors:         sc.nodeDescriptors,
	}
}

// Reconciler returns the crash-safe audit reconcile worker, or nil when no
// durable audit store is configured (nothing to reconcile against).
//
// Start already runs it in the background, so a caller needs this only to
// assert its presence — production must not run with a durable audit sink and
// no reconciler — or to drive a sweep explicitly via ReconcileOnce.
func (s *Server) Reconciler() *control.AuditReconcileWorker { return s.reconciler }

// ExecutionDriftRepair returns the durable execution-projection repair worker,
// or nil when WithServerExecutionDriftRepair was not supplied or the store /
// backend lacks the capabilities it needs (store.ExecutionDriftScanner and
// engine.ExecutionStatusReader).
//
// Start already runs it in the background, so a caller needs this only to
// assert its presence — an operator who passed the option and got nil has a
// store that cannot be scanned and should know before drift accumulates — or
// to drive a sweep explicitly via ReconcileOnce.
//
// Do not call ReconcileOnce by hand while Run is active: both advance the
// worker's sweep cursor, which is documented as not concurrency-safe, so a
// manual sweep alongside the background loop is a data race. Stop the Server
// (or never Start it) before driving a sweep yourself.
func (s *Server) ExecutionDriftRepair() *control.ExecutionDriftWorker { return s.drift }

// MetricsHandler returns the Prometheus exposition handler: this server's own
// metrics merged with the snapshots runners have reported (see
// WithServerRunnerMetricsProxy; without it only the server's own metrics are
// served).
//
// Like net/http/pprof, it authenticates nothing. WithServerMetricsAddr serves
// the same handler on a separate unauthenticated listener; a host that wants
// the data behind its own access control mounts this on its own router
// instead, and owns the path and the authorization decision.
func (s *Server) MetricsHandler() http.Handler { return s.api.MetricsHandler() }

// RunnerMetricsHandler serves only the snapshots runners have reported, each
// series carrying the authenticated runner_id. It answers 503 unless
// WithServerRunnerMetricsProxy is set. Same authorization contract as
// MetricsHandler: none, the host decides.
func (s *Server) RunnerMetricsHandler() http.Handler { return s.api.RunnerMetricsHandler() }

// Handler returns the HTTP Runner Protocol + workflow submission/query API.
func (s *Server) Handler() http.Handler { return s.api.Handler() }

// Engine returns a non-owning SDK facade over this Server's already-assembled
// core, backend runtime, handler registry, workflow registry, and state store.
// It neither starts nor stops dispatchers, consumers, registries, or other
// Server-owned resources; Server remains their lifecycle owner.
//
// Engine is for trusted in-process host code only. It bypasses the HTTP
// authentication and authorization boundary and is not a replacement for
// configuring HTTP authentication on Server.
func (s *Server) Engine() *Engine { return s.sdkEngine }

// ControlServer returns this embedded server's runner-protocol server. Pair it
// with WithRunnerControlPlane to run an embedded runner over the in-process
// transport instead of loopback HTTP:
//
//	srv, err := xflow.NewServer(...)
//	r, err := xflow.NewRunner(xflow.RunnerConfig{Transport: xflow.RunnerTransportInProc},
//		xflow.WithRunnerControlPlane(srv.ControlServer()))
//
// It does not transfer lifecycle ownership; Server remains the lifecycle owner.
func (s *Server) ControlServer() *control.Server { return s.api.ControlServer() }

// TLSReloader returns the live TLS material holder installed once Run starts
// the transports, or nil when TLS was never configured (plaintext) or Run has
// not started yet. A caller (typically a host process's SIGHUP handler) uses
// the returned value's Reload method to re-read the certificate/key/client-CA
// files without restarting the listener. Transparent passthrough to the
// underlying APIServer; see apiserver.TLSReloader.Reload.
func (s *Server) TLSReloader() *apiserver.TLSReloader { return s.api.TLSReloader() }

// Start begins dispatching queued tasks to runners and starts background
// maintenance (lease sweeping, leader election, audit reconciliation, and the
// opt-in execution drift repair). Does not block.
//
// The audit reconcile worker runs here rather than being left to the caller: a
// worker that is constructed and never driven settles nothing while reading as
// wired from every angle a caller can check. The execution drift repair worker
// is driven the same way, for the same reason. Both stop when ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {
	if err := s.api.Start(ctx); err != nil {
		return err
	}
	s.startReconciler(ctx)
	s.startExecutionDriftRepair(ctx)
	return nil
}

// Shutdown stops background maintenance and releases backend resources.
func (s *Server) Shutdown(ctx context.Context) error { return s.api.Shutdown(ctx) }

// IsLeader reports whether this Server replica currently holds leadership.
// Single-replica in-memory deployments always report true. Useful for health
// checks and observability in multi-replica Redis-backed deployments.
func (s *Server) IsLeader() bool { return s.api.IsLeader() }

// SupplyObserved returns the sink of runner-reported applied supply hashes, or
// nil when the Server was built without a supply store.
//
// This is how an embedder answers "has runner X actually loaded the content I
// just published": compare the hash here against the ContentHash returned by
// GetSupply for the same supply. Both are the same string.
//
// The inner key is the supply's (namespace, name) identity — not the resource
// name, and not the node name alone: two namespaces may each declare a supply
// node of the same name, and they are two supplies. Record is whole-replacement
// rather than merge, and leader failover legitimately clears the state — surface
// it as information, never as a precondition for publishing.
func (s *Server) SupplyObserved() control.SupplyObservedSink { return s.api.SupplyObserved() }

// RegisterGRPC registers the Runner Protocol gRPC service onto g, matching
// the service surface exposed by cmd/server. Optional: only needed when the
// host program owns its own grpc.Server.
//
// A host building its own grpc.Server must pass
// control.RunnerGRPCServerOptions() to grpc.NewServer, as Run does. Without
// them g keeps grpc-go's 4 MiB receive limit, rejecting a Register the HTTP
// transport accepts, and its unbounded send limit, so a message above what a
// runner accepts fails on the runner as an opaque ResourceExhausted rather
// than on the server.
func (s *Server) RegisterGRPC(g *grpc.Server) { s.api.RegisterGRPC(g) }

// Run starts the server's transports (gRPC, metrics, HTTP — whichever
// addresses were configured via WithServerHTTPAddr / WithServerGRPCAddr /
// WithServerMetricsAddr) and blocks until ctx is cancelled or a listener
// fails. On exit it drains in-flight requests and tears down the control
// plane. This is the self-hosting mode for callers that do not want to wire
// Handler() into their own http.Server.
func (s *Server) Run(ctx context.Context) error {
	// apiserver.Run calls the apiserver's own Start, not this type's, so the
	// background workers are started here too. Both entry points must drive
	// them: the self-hosting caller is the one that most resembles cmd/server,
	// and it would otherwise accumulate the same silent audit backlog — and,
	// when opted in, the same unrepaired projection drift.
	s.startReconciler(ctx)
	s.startExecutionDriftRepair(ctx)
	return s.api.Run(ctx)
}

// startReconciler runs the audit reconcile worker in the background, at most
// once per Server. Both Start and Run call it because neither is a superset of
// the other; Run reaches the apiserver's Start directly.
func (s *Server) startReconciler(ctx context.Context) {
	if s.reconciler == nil {
		return
	}
	s.reconcileOnce.Do(func() {
		go func() { _ = s.reconciler.Run(ctx) }()
	})
}

// startExecutionDriftRepair runs the durable-projection repair worker in the
// background, at most once per Server. It has its own sync.Once because it is
// independently optional: a server may have an audit reconciler and no drift
// repair, or the reverse.
func (s *Server) startExecutionDriftRepair(ctx context.Context) {
	if s.drift == nil {
		return
	}
	s.driftOnce.Do(func() {
		go func() { _ = s.drift.Run(ctx) }()
	})
}

// AddWorkflow registers a workflow built with Workflow(...) on this server, the
// in-process equivalent of POST /v1/workflows/register. It returns the
// server-assigned workflow ID.
//
// An embedded host holds its definition as a Go value and has no HTTP client
// pointed at itself, so without this it would have to serialize the definition
// and call its own handler over loopback. Registration goes through the same
// apiserver path the HTTP route takes, so both agree on the registry key, the
// definition hash and the entry-activation derivation.
//
// When an artifact store is configured (WithServerArtifacts), ScriptFile nodes
// are resolved first: their file contents are stored and the node rewritten to
// carry an artifact_digest, which is what a runner then fetches.
//
// A workflow carrying LocalNode handlers is rejected. A Server dispatches every
// node to a remote runner and executes nothing itself, so accepting one would
// register a workflow whose local nodes have no executor anywhere — it would
// register cleanly and then stall at the first such node.
//
// FAF workflows are also rejected. Their zero-persistence execution model is
// incompatible with this Server's durable registration and activation path.
//
// Re-registering an unchanged workflow succeeds and changes nothing. A
// definition that differs from the one already under the same name and version
// is answered with backend.ErrWorkflowConflict, which no retry can clear — use
// ReplaceWorkflow for a definition the host derives from its own configuration.
// Use IsRetryableRegistrationError to tell a conflict apart from a backend
// failure that is worth retrying; the two calls share the startup-registration
// contract documented on ReplaceWorkflow.
//
// AddWorkflow carries no editor_metadata parameter. WorkflowBuilder/NodeDef
// expose no position/UI/notes input to begin with (ADR-D4 D6), so there is
// nothing natural to plumb one through; editor_metadata is HTTP-only, set via
// POST/PUT /v1/workflows[/{id}] (service/apiserver).
func (s *Server) AddWorkflow(ctx context.Context, wf *WorkflowBuilder) (types.WorkflowID, error) {
	res, err := s.addWorkflow(ctx, wf, false)
	return res.ID, err
}

// ReplaceWorkflow is AddWorkflow, except that a DIFFERENT definition already
// registered under the same name and version is removed first rather than
// rejected as a conflict. Re-registering an unchanged workflow is still
// idempotent and removes nothing.
//
// Like AddWorkflow, ReplaceWorkflow carries no editor_metadata parameter; see
// the note on AddWorkflow. A replace driven by this embedded path always
// stores a nil EditorMetadata, which is a real change (and a new revision) if
// the record it replaces had a non-nil one.
//
// It is the call an embedded host makes when its workflow is built from its own
// configuration. Such a definition changes whenever the configuration does — a
// different Kafka topic, a rebuilt wasm guest, a new batch size — while its name
// and version stay put, and AddWorkflow answers that with a conflict the host
// cannot clear from inside its own process. The result is a host that fails to
// start on that boot and every boot after it, with the superseded definition
// still registered and its triggers still consuming.
//
// The replacement deactivates the old definition's entry units before removing
// it, so its triggers stop. Do not use it where several independent publishers
// share one workflow name: each would evict the others in turn.
//
// # Failing at startup is recoverable
//
// A registration that fails at startup is a recoverable condition, and retrying
// the same call is the supported response — this is a contract, not a
// suggestion, because the alternative a host reaches for by default is to give
// up and keep running:
//
//   - The calls are idempotent, so retrying is safe at any point. Presenting an
//     unchanged definition registers nothing, removes nothing, and re-derives
//     the workflow's entry activations. That last part is what makes a retry
//     finish a registration that failed halfway: a failure after the registry
//     write and before the activation projection leaves the record registered
//     with its entry activations unprojected, so its triggers are not yet
//     assigned to a runner, and the retry takes the identical-definition path
//     and projects them. Only a changed definition is removed and re-added.
//   - The SDK does not retry for you, and holds no timer or background worker
//     that would. Both calls are synchronous and return the backend's failure
//     unchanged, so the decision and the pacing stay with the host, which is the
//     only side that knows how long it can wait before serving traffic.
//   - Retry what a retry can fix. IsRetryableRegistrationError separates a
//     backend that was contended, unreachable or timed out (including the
//     context deadline a startup timeout produces) from a definition the
//     compiler rejected and a key another definition occupies; the latter two
//     return the same answer however often they are asked.
//   - A host that would rather not run half-started than retry may exit on the
//     first failure instead. What it must not do is neither: a process that
//     logs the failure and continues serves its own HTTP API with the xflow
//     feature off, and the only symptom is wherever the host serves xflow from —
//     in the case this contract was written for, its runner endpoint — answering
//     503 until the process is restarted.
//
// Every attempt is counted in xflow_workflow_registration_total{operation,
// outcome, namespace}, partitioned by that same taxonomy, so "the API is up but
// xflow is not registered" is a series an alert can read rather than a log line
// someone has to find.
//
// ReplaceWorkflow always clears any editor_metadata an earlier HTTP PUT
// stored for this (namespace, name, version): the embedded path carries no
// metadata input (WorkflowBuilder/NodeDef expose none, ADR-D4 D6), so every
// replace through it writes a nil EditorMetadata. Call
// ReplaceWorkflowWithMetadata instead to carry metadata through explicitly.
func (s *Server) ReplaceWorkflow(ctx context.Context, wf *WorkflowBuilder) (types.WorkflowID, error) {
	res, err := s.addWorkflow(ctx, wf, true)
	return res.ID, err
}

// RemoveWorkflow deregisters the workflow addressed by id — the embedded
// counterpart of DELETE /v1/workflows/{id}.
//
// The namespace comes from ctx exactly as on ListWorkflowVersions. Not-found is
// backend.ErrWorkflowNotFound, which callers that treat "already gone" as
// success should check with errors.Is. The desired entry activations are
// cleared before the registry record is removed (see APIServer.RemoveWorkflow),
// so a partially failed removal is retryable and never leaves a Desired
// activation behind that the reconciler would keep delivering.
func (s *Server) RemoveWorkflow(ctx context.Context, id types.WorkflowID) error {
	if id == "" {
		return backend.ErrWorkflowNotFound
	}
	return s.api.RemoveWorkflow(ctx, namespace.FromContext(ctx), id)
}

// RemoveWorkflowByName is RemoveWorkflow for a host that knows the identity it
// registered under — the (name, version) pair it derives from its own
// configuration — but not the server-issued id. version must be the value that
// was registered; a builder that never calls Version registers under "v1".
//
// Resolution is scoped to ctx's namespace, so a workflow carrying the same
// name in another namespace is reported as backend.ErrWorkflowNotFound.
func (s *Server) RemoveWorkflowByName(ctx context.Context, name, version string) error {
	if name == "" || version == "" {
		return backend.ErrWorkflowNotFound
	}
	return s.api.RemoveWorkflowByName(ctx, namespace.FromContext(ctx), name, version)
}

// ReplaceWorkflowWithMetadata is ReplaceWorkflow, additionally carrying an
// explicit editor_metadata sibling through to the stored record instead of
// clearing it. A nil metadata behaves exactly like ReplaceWorkflow (clears
// whatever was stored). This is the SDK's explicit opt-in counterpart to
// ReplaceWorkflow's documented clear-on-replace behavior; it does not change
// that behavior for callers who keep using ReplaceWorkflow.
//
// Unlike HTTP PUT /v1/workflows/{id}, which replaces by path ID and may
// rename the record, this resolves by (namespace, name, version) like every
// other embedded registration path and, on a real change, mints a new ID
// (see ReplaceWorkflow's doc comment above for that distinction).
func (s *Server) ReplaceWorkflowWithMetadata(ctx context.Context, wf *WorkflowBuilder, metadata *types.WorkflowEditorMetadata) (types.WorkflowID, error) {
	res, err := s.addWorkflowWithMetadata(ctx, wf, metadata)
	return res.ID, err
}

// WorkflowRegistration is what AddWorkflowWithReport and
// ReplaceWorkflowWithReport return: the workflow ID plus the non-fatal
// diagnostics AddWorkflow and ReplaceWorkflow only log.
type WorkflowRegistration struct {
	ID types.WorkflowID
	// Warnings are the compiler's non-fatal diagnostics.
	Warnings []string
	// ParamIssues are the ParamSpec validator's findings. Under
	// WithServerParamValidation(types.ParamValidationEnforce) a definition
	// with an error-severity issue is rejected with a *ParamIssuesError
	// instead, so only warnings reach here.
	ParamIssues []ParamIssue
}

// AddWorkflowWithReport is AddWorkflow, also returning the compile warnings
// and ParamSpec issues the registration produced.
func (s *Server) AddWorkflowWithReport(ctx context.Context, wf *WorkflowBuilder) (WorkflowRegistration, error) {
	return s.addWorkflow(ctx, wf, false)
}

// ReplaceWorkflowWithReport is ReplaceWorkflow, also returning the compile
// warnings and ParamSpec issues the registration produced.
func (s *Server) ReplaceWorkflowWithReport(ctx context.Context, wf *WorkflowBuilder) (WorkflowRegistration, error) {
	return s.addWorkflow(ctx, wf, true)
}

// ListWorkflowVersions returns one registered workflow's version history: the
// current version first, then retired versions newest-retirement first.
//
// It is the embedded face of GET /v1/workflows/{id}/versions and shares that
// route's implementation, so the two cannot disagree on order or contents.
// The namespace is taken from ctx (namespace.FromContext; the default when
// unset), which is also how Engine.Invoke resolves a workflow id — an embedded
// host whose workflows live in another namespace sets it on the context.
//
// Like the HTTP route, a row intentionally carries no definition: read one
// version's payload back with GetWorkflowVersion.
func (s *Server) ListWorkflowVersions(ctx context.Context, id types.WorkflowID) ([]backend.WorkflowVersionInfo, error) {
	return s.api.ListWorkflowVersions(ctx, namespace.FromContext(ctx), id)
}

// GetWorkflowVersion returns ONE version of a registered workflow — current or
// retired — with its full definition, the in-process counterpart of
// GET /v1/workflows/{id}/versions/{version}.
//
// The current version resolves to the live record; a retired version resolves
// to the payload captured when it was retired, so a version stays readable
// after it has been replaced. An unknown version is
// backend.ErrWorkflowVersionNotFound; a version of a workflow that does not
// exist in ctx's namespace is backend.ErrWorkflowNotFound. The returned record
// is not re-verified against the current compiler — pinning it for execution
// (WithWorkflowVersion) is what fails closed.
func (s *Server) GetWorkflowVersion(ctx context.Context, id types.WorkflowID, version string) (backend.WorkflowRecord, error) {
	if id == "" {
		return backend.WorkflowRecord{}, backend.ErrWorkflowNotFound
	}
	return s.api.GetWorkflowVersion(ctx, namespace.FromContext(ctx), id, version)
}

// RollbackWorkflow installs a retired version of the workflow addressed by id
// as its current record, under the same id — the embedded face of
// POST /v1/workflows/{id}/rollback.
//
// The write is the same atomic compare-and-swap the HTTP route performs: the
// version being replaced is appended to history (so a rollback can be rolled
// back), entry activations follow the committed record, and a result with
// Unchanged set means the requested version already was current and nothing was
// written. version may be empty, which is that same no-op for the current
// version.
//
// The namespace comes from ctx exactly as on ListWorkflowVersions. Errors are
// the registry's: backend.ErrWorkflowVersionNotFound for a version the workflow
// never published, backend.ErrWorkflowVersionUnavailable for a retired payload
// the current compiler no longer reproduces (which fails closed rather than
// install another definition under the version's label), and
// backend.ErrWorkflowNotFound for an id that resolves in no namespace.
func (s *Server) RollbackWorkflow(ctx context.Context, id types.WorkflowID, version string) (apiserver.WorkflowRollbackResult, error) {
	return s.api.RollbackWorkflow(ctx, namespace.FromContext(ctx), id, version)
}

// The values ClaimGap.Reason takes. They are the control.SelectorReject*
// constants re-exported, so a caller can compare against them without importing
// service/control; a test pins each pair equal. ClaimReasonPolicy is declared
// for completeness with the claim path's label set but CanClaim never produces
// it: see CanClaim.
const (
	ClaimReasonLabelPending  = control.SelectorRejectLabelPending
	ClaimReasonLabelRequired = control.SelectorRejectLabelRequired
	ClaimReasonCapability    = control.SelectorRejectCapability
	ClaimReasonPolicy        = control.SelectorRejectPolicy
	ClaimReasonNamespace     = control.SelectorRejectNamespace
)

// ClaimGap names one node of a workflow that no live runner can claim right
// now, and why.
type ClaimGap struct {
	// NodeID is the node's name in the workflow, or the group's name when the
	// node belongs to a co-location group (a group is dispatched to a runner as
	// one unit, so it is the unit that has the gap).
	NodeID string
	// NodeType is the node type that has to be hosted. It is "xflow.group" for a
	// group unit.
	NodeType string
	// Reason is one of the ClaimReason* constants (the control.SelectorReject*
	// values), the same labels the claim path puts on
	// xflow_runner_selector_rejected_total{reason}:
	//
	//   - "namespace": no live runner serves the workflow's namespace.
	//   - "capability": runners serve the namespace, but none hosts this node
	//     type (or the version or feature it needs).
	//   - "label_required": the effective selector is in required mode and no
	//     such runner satisfies its labels.
	//   - "label_pending": the effective selector is in default mode and no
	//     such runner satisfies its labels. The claim path would let any capable
	//     runner take the work once its 30s grace window elapsed; CanClaim does
	//     not model that fallback. See CanClaim.
	//
	// "policy" is never produced; see CanClaim.
	Reason string
}

// CanClaim reports whether every node of the workflow that is dispatched to a
// runner currently has a live runner able to claim it. ok is true if and only
// if gaps is empty and err is nil. err reports an infrastructure failure only
// (the workflow or the runner directory could not be read), and then ok is
// false and gaps is nil: an unanswerable question must not read as "no runner
// available" or as "all clear".
//
// # Semantics are strict
//
// A node counts as claimable only when some live runner passes the same
// predicates the dispatch path applies at claim time (control.RunnerSelector's
// IsLive, MatchCapabilities, MatchLabels, and the namespace rule of
// ClaimForRunner) with the selector's labels ENFORCED. That is stricter than
// the claim path for a default-mode selector. The claim path treats default-mode
// labels as a preference: when no label-matching runner takes an assignment
// within a 30s grace window, any capable runner may. CanClaim does not wait for
// or model that fallback. If no live runner satisfies the labels it records a
// gap (Reason "label_pending" for a default-mode selector, "label_required" for
// a required-mode one), even though the work would eventually be handed to a
// non-matching runner. The caller is deciding whether work may start where the
// workflow asked for it to run, and the fallback is exactly the case where it
// would not. In particular a send-from-the-right-environment pre-check or a
// timer eligibility gate should treat any gap as "not yet".
//
// The effective selector is the one the compiler resolved onto the node (a
// node-level selector takes priority over the workflow-level one unless the
// workflow is in required mode, where the two are ANDed; a group carries its own
// selector), so CanClaim and the dispatch path read the same labels. The
// workflow checked is the record currently registered under id in the
// namespace carried by ctx, the same scoping as ListWorkflowVersions; an id
// registered in another namespace is backend.ErrWorkflowNotFound.
//
// # Which nodes are counted
//
// Only units whose work is dispatched to a runner. Trigger nodes (placed by
// the entry-activation reconciler, not claimed), supply nodes (not scheduled),
// xflow.subworkflow nodes (run by the engine) and nodes marked disabled are
// not counted. A node pinned by pin_data is not counted when
// pin_data_mode is "always" on an acyclic workflow, where the engine serves its
// mock output; under "test_only" it is counted, because a production execution
// dispatches it. A workflow with nothing to dispatch is trivially claimable.
//
// # What is not covered
//
//   - RunnerPolicy is not checked, so "policy" is never a Reason. A directory
//     snapshot does not carry the policy, and reading it would reach into the
//     directory's per-runner records. The gap is narrow: runner registration
//     already refuses capabilities and namespaces outside the runner's policy,
//     so a runner that passes the capability and namespace checks here has
//     passed its policy for them.
//   - Capacity and load are not considered: a runner with no free slots is
//     still a candidate. A runner that is draining is not.
//   - The answer is a point-in-time read. A runner can register, expire or be
//     drained the moment after, so a true result is a precondition for starting
//     work, not a reservation.
//
// # Cost
//
// Each call makes two reads, neither cached.
//
// The workflow-registry read is one HGET on the distributed registry, but the
// reply is the whole stored record: it is JSON-decoded on every call, including
// the compiled graph. When the stored record carries no graph (older records,
// or one whose graph payload no longer decodes), the registry recompiles the
// definition from source on that call. The local registry returns its in-memory
// record.
//
// The runner-directory read enumerates every registered runner once. With the
// Redis directory that is one HKEYS plus a pipeline of fifteen HMGETs and four
// ledger HGETALLs, sized by the fleet.
//
// CanClaim does not cache: a caller that checks often (a per-send or per-tick
// gate) should cache the verdict itself, for a period it chooses.
func (s *Server) CanClaim(ctx context.Context, id types.WorkflowID) (ok bool, gaps []ClaimGap, err error) {
	ns := namespace.FromContext(ctx)
	registry := s.api.Backend().WorkflowRegistry()
	if registry == nil {
		return false, nil, errors.New("xflow: CanClaim: backend has no workflow registry")
	}
	rec, err := registry.GetWorkflow(ctx, id)
	if err != nil {
		return false, nil, fmt.Errorf("xflow: CanClaim: read workflow %q: %w", id, err)
	}
	// The local registry is not namespace-scoped by its ctx the way the
	// distributed one is, so the record's own namespace is compared, as
	// triggerRuntime.hostedWorkflow does.
	if fafNamespace(rec.Namespace) != ns {
		return false, nil, fmt.Errorf("xflow: CanClaim: read workflow %q in namespace %q: %w", id, ns, backend.ErrWorkflowNotFound)
	}
	if rec.Graph == nil {
		return false, nil, fmt.Errorf("xflow: CanClaim: workflow %q has no compiled graph", id)
	}
	units, err := engine.DispatchableUnits(rec.Graph)
	if err != nil {
		return false, nil, fmt.Errorf("xflow: CanClaim: workflow %q: %w", id, err)
	}
	if len(units) == 0 {
		return true, nil, nil
	}
	snapshots, err := s.api.ControlServer().RunnerSnapshots(ctx)
	if err != nil {
		return false, nil, fmt.Errorf("xflow: CanClaim: read runner directory: %w", err)
	}
	now := time.Now()
	if s.claimNow != nil {
		now = s.claimNow()
	}
	for _, unit := range units {
		if claimable, reason := control.ClassifyUnitClaim(snapshots, unit.Routing, ns, now); !claimable {
			gaps = append(gaps, ClaimGap{NodeID: unit.Name, NodeType: unit.Routing.NodeType, Reason: reason})
		}
	}
	return len(gaps) == 0, gaps, nil
}

func (s *Server) addWorkflow(ctx context.Context, wf *WorkflowBuilder, replace bool) (WorkflowRegistration, error) {
	def, err := s.buildWorkflowForRegistration(ctx, wf)
	if err != nil {
		return WorkflowRegistration{}, err
	}
	register := s.api.RegisterWorkflowReport
	if replace {
		register = s.api.ReplaceWorkflowReport
	}
	res, err := register(ctx, namespace.Namespace(def.Namespace), def)
	if err != nil {
		return WorkflowRegistration{}, err
	}
	return s.logAndWrapRegistration(def, res), nil
}

// addWorkflowWithMetadata is ReplaceWorkflowWithMetadata's implementation: it
// always replaces (there is no embedded "add with metadata" path) and carries
// metadata through to APIServer.ReplaceWorkflowReportWithMetadata instead of
// the nil ReplaceWorkflow sends.
func (s *Server) addWorkflowWithMetadata(ctx context.Context, wf *WorkflowBuilder, metadata *types.WorkflowEditorMetadata) (WorkflowRegistration, error) {
	def, err := s.buildWorkflowForRegistration(ctx, wf)
	if err != nil {
		return WorkflowRegistration{}, err
	}
	res, err := s.api.ReplaceWorkflowReportWithMetadata(ctx, namespace.Namespace(def.Namespace), def, metadata)
	if err != nil {
		return WorkflowRegistration{}, err
	}
	return s.logAndWrapRegistration(def, res), nil
}

// buildWorkflowForRegistration is the shared prelude of every embedded
// registration path: validate the builder, build its definition, refuse FAF,
// and resolve artifacts. It performs no registry call.
func (s *Server) buildWorkflowForRegistration(ctx context.Context, wf *WorkflowBuilder) (*types.WorkflowDef, error) {
	if wf == nil {
		return nil, definitionRefused{errors.New("xflow: workflow must not be nil")}
	}
	if len(wf.directHandlers()) > 0 {
		return nil, definitionRefused{fmt.Errorf("xflow: workflow %q declares local node handlers, "+
			"which a control-plane Server cannot execute: register the node types on "+
			"the runner instead", wf.name)}
	}
	// The builder's Required check still applies here. The ParamSpec
	// validator runs once, inside the apiserver registration path below, in
	// WithServerParamValidation's mode -- so the builder's own issue list is
	// not applied again. A Script.File() node that reaches it unresolved (no
	// artifact store) carries the declared __artifact_file_path, which counts
	// as set for OneOf.
	def, err := wf.build()
	if err != nil {
		return nil, definitionRefused{err}
	}
	// FAF has no durable execution state, so it cannot pass through a
	// control-plane Server. Keep this ahead of artifact resolution and registry
	// admission so the refusal has no persistence or audit-facing effects.
	if def.Options != nil && def.Options.FAF {
		return nil, definitionRefused{fmt.Errorf("xflow: workflow %q enables options.faf, which a control-plane Server cannot register", def.Name)}
	}
	if s.artifacts != nil {
		if err := resolveArtifacts(ctx, def, s.artifacts); err != nil {
			return nil, err
		}
	}
	return def, nil
}

// logAndWrapRegistration logs res's compile warnings (ParamIssues are already
// logged by the apiserver registration path) and wraps res as the public
// WorkflowRegistration result.
func (s *Server) logAndWrapRegistration(def *types.WorkflowDef, res apiserver.WorkflowRegistrationResult) WorkflowRegistration {
	if s.logger != nil {
		for _, w := range res.Warnings {
			s.logger.Warn("workflow_compile_warning", "workflow", def.Name, "warning", w)
		}
	}
	return WorkflowRegistration{ID: res.ID, Warnings: res.Warnings, ParamIssues: res.ParamIssues}
}

// WithServerParamValidation sets how the server treats ParamSpec validation
// issues on every registration path it serves -- POST/PUT /v1/workflows,
// POST /v1/workflows/execute, and AddWorkflow/ReplaceWorkflow. The default
// is types.ParamValidationWarn: issues are logged and returned (HTTP
// param_issues, AddWorkflowWithReport), nothing is rejected.
// types.ParamValidationEnforce rejects a definition with an error-severity
// issue: HTTP 400 workflow_param_invalid, or a *ParamIssuesError in process.
// An invalid mode is ignored and the default kept.
func WithServerParamValidation(mode types.ParamValidationMode) ServerOption {
	return func(c *serverConfig) {
		if mode.Valid() {
			c.paramValidation = mode
		}
	}
}

// WithServerAPILimits configures the admission layer in front of the mutating
// workflow/execution routes (execute, execute-by-id, signal, revoke, cancel,
// pause, resume, rerun) and the webhook entry route.
//
// The default posture, without this option, is no rate limit and at most
// apiserver.DefaultAPIMaxInflight covered requests in flight per replica. A
// rate refusal answers 429 rate_limited; a full inflight bound answers 503
// server_overloaded; both carry Retry-After. With limits.Mode set to
// apiserver.APIRateLimitModeRedis the rate is counted in the backend's Redis
// and shared by every replica, and NewServer fails when the server has no
// Redis. An invalid configuration fails NewServer rather than being ignored.
func WithServerAPILimits(limits apiserver.APILimits) ServerOption {
	return func(c *serverConfig) { c.apiLimits = limits }
}

// ErrSupplyContentTooLarge is returned by UpdateSupply and UpdateSupplyIfMatch
// when content exceeds maxSupplyContentBytes.
var ErrSupplyContentTooLarge = errors.New("xflow: supply content exceeds size limit")

// maxSupplyContentBytes bounds one supply snapshot at these two write entry
// points. It is a literal, not a reference to another package's constant: this
// number is a contract in its own right (see checkSupplyContentSize), and
// anyone changing it must change it here, deliberately.
//
// It reproduces the limit that the now-sealed HTTP PUT /v1/supplies/{name}
// used to enforce (413 payload_too_large) before that route was deleted
// (spec appendix Z.5). Sealing the HTTP verb removed the only place this
// bound was checked; without reinstating it here the two surviving SDK write
// paths (this method and UpdateSupplyIfMatch) accept content of any size —
// unbounded through memstore and, through sqlstore's base64-encoded LONGTEXT,
// constrained only by deployment-specific database and packet limits. That
// turns a deliberate policy rejection into a late, opaque persistence error.
// Supply content is
// pulled into runner memory at run time — this is a runtime constraint, not
// transport-layer courtesy, so it belongs at the SDK boundary regardless of
// which store backs it.
const maxSupplyContentBytes = 1 << 20

// checkSupplyContentSize enforces maxSupplyContentBytes ahead of any store
// call, so a rejection never writes a byte. Both UpdateSupply and
// UpdateSupplyIfMatch must call this — a store-layer check would not do,
// because store/memstore and store/sqlstore are also reachable from callers
// this seal does not intend to cover (e.g. store.Supplies wired directly by a
// caller that isn't going through this SDK), and this bound is specifically
// about the SDK entry points that replaced the sealed HTTP PUT.
func checkSupplyContentSize(content []byte) error {
	if len(content) > maxSupplyContentBytes {
		return fmt.Errorf("%w: %d > %d", ErrSupplyContentTooLarge, len(content), maxSupplyContentBytes)
	}
	return nil
}

// UpdateSupply writes (or replaces) supply content for a named supply node.
// Connected runners discover the change via heartbeat hints and re-fetch the
// content automatically. Namespace defaults to "default" when empty.
//
// This is the ONLY write path for supply content: HTTP PUT /v1/supplies/{name}
// is sealed (spec appendix Z.5), so an embedder is expected to wrap this call
// with its own authentication, authorization, and audit. Use
// UpdateSupplyIfMatch when a concurrent publisher must not be silently
// overwritten.
//
// content larger than maxSupplyContentBytes (1 MiB) is rejected with
// ErrSupplyContentTooLarge before any store call — the same limit the sealed
// HTTP PUT used to enforce.
//
// Example:
//
//	srv.UpdateSupply(ctx, "", "kafka-creds", credsJSON)
func (s *Server) UpdateSupply(ctx context.Context, ns, name string, content []byte) error {
	if s.supplies == nil {
		return errors.New("xflow: supply store not configured (ServerConfig.Store is nil)")
	}
	if name == "" {
		return errors.New("xflow: supply name must not be empty")
	}
	if err := checkSupplyContentSize(content); err != nil {
		return err
	}
	if ns == "" {
		ns = string(namespace.Default)
	}
	_, err := s.supplies.PutSupply(ctx, &store.SupplyResource{
		Namespace:   ns,
		Name:        name,
		Content:     content,
		ContentType: "application/json",
		UpdatedAt:   time.Now(),
		UpdatedBy:   "sdk",
	}, nil) // nil ifMatch = unconditional write
	return err
}

// GetSupply reads a supply's current content, revision, and content hash.
//
// The content comes back as PLAINTEXT: the at-rest layer decrypts on read
// (store/sqlstore/supply.go:47), and the encryption on GET /v1/supplies/{name}
// is transport encryption for runners, not storage encryption. Supply content
// can carry credentials — never log rec.Content.
//
// ns == "" is normalized to the default namespace, matching UpdateSupply. The
// two must agree: a write path that folds "" into default while the read path
// does not makes "write then read back with ns=\"\"" return not-found forever.
//
// Returns store.ErrNotFound when the namespace/name pair has never been written.
func (s *Server) GetSupply(ctx context.Context, ns, name string) (*store.SupplyResource, error) {
	if s.supplies == nil {
		return nil, errors.New("xflow: supply store not configured (ServerConfig.Store is nil)")
	}
	if name == "" {
		return nil, errors.New("xflow: supply name must not be empty")
	}
	if ns == "" {
		ns = string(namespace.Default)
	}
	return s.supplies.GetSupply(ctx, ns, name)
}

// UpdateSupplyIfMatch writes supply content under optimistic concurrency and
// returns the resulting record.
//
// ifMatch is the revision the caller believes is current, as read from
// GetSupply. A mismatch returns store.ErrRevisionConflict and leaves the stored
// content untouched. ifMatch == 0 means "create only": the write succeeds only
// when the supply does not exist yet. There is deliberately no "unconditional"
// value here — UpdateSupply is that entry point, and an unconditional write
// spelled as a zero would turn a stale read into a silent overwrite.
//
// This is the entry point for pointer flips (a supply whose content names an
// artifact digest): two operators publishing concurrently must not silently
// lose one of the two publishes.
//
// content larger than maxSupplyContentBytes (1 MiB) is rejected with
// ErrSupplyContentTooLarge before any store call — the same limit the sealed
// HTTP PUT used to enforce, and the same one UpdateSupply applies.
func (s *Server) UpdateSupplyIfMatch(ctx context.Context, ns, name string, content []byte, ifMatch uint64) (*store.SupplyResource, error) {
	if s.supplies == nil {
		return nil, errors.New("xflow: supply store not configured (ServerConfig.Store is nil)")
	}
	if name == "" {
		return nil, errors.New("xflow: supply name must not be empty")
	}
	if err := checkSupplyContentSize(content); err != nil {
		return nil, err
	}
	if ns == "" {
		ns = string(namespace.Default)
	}
	return s.supplies.PutSupply(ctx, &store.SupplyResource{
		Namespace:   ns,
		Name:        name,
		Content:     content,
		ContentType: "application/json",
		UpdatedAt:   time.Now(),
		UpdatedBy:   "sdk",
	}, &ifMatch)
}
