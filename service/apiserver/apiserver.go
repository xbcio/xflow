package apiserver

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/backend/providers/distributed"
	backendlocal "github.com/xbcio/xflow/backend/providers/local"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/observability/metrics"
	"github.com/xbcio/xflow/observability/tracing"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/service/protocol/runnerpb"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// Config configures an APIServer. Transport-facing fields (HTTPAddr, etc.)
// are declared here but only consumed in stage 2 when APIServer.Run lands.
type Config struct {
	// RedisAddr is the legacy single-node Redis address. It is used when
	// RedisConfig is nil to preserve backwards compatibility. An empty value
	// selects the in-memory backend.
	RedisAddr string
	// RedisConfig is the optional Redis HA configuration (single/sentinel/cluster).
	// When non-nil it takes precedence over RedisAddr and is passed to
	// distributed.New via WithRedisConfig.
	RedisConfig *distributed.RedisConfig
	Store       store.Store
	// Supplies backs the /v1/supplies endpoints. When nil the supply module is
	// not registered at all (the routes 404). A *sqlstore.Provider satisfies it.
	Supplies store.Supplies
	// Schedules serves the /v1/workflows/{id}/schedules endpoints: the runtime
	// overlays on a workflow's cron and timer trigger nodes. When nil the routes
	// are still registered but answer 501 — a deployment without an overlay
	// store still HAS the API, it just cannot serve it, and a 404 would read as
	// "this server is older than the route".
	//
	// The manager's host callbacks (reload, backfill) are the trigger host's
	// half of the contract: a control plane whose triggers run on runners has
	// none to wire yet (see control.ScheduleManagerConfig). What such a server
	// serves is the overlay itself — list, inspect, retime, pause, resume — and
	// it reports "stored, not announced" (202) rather than claiming an
	// immediacy it cannot deliver.
	Schedules *control.ScheduleManager
	// Drafts backs the workflow draft approval routes
	// (/v1/workflows/{id}/drafts). When nil, New falls back to cfg.Store when it
	// implements store.WorkflowDraftStore — both first-party backends do — so
	// the common deployment needs no extra wiring. When neither is set the
	// routes are still registered and answer 501, exactly like Schedules.
	Drafts store.WorkflowDraftStore
	// Artifacts backs GET/HEAD /v1/artifacts/{digest}, the endpoint runners use
	// to fetch script bytes they have not cached. When nil the artifact module
	// is not registered at all (the route 404s). Build it with
	// store.NewArtifactStore(provider.ArtifactObjects(), provider.ArtifactIndex())
	// — the index is required here, since a nil index makes HasReference answer
	// false for everything and the route would 404 unconditionally.
	Artifacts *store.ArtifactStore
	// ArtifactValidators maps an upload kind (ArtifactKindScript,
	// ArtifactKindNative) to the check POST /v1/artifacts runs on the first
	// 64 KiB of the body before storing it. apiserver cannot import the packages
	// that know what a native binary is, so the host injects the check. A kind
	// with no entry accepts any bytes, except native, which is refused (501)
	// until a validator is set.
	ArtifactValidators map[string]ArtifactValidator
	// NodeDescriptors declares node types this server knows without hosting
	// their handlers: they are listed by GET /v1/node-types and their params
	// are validated at registration, but nothing is registered in the node
	// registry and no sandbox or runtime is needed. cmd/server uses it for
	// xflow.native, whose handler only runs on runners.
	NodeDescriptors []types.Descriptor
	Concurrency     int
	// OutboxDiscoveryPage sizes the durable outbox dispatcher's per-drain
	// discovery page (keyspace keys examined per tick). Zero leaves
	// engine.DefaultOutboxDiscoveryPage in place. It is a deployment property:
	// the page bounds how much of a Redis-backed ready backlog one drain can
	// discover, so a keyspace that has outgrown the default needs it raised or
	// dispatch falls behind execution creation. Ignored by the in-memory
	// backend, whose discovery walks a map and has no page.
	OutboxDiscoveryPage int
	// OutputCompression stores node outputs — one per node, and the largest
	// values this backend keeps in Redis — zstd-compressed. Off by default.
	//
	// It is a deployment property rather than a per-workflow one because the
	// backend is shared, and the switch bounds what a mixed-version fleet may
	// write: a process running an older build cannot decode a frame. Reads are
	// unaffected by the setting either way, since the store recognises a frame by
	// its header — so the safe sequence is to ship the code everywhere first and
	// enable this afterwards, and disabling it again needs no migration. See
	// rstate/output_codec.go for the measurements and the decoder's size bound.
	// Ignored by the in-memory backend, which does not compress.
	OutputCompression bool
	// KafkaQueue selects Kafka as the task transport of the Redis-backed
	// backend instead of the default Asynq. Nil (the default) keeps Asynq.
	//
	// Redis stays the scheduling authority — state, the durable outbox and task
	// leases remain there, Kafka only carries the tasks — so it needs RedisAddr
	// or RedisConfig. Setting it without one makes New return an error: the
	// in-memory backend has no task transport to replace, and ignoring the
	// setting would leave an operator believing tasks flow through Kafka.
	// Every process of one deployment must select the same transport, and tasks
	// already waiting in Asynq queues are not moved to Kafka; drain them first.
	// The configuration is validated, and the deployment's topics are checked,
	// when the backend is built, so a bad setting fails startup. See
	// distributed.WithKafkaQueue.
	KafkaQueue *distributed.KafkaConfig
	// Blob turns on the blob layer of the Redis-backed backend: batch items
	// above Blob.InlineMax are kept in Blob.Store instead of in Redis, and a
	// background collector reclaims blobs nothing references any more. Nil (the
	// default) leaves the backend exactly as before.
	//
	// It needs RedisAddr or RedisConfig and a durable Store; setting it without
	// Redis makes New return an error, and without a Store the backend refuses
	// it, rather than running with the layer silently off. Blob.Store and
	// Blob.Index are built by the caller; Blob.Enabled stays false unless set,
	// and while it is false the backend only reads references that already
	// exist and never stores a payload. Blob.Observer, when nil and Metrics is
	// set, defaults to the metrics adapter; the caller's struct is never
	// modified. See distributed.WithBlobStore.
	Blob *distributed.BlobConfig
	// QueueMaxDepth bounds producer-side admission per asynq queue: once a
	// task's own queue holds this many pending+active tasks, the transport's
	// TryEnqueue reports engine.ErrQueueFull and the outbox flush stops
	// offering further work, leaving the remaining intent durable in the
	// outbox. Zero (the default) disables the bound and starts no sampler.
	//
	// The depth is sampled, not counted exactly: QueueDepthSampleInterval sets
	// the cadence, and a failed sample fails open (an unreadable queue admits).
	// The bound exists to stop a fan-out wider than the broker queue from
	// deadlocking the flush, which runs on a queue worker; it does not apply to
	// Submit, whose Enqueue keeps blocking by design. Ignored by the in-memory
	// backend, whose per-lane buffer is the bound.
	QueueMaxDepth int
	// QueueDepthSampleInterval overrides how often the producer-side queue
	// depth cache is refreshed. Zero keeps the transport default (one second).
	// Ignored unless QueueMaxDepth is set.
	QueueDepthSampleInterval time.Duration
	// LeaseTTL is how long a dispatched task lease stays valid before the
	// LeaseSweeper treats the runner holding it as crashed and re-queues the
	// task. Zero (the default) leaves engine.DefaultLeaseTTL in place.
	//
	// It bounds the time a crashed runner's work is unavailable, and equally
	// the time a slow-but-live runner has to renew: a value below the slowest
	// legitimate task lets the sweeper preempt live work and run it twice. See
	// control.Config.LeaseTTL, which this threads to verbatim.
	LeaseTTL time.Duration
	// DeadQueuedAssignmentReapPeriod and DeadQueuedAssignmentReapBatch tune the
	// LeaseSweeper's dead-queued-assignment reaper (see control.Config, which
	// this threads to verbatim). Zero values keep the control-plane defaults.
	DeadQueuedAssignmentReapPeriod time.Duration
	DeadQueuedAssignmentReapBatch  int
	// AssignmentQueueLanes / AssignmentQueueLaneWriteMode configure the runner
	// directory's node-type queue lanes (see control.Config, whose fields these
	// mirror and are threaded to verbatim). Empty lanes keep the legacy single
	// queue.
	AssignmentQueueLanes         []string
	AssignmentQueueLaneWriteMode control.LaneWriteMode
	Auth                         control.Authenticator
	// RegistrationCodes / IssuedIdentities turn on the runner enrollment
	// endpoint (/v1/runners/enroll). Both must be non-nil for enrollment to be
	// live — control.NewControlPlane treats this pair as a single decision
	// (control.enrollConfigured) and passing only one through here would leave
	// the endpoint mounted with nothing behind it, or an authenticator with
	// nothing to authenticate against.
	RegistrationCodes control.RegistrationCodeStore
	IssuedIdentities  control.IssuedIdentityStore
	// RunnerPools backs pool-bound enrollment and the management runner-pool API.
	// The same instance is passed to control and management so newly minted
	// pool tokens are immediately usable by enroll.
	RunnerPools control.RunnerPoolStore
	// RunnerInstanceIdleTTL is the heartbeat idle window before an active pool
	// instance enters the leader-only prune saga. Zero uses the control-plane
	// default.
	RunnerInstanceIdleTTL time.Duration
	// RunnerInstancePruneInterval is the leader-only prune cadence. Zero uses
	// the control-plane default.
	RunnerInstancePruneInterval time.Duration
	// EntryNamespaces is the namespace set whose entry activations the control
	// plane reconciles and whose supplies the heartbeat hinter enumerates (see
	// control.Config.EntryNamespaces, which this threads to verbatim). Empty
	// keeps the single-namespace default: an embedder that registers workflows
	// outside the default namespace should set this, or those workflows are
	// never assigned a runner and silently never activate. The runners meant
	// to serve those namespaces must have declared them at registration (an
	// empty declaration means default only).
	EntryNamespaces []namespace.Namespace
	// OwnedNamespaces declares the namespace set this deployment owns on shared
	// infrastructure (see control.Config.OwnedNamespaces, which this threads to
	// verbatim). The same set is also handed to the distributed backend, so the
	// leader lease, maintenance sweeps and queue names it derives agree with the
	// control plane's workers and runner directory: passing it to only one of
	// the two would be rejected by control.NewControlPlane as inconsistent. Empty
	// keeps the legacy unscoped behavior, byte for byte. It has no effect on the
	// in-memory backend, which has no shared infrastructure to isolate.
	OwnedNamespaces []namespace.Namespace
	// TrustedProxies contains direct-peer CIDRs allowed to supply
	// X-Forwarded-For to the runner protocol. Empty ignores forwarding headers.
	TrustedProxies []netip.Prefix
	// IdentityTTL is how long a newly enrolled identity authenticates before
	// it must renew. Zero (the default) means never expires. See
	// control.Config.IdentityTTL, which this threads to verbatim.
	IdentityTTL time.Duration
	// EnrollmentRunnerIDPrefix is prepended to every enrollment-issued runner
	// ID. Empty preserves the legacy "runner-" prefix.
	EnrollmentRunnerIDPrefix string
	// RegistrationCodeTTL caps how long a registration code minted through the
	// management API may live. Zero (the default) means no cap. Unlike
	// IdentityTTL this is a management-face concern only — it is consumed when
	// a code is created and never reaches control.Config.
	RegistrationCodeTTL time.Duration
	Logger              engine.Logger
	Metrics             *metrics.Metrics
	// ParamValidation selects what workflow registration (POST/PUT
	// /v1/workflows and RegisterWorkflow/ReplaceWorkflow) and inline execution
	// (POST /v1/workflows/execute) do with ParamSpec issues. Empty means
	// types.ParamValidationWarn: issues are logged and returned as
	// param_issues, nothing is rejected. types.ParamValidationEnforce rejects
	// a definition with any error-severity issue (400 workflow_param_invalid).
	// Node types not registered in this process are skipped and counted in
	// xflow_param_validation_skipped_total.
	ParamValidation types.ParamValidationMode
	// Tracer, when non-nil, enables OTel HTTP middleware and wires distributed
	// tracing through the runner dispatch/commit path. Nil means no tracing.
	Tracer tracing.Tracer
	// WorkflowAuth authenticates callers of the workflow/control API
	// (/v1/workflows, /v1/executions/*). Nil uses DisabledWorkflowAuth
	// (allow all). Set RequireWorkflowAuth to enforce that a real authenticator
	// is present; a nil WorkflowAuth with RequireWorkflowAuth=true causes New
	// to return an error.
	WorkflowAuth WorkflowAuthenticator
	// RequireWorkflowAuth causes New to return an error when WorkflowAuth is
	// nil. Use this in production deployments to prevent accidentally serving
	// the workflow API without authentication.
	RequireWorkflowAuth bool
	// PrincipalAuth, when set, enables the B3 resource/operation-level authz
	// path: the module authenticates to a Principal, runs the Authorizer
	// (default-deny), and writes append-only audit via AuditSink before each
	// handler. When nil, the module falls back to WorkflowAuth (bearer-only).
	// RequireWorkflowAuth=true with nil PrincipalAuth is allowed for backward
	// compatibility; production should set PrincipalAuth + Authorizer + Audit.
	PrincipalAuth PrincipalAuthenticator
	// Authorizer decides allow/deny per operation+resource. Defaults to
	// ScopeAuthorizer (G1 single-namespace reference) when PrincipalAuth is set.
	Authorizer Authorizer
	// AuditSink records append-only authorization/mutation events. In
	// production this must be a durable sink (SQL projection reconciled
	// against the authoritative operation receipts). Mutations fail-closed
	// when the admission audit cannot be persisted.
	AuditSink AuditSink
	// SupplyEncryptor, when set, enables AES-256-GCM encryption of supply
	// content on GET /v1/supplies/{name} for runners that request it via the
	// Accept: application/x-xflow-encrypted header. Wired from ControlPlane.
	SupplyEncryptor SupplyContentEncryptor
	// RequireEncryptedSupplyAccept refuses a supply GET that does not ask for
	// encrypted content. It is fail-closed when enabled: there is no plaintext
	// fallback. Requires a configured SupplyEncryptor/EnableSupplyEncryption.
	RequireEncryptedSupplyAccept bool
	// EnableSupplyEncryption turns on AES-256-GCM encryption of supply content
	// on the wire. The key is resolved through Redis when a distributed backend
	// is configured, so every replica encrypts with the same key.
	EnableSupplyEncryption bool
	// SupplyKeyRotationPeriod is how often the supply transport key rotates.
	// Zero adopts control.DefaultSupplyKeyRotationPeriod; negative disables
	// rotation. Ignored unless EnableSupplyEncryption is set.
	SupplyKeyRotationPeriod time.Duration
	// EnableRunnerMetricsProxy lets runners in other network domains ship their
	// Prometheus registry here, and merges what they ship into this server's own
	// /metrics. Off by default; see control.Config.EnableMetricsProxy.
	EnableRunnerMetricsProxy bool
	// RunnerMetricsInterval is the cadence pushed to runners for metrics
	// reporting. Zero means each runner uses its own default; negative suspends
	// reporting fleet-wide. See control.Config.MetricsReportInterval.
	RunnerMetricsInterval time.Duration
	// ReadinessChecker is an optional deployment-specific readiness probe. It is
	// composed with APIServer lifecycle state, the checker exposed by Store (when
	// it implements ReadinessChecker), and built-in checks for known dependencies
	// (currently Redis-backed control-plane backends). Leave nil for embedded/local
	// deployments that have no external dependency to probe.
	ReadinessChecker ReadinessChecker
	// APILimits configures the admission layer in front of the mutating
	// workflow/execution routes and the webhook entry route: a per-namespace
	// rate limit (off by default) and a per-replica inflight bound (on by
	// default). See APILimits.
	APILimits APILimits
	// MaxActiveExecutionsPerNamespace, when greater than zero, caps the number
	// of active executions one namespace may have on the server's control
	// plane. Zero (the default) disables the ceiling. It is a process-local
	// bound, like the local API rate mode: it protects one replica from a
	// tenant's fan-out rather than enforcing a fleet-wide quota.
	MaxActiveExecutionsPerNamespace int
	// ResumeCallbackKey is the HMAC-SHA256 key used to sign one-time
	// xflow.wait/xflow.approval resume callback URLs. Nil or shorter than 16
	// bytes leaves the feature unsupported: both the mint and the public
	// consume route fail closed with 501 resume_callback_unsupported. The key
	// is never logged, returned, or written to an execution record.
	ResumeCallbackKey []byte
	// PublicBaseURL is the externally reachable base URL used to build
	// callback_url in the mint response (for example https://api.example.com).
	// It is optional: when empty the server derives the base from the mint
	// request's scheme and Host, which is correct behind a trusted reverse
	// proxy but cannot be verified by the server.
	PublicBaseURL string
	// DiagnosticSnapshots enables opt-in sanitized node input and attempt
	// history capture in the underlying engine. False by default.
	DiagnosticSnapshots bool

	// Production turns on the production posture gate in New: the server
	// refuses to start unless every ProductionRequirement is met. Off by
	// default so dev servers and embedded tests keep working; front ends are
	// expected to default it ON and make dev the explicit opt-out, so that a
	// forgotten setting fails closed.
	Production bool
	// ProductionDeclaration states the facts the gate cannot observe for
	// itself. Ignored unless Production is set. See ProductionDeclaration.
	ProductionDeclaration ProductionDeclaration

	// Transport configuration. Stage 1 declares but does not use these.
	HTTPAddr    string
	GRPCAddr    string
	MetricsAddr string
	MetricsPath string
	TLS         *TLSConfig
}

// TLSConfig holds optional TLS material for the HTTP and gRPC listeners.
// Stage 1 declares but does not use it.
type TLSConfig struct {
	Cert     string
	Key      string
	ClientCA string
}

// APIServer is the aggregation layer over service/control.ControlPlane. In
// stage 1 it is a transparent passthrough: Handler() returns the control
// plane's HTTP handler and RegisterGRPC registers the runner protocol
// service directly. Module aggregation and transport hosting arrive in
// later stages.
type APIServer struct {
	cp         *control.ControlPlane
	ownsCP     bool
	modules    []Module
	middleware []func(http.Handler) http.Handler
	cfg        Config
	timeouts   HTTPTimeouts

	// ctrl is the workflow-control module New always registers. Held here so
	// RegisterWorkflow can reach the same registration path the HTTP handler
	// takes, rather than a parallel one that could disagree on the registry key
	// or definition hash.
	ctrl *workflowControlModule

	// enableManagement gates registration of the ops read-only management
	// module. It is set by WithManagement and consumed at the end of New (after
	// s.cp is guaranteed to be non-nil) so the module always receives a ready
	// ControlPlane.
	enableManagement bool
	readiness        *apiServerReadiness

	// shutdownCh is closed once when Run begins its drain (and by Shutdown for
	// embedded hosts that never call Run). Open SSE handlers select on it and
	// exit before httpSrv.Shutdown, so a healthy keepalive stream can never
	// hold the graceful shutdown open.
	shutdownCh   chan struct{}
	shutdownOnce sync.Once

	// sseLimits/sse are the execution event stream's independent connection
	// guard. They are deliberately not part of apiAdmission.
	sseLimits SSELimits
	sse       *sseGuard

	// tlsReloader holds the live TLS material once Run has called loadTLS. Nil
	// when no TLS was configured (plaintext) or before Run has started the
	// transports. Set exactly once per Run call; TLSReloader itself is safe
	// for concurrent Reload calls against concurrent handshakes. Atomic because
	// Run writes it while a host's SIGHUP goroutine may already be reading it.
	tlsReloader atomic.Pointer[TLSReloader]
}

// New assembles an APIServer from cfg. If no ControlPlane is injected via
// WithControlPlane, New builds one from cfg via buildControlPlane and owns
// its lifecycle. New always prepends the default runner-protocol and
// workflow-control modules so the Runner Protocol and workflow/control APIs
// are wired without callers having to register them explicitly (stage 3
// moved the workflow routes out of control.Server and into the
// workflow-control module).
//
// New returns an error immediately when cfg.RequireWorkflowAuth is true but
// cfg.WorkflowAuth is nil (production fail-closed: the workflow API must not
// be left open without an authenticator).
func New(cfg Config, opts ...Option) (*APIServer, error) {
	if cfg.RequireWorkflowAuth && cfg.WorkflowAuth == nil && cfg.PrincipalAuth == nil {
		return nil, errors.New("apiserver: WorkflowAuth (or PrincipalAuth) must be configured when RequireWorkflowAuth is set")
	}
	if cfg.ParamValidation != "" && !cfg.ParamValidation.Valid() {
		return nil, fmt.Errorf("apiserver: invalid ParamValidation %q: want off, warn, or enforce", cfg.ParamValidation)
	}
	if err := cfg.APILimits.validate(); err != nil {
		return nil, err
	}
	// B3 production fail-closed: when PrincipalAuth is configured for the
	// resource/operation authz path, an Authorizer and a durable AuditSink are
	// also required. A missing authorizer would default-deny everything; a
	// missing audit sink would leave mutations unaudited.
	if cfg.PrincipalAuth != nil {
		if cfg.Authorizer == nil {
			return nil, errors.New("apiserver: PrincipalAuth requires an Authorizer (use ScopeAuthorizer for the G1 single-namespace reference)")
		}
		if cfg.AuditSink == nil {
			return nil, errors.New("apiserver: PrincipalAuth requires an AuditSink (mutations must be audited before execution)")
		}
	}
	// Resource routes may be served by a host-injected principal, an
	// enrollment-issued runner identity, or the embedder's regular principal
	// authenticator. The order is deliberate: a supplied runner ID selects the
	// issued-identity path, and an invalid issued credential must not fall back
	// to a static bearer token. Context principals are server-process values;
	// no request header can activate that branch.
	if cfg.PrincipalAuth != nil {
		authenticators := []PrincipalAuthenticator{ContextPrincipalAuthenticator()}
		if control.EnrollDeclared(cfg.RegistrationCodes, cfg.IssuedIdentities) {
			authenticators = append(authenticators, NewIssuedIdentityPrincipalAuthenticator(cfg.IssuedIdentities))
		}
		authenticators = append(authenticators, cfg.PrincipalAuth)
		cfg.PrincipalAuth = NewMultiPrincipalAuthenticator(authenticators...)
	}

	// Production posture (fail-closed). Runs before anything is constructed so
	// a mis-configured production server never reaches a listening state, and
	// reports every unmet requirement at once rather than one per restart.
	if err := validateProductionPosture(cfg); err != nil {
		return nil, err
	}

	s := &APIServer{cfg: cfg, timeouts: defaultHTTPTimeouts()}
	for _, o := range opts {
		o(s)
	}
	s.shutdownCh = make(chan struct{})
	s.sse = newSSEGuard(s.sseLimits)
	// Refused before a control plane is built, so a mis-configured shared mode
	// opens no Redis connection it would then have to unwind.
	if s.cp == nil && cfg.APILimits.Mode == APIRateLimitModeRedis && cfg.RedisConfig == nil && cfg.RedisAddr == "" {
		return nil, errAPIRateLimitNoRedis
	}
	if s.cp == nil {
		cp, err := buildControlPlane(cfg)
		if err != nil {
			return nil, err
		}
		s.cp = cp
		s.ownsCP = true
	}
	s.readiness = newAPIServerReadiness(s.cp, cfg)

	workflowAuth := cfg.WorkflowAuth
	ctrlModule := newWorkflowControlModule(s.cp, workflowAuth, cfg.Logger, cfg.Tracer)
	// GET /v1/executions reads the execution store, which is the one dependency
	// of this module that does not come from the ControlPlane (the ControlPlane
	// owns the *engine* state store, not the durable execution projection the
	// list endpoint pages over). Post-construction field injection, the same
	// shape as the management module's code/issued/principalAuth below: a
	// constructor signature change would touch every test call site for no
	// behavioral reason. cfg.Store is a store.Store, so it satisfies the narrow
	// store.Executions field the module declares. Nil stays nil and the handler
	// answers 500 rather than an empty page.
	ctrlModule.executions = cfg.Store
	ctrlModule.schedules = cfg.Schedules
	ctrlModule.drafts = cfg.Drafts
	if ctrlModule.drafts == nil {
		if drafts, ok := cfg.Store.(store.WorkflowDraftStore); ok {
			ctrlModule.drafts = drafts
		}
	}
	ctrlModule.shutdownCh = s.shutdownCh
	ctrlModule.sse = s.sse
	ctrlModule.registrationMetrics = metrics.NewWorkflowRegistrationMetrics(cfg.Metrics)
	ctrlModule.paramValidation = cfg.ParamValidation.OrDefault()
	ctrlModule.paramValidationMetrics = metrics.NewParamValidationMetrics(cfg.Metrics)
	ctrlModule.declaredNodes = cloneDescriptors(cfg.NodeDescriptors)
	ctrlModule.artifacts = cfg.Artifacts
	ctrlModule.descriptorLookup = declaredDescriptorLookup(execution.RegistryDescriptorLookup, ctrlModule.declaredNodes)
	ctrlModule.resumeCallbackKey = append([]byte(nil), cfg.ResumeCallbackKey...)
	ctrlModule.publicBaseURL = cfg.PublicBaseURL
	admission, err := apiAdmissionFor(cfg, s.cp)
	if err != nil {
		return nil, err
	}
	ctrlModule.admission = admission
	if cfg.PrincipalAuth != nil {
		ctrlModule.principalAuth = cfg.PrincipalAuth
		ctrlModule.authorizer = cfg.Authorizer
		ctrlModule.audit = cfg.AuditSink
	}

	// Default modules are prepended so a caller that also uses WithModule to
	// add a custom module still gets the core API surface; the default
	// modules' paths (/v1/runners/*, /v1/workflows, /v1/executions/) do not
	// overlap with each other.
	s.modules = append([]Module{
		newRunnerProtocolModule(s.cp),
		ctrlModule,
	}, s.modules...)
	s.ctrl = ctrlModule
	// The management module is opt-in (R5): it is only registered when
	// WithManagement was passed. Registration happens here, after s.cp is
	// guaranteed non-nil, so the module never sees a nil ControlPlane even
	// when WithManagement is ordered before an injected/built ControlPlane.
	if s.enableManagement {
		mgmt := newManagementModule(s.cp)
		mgmt.metrics = cfg.Metrics
		// The dead-letter replay dispatch inside the module's prefix handler
		// creates work, so it passes through the same admission layer as the
		// execution routes (the shared authz wrapper consults the holder).
		mgmt.admission = admission
		mgmt.ready = s.readiness
		// Runner-pool token and issued-identity management dependencies are
		// injected after construction so unrelated management-module tests keep
		// their narrow setup.
		mgmt.codes = cfg.RegistrationCodes
		mgmt.issued = cfg.IssuedIdentities
		mgmt.pools = cfg.RunnerPools
		mgmt.registrationCodeTTL = cfg.RegistrationCodeTTL
		if cfg.PrincipalAuth != nil {
			mgmt.principalAuth = cfg.PrincipalAuth
			mgmt.authorizer = cfg.Authorizer
			mgmt.audit = cfg.AuditSink
		}
		s.modules = append(s.modules, mgmt)
	}
	// The supply module registers only when BOTH a PrincipalAuthenticator and a
	// supply store are configured. There is no unauthenticated fallback: an
	// endpoint that rewrites production cleansing rules must 404 rather than
	// serve open. See module_supply.go.
	if cfg.PrincipalAuth != nil && cfg.Supplies != nil {
		sup := newSupplyModule(cfg.Supplies)
		sup.principalAuth = cfg.PrincipalAuth
		sup.authorizer = cfg.Authorizer
		sup.audit = cfg.AuditSink
		sup.encryptor = supplyEncryptorFor(cfg, s.cp)
		sup.RequireEncryptedAccept = cfg.RequireEncryptedSupplyAccept
		s.modules = append(s.modules, sup)
	}
	// The artifact module registers under the same conditions and for the same
	// reason: without a PrincipalAuthenticator there is no namespace, and
	// without a namespace the per-tenant reference check that is the endpoint's
	// entire authorization cannot run. See module_artifact.go.
	if cfg.PrincipalAuth != nil && cfg.Artifacts != nil {
		art := newArtifactModule(cfg.Artifacts)
		art.validators = cfg.ArtifactValidators
		art.principalAuth = cfg.PrincipalAuth
		art.authorizer = cfg.Authorizer
		art.audit = cfg.AuditSink
		// s.cp.Authenticator() (not cfg.Auth) so the namespace-declaration check
		// sees the SAME runner-protocol authenticator instance the runner
		// protocol itself enforces, whether cp was built internally by New or
		// injected via WithControlPlane (the e2e harness path) -- see
		// ControlPlane.Authenticator's doc comment.
		art.runnerAuth = s.cp.Authenticator()
		s.modules = append(s.modules, art)
	}
	// The webhook module is the other side of "the control plane hosts the entry
	// units": wherever entry units are dispatched as durable activations, a
	// webhook entry has no runner to live on, so this process serves its route.
	// The gate is the same one the activation path uses (an EntryActivationStore
	// is configured), so "no activation is written for a webhook unit" and "this
	// route exists" cannot drift apart -- a deployment that hosts no activations
	// keeps the embedded engine's WebhookRuntime and serves no such route.
	//
	// Unlike every other module this one is NOT gated on PrincipalAuth: its
	// authentication is the per-entry HMAC signature, not a platform principal
	// (see module_webhook.go). It is gated on the supplies store instead, since
	// a deployment that cannot read the secret can never authenticate a caller
	// and would serve a route that answers 503 to everything.
	if s.cp.EntryActivationStore() != nil && cfg.Supplies != nil {
		hook := newWebhookModule(s.cp)
		hook.supplies = cfg.Supplies
		hook.log = cfg.Logger
		hook.admission = admission
		s.modules = append(s.modules, hook)
		// Registration must refuse a server-hosted webhook entry that declares
		// no secret. The flag is derived from the same predicate that mounted the
		// route above, so "this process serves webhook routes" has one answer.
		ctrlModule.webhookRoutesHosted = true
	}
	// The public resume-callback route is mounted unconditionally so the path
	// shape is stable across deployments. Without a usable HMAC key (or a store
	// with the single-use nonce capability) every request fails closed with 501
	// resume_callback_unsupported; a 404 would read as "this server is older
	// than the URL", which is a different and misleading answer.
	cb := newResumeCallbackModule(s.cp)
	cb.key = append([]byte(nil), cfg.ResumeCallbackKey...)
	cb.admission = admission
	cb.log = cfg.Logger
	s.modules = append(s.modules, cb)
	return s, nil
}

// supplyEncryptorFor decides which SupplyContentEncryptor the supply module
// should use. An explicitly configured cfg.SupplyEncryptor always wins (tests
// set it directly and must not be overridden). Otherwise it falls back to
// cp.SupplyEncryptor(), which is populated whether cp was built internally by
// buildControlPlane or injected via WithControlPlane -- both paths must reach
// the same wiring, since the e2e harness exercises the latter.
//
// cp.SupplyEncryptor() returns a *control.SupplyEncryptor, which is nil when
// encryption was never enabled on that control plane. That nil must be
// checked on the concrete pointer type BEFORE any assignment to the
// SupplyContentEncryptor interface: assigning a nil *control.SupplyEncryptor
// to an interface variable produces a non-nil interface value (the typed-nil
// trap), which would make module_supply.go's `m.encryptor != nil` guard pass
// and then panic calling Encrypt on a nil receiver.
func supplyEncryptorFor(cfg Config, cp *control.ControlPlane) SupplyContentEncryptor {
	if cfg.SupplyEncryptor != nil {
		return cfg.SupplyEncryptor
	}
	if enc := cp.SupplyEncryptor(); enc != nil {
		return enc
	}
	return nil
}

// metricsInboxFor returns the control plane's proxied-metrics gatherer, or nil.
//
// The nil check is on the CONCRETE pointer before it becomes an interface: a
// typed nil assigned to prometheus.Gatherer yields a non-nil interface whose
// method calls would then panic inside promhttp on every scrape. Same trap
// documented at supplyEncryptorFor.
func metricsInboxFor(cp *control.ControlPlane) prometheus.Gatherer {
	if cp == nil {
		return nil
	}
	inbox := cp.MetricsInbox()
	if inbox == nil {
		return nil
	}
	return inbox
}

// entryActivationStoreTTL bounds how long an untouched EntryActivation record
// survives in the durable (Redis) store. It comfortably exceeds the reconcile
// period + lease TTL so a live-but-idle activation is never evicted between
// reconcile passes; every write refreshes it.
const entryActivationStoreTTL = 24 * time.Hour

// errKafkaQueueNoRedis is returned when Config.KafkaQueue is set but no Redis
// is configured. The in-memory backend has no task transport to replace, so the
// setting cannot take effect; failing startup beats running on a transport the
// operator did not choose.
var errKafkaQueueNoRedis = errors.New("apiserver: Config.KafkaQueue requires a Redis-backed control plane (set RedisAddr or RedisConfig); the in-memory backend has no task transport to replace")

// kafkaQueueObserver returns the producer-side observer that counts Kafka
// produce errors, or nil when there is nothing to observe. Only the Kafka
// transport has such a series (the Asynq path has none), so the observer exists
// only when Kafka was selected and metrics are on: a default deployment
// registers and exports nothing new.
func kafkaQueueObserver(cfg Config) distributed.QueueObserver {
	if cfg.KafkaQueue == nil || cfg.Metrics == nil {
		return nil
	}
	return metrics.NewKafkaQueueMetrics(cfg.Metrics)
}

// errBlobNoRedis is returned when Config.Blob is set but no Redis is configured.
// The blob layer extends the durable Redis-backed mode, which the in-memory
// backend does not have, so the setting cannot take effect; failing startup
// beats running with large payloads still inline.
var errBlobNoRedis = errors.New("apiserver: Config.Blob requires a Redis-backed control plane (set RedisAddr or RedisConfig); the in-memory backend has no blob layer")

// blobObserver returns the metrics adapter for the blob layer, or nil when
// there is nothing to install: no blob selection, no metrics, or an observer
// the caller already supplied. A default deployment registers and exports
// nothing new.
func blobObserver(cfg Config) distributed.BlobObserver {
	if cfg.Blob == nil || cfg.Blob.Observer != nil || cfg.Metrics == nil {
		return nil
	}
	return metrics.NewBlobMetrics(cfg.Metrics)
}

// buildControlPlane assembles a *control.ControlPlane from cfg. It mirrors
// cmd/server's buildControlPlane for backend selection (memory when neither
// RedisAddr nor RedisConfig is set, distributed otherwise) but does NOT start
// a metrics HTTP server — cfg.Metrics is passed through verbatim and is the
// caller's responsibility to construct.
func buildControlPlane(cfg Config) (*control.ControlPlane, error) {
	ccfg := control.Config{
		Auth:                            cfg.Auth,
		RegistrationCodes:               cfg.RegistrationCodes,
		IssuedIdentities:                cfg.IssuedIdentities,
		RunnerPools:                     cfg.RunnerPools,
		RunnerInstanceIdleTTL:           cfg.RunnerInstanceIdleTTL,
		RunnerInstancePruneInterval:     cfg.RunnerInstancePruneInterval,
		EntryNamespaces:                 cfg.EntryNamespaces,
		OwnedNamespaces:                 cfg.OwnedNamespaces,
		TrustedProxies:                  cfg.TrustedProxies,
		IdentityTTL:                     cfg.IdentityTTL,
		LeaseTTL:                        cfg.LeaseTTL,
		MaxActiveExecutionsPerNamespace: cfg.MaxActiveExecutionsPerNamespace,
		DiagnosticSnapshots:             cfg.DiagnosticSnapshots,
		DeadQueuedAssignmentReapPeriod:  cfg.DeadQueuedAssignmentReapPeriod,
		DeadQueuedAssignmentReapBatch:   cfg.DeadQueuedAssignmentReapBatch,
		AssignmentQueueLanes:            cfg.AssignmentQueueLanes,
		AssignmentQueueLaneWriteMode:    cfg.AssignmentQueueLaneWriteMode,
		EnrollmentRunnerIDPrefix:        cfg.EnrollmentRunnerIDPrefix,
		Logger:                          cfg.Logger,
		Metrics:                         cfg.Metrics,
		Tracer:                          cfg.Tracer,
		Supplies:                        cfg.Supplies,
		EnableSupplyEncryption:          cfg.EnableSupplyEncryption,
		SupplyKeyRotationPeriod:         cfg.SupplyKeyRotationPeriod,
		EnableMetricsProxy:              cfg.EnableRunnerMetricsProxy,
		MetricsReportInterval:           cfg.RunnerMetricsInterval,
	}

	useRedis := cfg.RedisConfig != nil || cfg.RedisAddr != ""
	if !useRedis {
		if cfg.KafkaQueue != nil {
			return nil, errKafkaQueueNoRedis
		}
		if cfg.Blob != nil {
			return nil, errBlobNoRedis
		}
		memOpts := []backendlocal.Option{
			backendlocal.WithConcurrency(cfg.Concurrency),
			// The same cfg.Logger the distributed branch below has always
			// received. Without it the in-memory queue drops permanently-failed
			// and retry-exhausted tasks with no record at all, so a single-node
			// deployment loses the diagnostics its Redis-backed sibling keeps.
			backendlocal.WithQueueLogger(cfg.Logger),
		}
		if cfg.Metrics != nil {
			// The same concurrency-orphan observer the distributed branch
			// wires: the in-memory store runs the periodic sweep and the
			// promotion repair too, so a single-node deployment must report
			// those convergences on xflow_orphan_reclaimed_total as well.
			memOpts = append(memOpts,
				backendlocal.WithOrphanReclaimObserver(metrics.NewOrphanReclaimMetrics(cfg.Metrics)),
			)
		}
		ccfg.Backend = backendlocal.New(memOpts...)
		// In-memory EntryActivation store so the node-generic reconciler runs and
		// register/deregister derive activations even on the single-node path.
		ccfg.EntryActivationStore = control.NewMemoryEntryActivationStore()
	} else {
		opts := []distributed.Option{
			distributed.WithConcurrency(cfg.Concurrency),
			distributed.WithStateLogger(cfg.Logger),
			distributed.WithConsumer(true),
			distributed.WithOutboxDiscoveryPage(cfg.OutboxDiscoveryPage),
			distributed.WithOutputCompression(cfg.OutputCompression),
			// Producer-side backpressure. Both option setters ignore
			// non-positive values, so an unconfigured server stays on the
			// disabled default and the transport starts no sampler.
			distributed.WithQueueMaxDepth(cfg.QueueMaxDepth),
			distributed.WithQueueDepthSampleInterval(cfg.QueueDepthSampleInterval),
			// The backend derives the leader key, sweep scope and queue names
			// from the same set the control plane filters its workers by.
			distributed.WithOwnedNamespaces(cfg.OwnedNamespaces),
		}
		if cfg.KafkaQueue != nil {
			opts = append(opts, distributed.WithKafkaQueue(*cfg.KafkaQueue))
		}
		if obs := kafkaQueueObserver(cfg); obs != nil {
			opts = append(opts, distributed.WithQueueObserver(obs))
		}
		if cfg.Blob != nil {
			// A copy, so the observer default never reaches the caller's struct.
			bc := *cfg.Blob
			if obs := blobObserver(cfg); obs != nil {
				bc.Observer = obs
			}
			opts = append(opts, distributed.WithBlobStore(bc))
		}
		if cfg.Metrics != nil {
			opts = append(opts,
				distributed.WithAuditObserver(metrics.NewAuditMetrics(cfg.Metrics)),
				distributed.WithLeaseObserver(metrics.NewLeaseMetrics(cfg.Metrics)),
				// Concurrency-orphan convergences (sweep, promotion repair,
				// Cancel self-heal and the operator reset) are reported from the
				// store, which holds the narrow observer interface.
				distributed.WithOrphanReclaimObserver(metrics.NewOrphanReclaimMetrics(cfg.Metrics)),
				// Queue depth/oldest-pending age: the pre-loss residency signal
				// that keeps working even when the consumer is too stalled to
				// report anything itself.
				distributed.WithQueueStatsObserver(metrics.NewQueueStatsMetrics(cfg.Metrics)),
			)
		}
		var b *distributed.Backend
		var err error
		if cfg.RedisConfig != nil {
			opts = append(opts, distributed.WithRedisConfig(*cfg.RedisConfig))
			b, err = distributed.New("", cfg.Store, opts...)
		} else {
			b, err = distributed.New(cfg.RedisAddr, cfg.Store, opts...)
		}
		if err != nil {
			return nil, err
		}
		ccfg.Backend = b
		// Redis-backed EntryActivation store so the reconciler fences seeds by
		// generation and delivers directives across replicas. The TTL bounds how
		// long an untouched activation record survives; every write refreshes it.
		ccfg.EntryActivationStore = b.NewEntryActivationStore(entryActivationStoreTTL)
	}

	// Select the workflow registry the same way the backend is selected: reuse
	// the backend provider's registry (memory registry for the in-memory path,
	// the durable one for the distributed path). control.NewControlPlane also
	// falls back to the backend registry when Config.WorkflowRegistry is nil, but
	// selecting it explicitly here keeps the apiserver's wiring self-describing.
	ccfg.WorkflowRegistry = ccfg.Backend.WorkflowRegistry()

	return control.NewControlPlane(ccfg)
}

// Handler returns the HTTP handler exposing the Runner Protocol and workflow
// APIs. With no HTTPModule registered it is a transparent passthrough to the
// control plane's handler; with HTTPModules present the routes are mounted
// onto a fresh mux. Middleware is applied outermost-last so the first
// registered middleware runs first. When a Tracer is configured, OTel
// request tracing is applied as the outermost layer.
func (s *APIServer) Handler() http.Handler {
	h := s.cp.Handler()
	if hasHTTPModule(s.modules) {
		mux := http.NewServeMux()
		for _, m := range s.modules {
			if hm, ok := m.(HTTPModule); ok {
				hm.RegisterHTTP(mux)
			}
		}
		h = mux
	}
	for i := len(s.middleware) - 1; i >= 0; i-- {
		h = s.middleware[i](h)
	}
	if s.cfg.Tracer != nil {
		h = tracing.Middleware(s.cfg.Tracer, h)
	}
	return h
}

// RegisterGRPC registers the Runner Protocol service onto g. With no
// GRPCModule registered it registers the control plane's runner protocol
// server directly; with GRPCModules present each module owns its own
// registration.
func (s *APIServer) RegisterGRPC(g *grpc.Server) {
	if !hasGRPCModule(s.modules) {
		runnerpb.RegisterRunnerProtocolServer(g, s.cp.GRPCServer())
		return
	}
	for _, m := range s.modules {
		if gm, ok := m.(GRPCModule); ok {
			gm.RegisterGRPC(g)
		}
	}
}

// Start binds the dispatcher, begins leader election, and starts the lease
// sweeper. Transparent passthrough to the underlying ControlPlane.
func (s *APIServer) Start(ctx context.Context) error {
	return s.cp.Start(ctx)
}

// Shutdown stops the sweeper, resigns leadership, and unwinds the queue
// binding. Transparent passthrough to the underlying ControlPlane.
func (s *APIServer) Shutdown(ctx context.Context) error {
	if s.readiness != nil {
		s.readiness.markShuttingDown()
	}
	// Embedded hosts may call Shutdown without ever calling Run; close the
	// stream broadcast here too so no SSE handler outlives the server.
	s.broadcastShutdown()
	return s.cp.Shutdown(ctx)
}

// broadcastShutdown closes the SSE shutdown channel exactly once. It is
// idempotent because Run and Shutdown can both reach it.
func (s *APIServer) broadcastShutdown() {
	s.shutdownOnce.Do(func() {
		if s.shutdownCh != nil {
			close(s.shutdownCh)
		}
	})
}

// IsLeader reports whether this replica currently holds leadership.
// Transparent passthrough to the underlying ControlPlane.
func (s *APIServer) IsLeader() bool { return s.cp.IsLeader() }

// TLSReloader returns the live TLS material holder Run installed, or nil when
// TLS was never configured (plaintext) or Run has not started the transports
// yet. A caller (typically a host process's SIGHUP handler) uses the returned
// value's Reload method to re-read the certificate/key/client-CA files
// without restarting the listener; see TLSReloader.Reload.
func (s *APIServer) TLSReloader() *TLSReloader { return s.tlsReloader.Load() }

// Backend returns the control-plane backend provider. It is the authoritative
// execution-state store (engine StateStore) and, for the distributed backend,
// the Redis leader elector. Exposed so a host program (e.g. cmd/server) can
// wire leader-gated background workers — the T9 audit reconcile worker uses
// Backend().State() as its AdmissionAuthority and IsLeader() as its leader
// gate. Returns the backend even when the APIServer does not own the control
// plane (an injected one); callers type-assert the capabilities they need.
func (s *APIServer) Backend() backend.Provider { return s.cp.Backend() }

// Engine returns the control plane's single scheduling core for trusted
// in-process composition. It does not transfer lifecycle ownership.
func (s *APIServer) Engine() *engine.Engine { return s.cp.SchedulingCore() }

// ControlServer returns the runner-protocol HTTP server of the underlying
// control plane. An embedded host uses it to build an in-process runner
// transport bound to the same control plane it serves — see
// control.Server.InProcessRunnerClient and xflow.WithRunnerControlPlane. It
// does not transfer lifecycle ownership.
func (s *APIServer) ControlServer() *control.Server { return s.cp.RunnerServer() }

// SupplyObserved returns the sink of runner-reported applied supply hashes, or
// nil when no store.Supplies was configured. Transparent passthrough to the
// underlying ControlPlane.
//
// Read-only in practice: it answers "which content hash has runner X actually
// applied for supply node N", which is the direct analogue of Kubernetes'
// observedGeneration. Compare a value here against store.SupplyResource's
// ContentHash for the same supply to decide whether a publish has converged —
// both sides are the same string, so no hashing is involved.
//
// Two properties a consumer must not design around:
//   - The inner key is the supply's (namespace, name) identity, not the resource
//     name: the reports key on the identity the runner applies content under,
//     while the hash itself comes from the resource the node names.
//   - Record is whole-replacement, not merge, and leader failover legitimately
//     clears the whole thing. Display it; never gate publishing on it, or a
//     routine failover wedges the publish path.
func (s *APIServer) SupplyObserved() control.SupplyObservedSink {
	return s.cp.SupplyObserved()
}

// RegisterWorkflow compiles def and persists the compiled graph in the workflow
// registry, exactly as POST /v1/workflows/register does — same registry key,
// same definition hash, same entry-activation derivation. It returns the
// server-assigned workflow ID and the compiler's non-fatal warnings.
//
// This is the in-process entry point for an embedded control plane, whose host
// holds the definition as a Go value and has no HTTP client pointed at itself.
// ns is authoritative and is written onto def; whatever namespace def carried is
// overwritten, so an in-process caller has no more say over namespace than an
// HTTP one. Note that this bypasses the authz wrapper by construction: the
// caller is the host process, which already has full control of the server.
//
// A definition the compiler rejects comes back wrapped in *WorkflowCompileError.
func (s *APIServer) RegisterWorkflow(ctx context.Context, ns namespace.Namespace, def *types.WorkflowDef) (types.WorkflowID, []string, error) {
	if s.ctrl == nil {
		return "", nil, errors.New("apiserver: workflow control module not initialized")
	}
	if def == nil {
		return "", nil, errors.New("apiserver: workflow definition must not be nil")
	}
	if err := validateWorkflowRegistrationDefinition(def); err != nil {
		return "", nil, err
	}
	if ns == "" {
		ns = namespace.Default
	}
	id, diag, err := s.ctrl.registerWorkflow(ctx, ns, def)
	return id, diag.Warnings, err
}

// ReplaceWorkflow is RegisterWorkflow, except that a DIFFERENT definition
// already registered under the same (namespace, name, version) key is
// deregistered first instead of rejected as a conflict. An identical definition
// still registers idempotently and nothing is removed.
//
// It exists for the embedded host whose workflow definition is derived from its
// own configuration — a topic name, a rebuilt wasm artifact — and which
// therefore presents a changed definition under an unchanged key on some
// restart. RegisterWorkflow answers that with a conflict the host cannot
// resolve: it has no way to remove the old record in-process, so it fails on
// that boot and every boot after it, while the previous definition stays
// registered and running.
//
// Use it only where the caller genuinely owns the key. Two hosts publishing
// DIFFERENT definitions under one key will replace each other in turn, tearing
// down and re-deriving the entry activations on each pass.
func (s *APIServer) ReplaceWorkflow(ctx context.Context, ns namespace.Namespace, def *types.WorkflowDef) (types.WorkflowID, []string, error) {
	if s.ctrl == nil {
		return "", nil, errors.New("apiserver: workflow control module not initialized")
	}
	if def == nil {
		return "", nil, errors.New("apiserver: workflow definition must not be nil")
	}
	if err := validateWorkflowRegistrationDefinition(def); err != nil {
		return "", nil, err
	}
	if ns == "" {
		ns = namespace.Default
	}
	id, diag, err := s.ctrl.replaceWorkflow(ctx, ns, def)
	return id, diag.Warnings, err
}

// RemoveWorkflow deregisters the workflow addressed by id — the in-process
// entry point behind DELETE /v1/workflows/{id}, for an embedded host whose own
// process holds the control plane.
//
// It delegates to the module method that serves the HTTP route, so the
// ordering contract is identical: the workflow's desired entry activations are
// cleared BEFORE the registry record is removed, making a partial failure
// retryable and leaving no orphaned Desired activation that the reconciler
// would keep honoring. Removing an id that names no workflow in ns is
// backend.ErrWorkflowNotFound.
//
// Like RegisterWorkflow and ReplaceWorkflow, it bypasses the authz wrapper by
// construction: the caller is the host process, which already has full control
// of the server. ns is authoritative and defaults to namespace.Default when
// empty.
func (s *APIServer) RemoveWorkflow(ctx context.Context, ns namespace.Namespace, id types.WorkflowID) error {
	if s.ctrl == nil {
		return errors.New("apiserver: workflow control module not initialized")
	}
	if id == "" {
		return backend.ErrWorkflowNotFound
	}
	if ns == "" {
		ns = namespace.Default
	}
	return s.ctrl.deregisterWorkflow(ctx, ns, id)
}

// RemoveWorkflowByName is RemoveWorkflow for an embedded host that knows the
// (name, version) identity it registered under but not the server-issued id.
// Resolution and removal are both scoped to ns; a name that exists only in
// another namespace is backend.ErrWorkflowNotFound.
//
// version must be the value that was registered. The builder's default is
// "v1", so a host that never calls Version registers and removes under "v1".
func (s *APIServer) RemoveWorkflowByName(ctx context.Context, ns namespace.Namespace, name, version string) error {
	if s.ctrl == nil {
		return errors.New("apiserver: workflow control module not initialized")
	}
	if ns == "" {
		ns = namespace.Default
	}
	return s.ctrl.deregisterWorkflowByKey(ctx, ns, name, version)
}

// ListWorkflowVersions returns the version history of the workflow addressed by
// id — the in-process entry point behind GET /v1/workflows/{id}/versions, for
// an embedded host whose own process holds the control plane.
//
// It delegates to the module that serves the HTTP route, so the two cannot
// disagree on the contents, the order (current version first, then retired
// versions newest-retirement first), or the distinction between an id that
// names no workflow (backend.ErrWorkflowNotFound) and a registry without
// version history. ns is the scope to resolve the record in, and is used as
// given — an embedded host that addresses the workflow by id alone passes the
// namespace its context carries (namespace.FromContext), exactly as an
// in-process registration would.
func (s *APIServer) ListWorkflowVersions(ctx context.Context, ns namespace.Namespace, id types.WorkflowID) ([]backend.WorkflowVersionInfo, error) {
	if s.ctrl == nil {
		return nil, errors.New("apiserver: workflow control module not initialized")
	}
	if id == "" {
		return nil, backend.ErrWorkflowNotFound
	}
	return s.ctrl.listWorkflowVersions(ctx, ns, id)
}

// RollbackWorkflow installs a retired version of the workflow addressed by id
// as its current record, under the same id — the in-process entry point behind
// POST /v1/workflows/{id}/rollback, and the same single implementation:
// an atomic compare-and-swap that appends the version it replaces to history.
//
// An empty or current version is the idempotent no-op (Unchanged in the
// result); an unknown one is backend.ErrWorkflowVersionNotFound; a payload the
// current compiler no longer reproduces is
// backend.ErrWorkflowVersionUnavailable. ns has the same meaning as on
// ListWorkflowVersions.
func (s *APIServer) RollbackWorkflow(ctx context.Context, ns namespace.Namespace, id types.WorkflowID, version string) (WorkflowRollbackResult, error) {
	if s.ctrl == nil {
		return WorkflowRollbackResult{}, errors.New("apiserver: workflow control module not initialized")
	}
	if id == "" {
		return WorkflowRollbackResult{}, backend.ErrWorkflowNotFound
	}
	return s.ctrl.rollbackWorkflow(ctx, ns, id, version, "")
}

// GetWorkflowVersion returns one version of the workflow addressed by id —
// current or retired — with its full definition, behind
// GET /v1/workflows/{id}/versions/{version}. The current version resolves to
// the live record and a retired one to the payload captured when it was
// retired; an unknown version is backend.ErrWorkflowVersionNotFound and an id
// that names no workflow is backend.ErrWorkflowNotFound. ns has the same
// meaning as on ListWorkflowVersions.
//
// The result is not verified against the current compiler; a caller that is
// about to EXECUTE the version must go through a path that verifies it (the
// execute-by-version route, or the SDK's WithWorkflowVersion), which is where
// fail-closed lives.
func (s *APIServer) GetWorkflowVersion(ctx context.Context, ns namespace.Namespace, id types.WorkflowID, version string) (backend.WorkflowRecord, error) {
	if s.ctrl == nil {
		return backend.WorkflowRecord{}, errors.New("apiserver: workflow control module not initialized")
	}
	if id == "" {
		return backend.WorkflowRecord{}, backend.ErrWorkflowNotFound
	}
	if version == "" {
		return backend.WorkflowRecord{}, backend.ErrWorkflowVersionNotFound
	}
	return s.ctrl.getWorkflowVersion(ctx, ns, id, version)
}

// hasHTTPModule reports whether any registered module implements HTTPModule.
func hasHTTPModule(modules []Module) bool {
	for _, m := range modules {
		if _, ok := m.(HTTPModule); ok {
			return true
		}
	}
	return false
}

// hasGRPCModule reports whether any registered module implements GRPCModule.
func hasGRPCModule(modules []Module) bool {
	for _, m := range modules {
		if _, ok := m.(GRPCModule); ok {
			return true
		}
	}
	return false
}
