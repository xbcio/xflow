package distributed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"regexp"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/backend/providers/distributed/internal/queue"
	asynqtransport "github.com/xbcio/xflow/backend/providers/distributed/internal/queue/asynq"
	"github.com/xbcio/xflow/backend/providers/distributed/internal/rstate"
	"github.com/xbcio/xflow/backend/providers/distributed/internal/timeout"
	"github.com/xbcio/xflow/backend/providers/distributed/internal/trigger"
	"github.com/xbcio/xflow/backend/providers/distributed/internal/workflowreg"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// defaultLeaderLeaseTTL is the Redis lease TTL backing LeaderElector. Renewal
// runs at ttl/3, so a crashed leader is detected and replaced within roughly
// one TTL window.
const defaultLeaderLeaseTTL = 15 * time.Second

// QueueObserver receives producer-side enqueue outcomes from the task
// transport. It is a technology-neutral alias for queue.Observer so metrics
// code can implement it without importing a concrete broker package.
type QueueObserver = queue.Observer

// QueueProduceErrorObserver is the optional extension of QueueObserver that a
// transport able to classify its own produce failures calls once per failed
// enqueue, with a kind from a fixed vocabulary. It is an alias for
// queue.ProduceErrorObserver, so metrics code can implement it without
// importing a concrete broker package. Only the Kafka transport reports kinds.
type QueueProduceErrorObserver = queue.ProduceErrorObserver

// QueueKafkaStatsObserver is the optional extension of QueueObserver that the
// Kafka transport's consumer calls on the stats interval with consumer group lag
// and dead-letter depth. It is an alias for queue.KafkaStatsObserver, so metrics
// code can implement it without importing a concrete broker package. Kafka's
// numbers are kept apart from QueueStatsObserver, whose Asynq pending/active/
// retry samples they do not match.
type QueueKafkaStatsObserver = queue.KafkaStatsObserver

// QueueStatsObserver receives periodic queue-depth samples from a consumer's
// queues (pending/active/retry counts and oldest-pending age). It is a
// technology-neutral alias for queue.StatsObserver, kept structural so metrics
// code can implement it without importing a concrete broker package.
type QueueStatsObserver = queue.StatsObserver

// AuditObserver, LeaseObserver, and AuditStats are the state-store
// observability contracts. They live in the internal rstate package; these
// aliases preserve the distributed public API so existing metrics
// implementations keep satisfying them unchanged.
type (
	AuditObserver = rstate.AuditObserver
	LeaseObserver = rstate.LeaseObserver
	AuditStats    = rstate.AuditStats
)

// ShutdownReport captures the outcomes of releasing the backend's owned
// resources during normal shutdown. All fields are nil when shutdown cleanup
// succeeds; otherwise each field carries the error returned by the matching
// Close call.
//
// Observers and log sinks must not emit these errors verbatim in production:
// close errors may contain DSNs or credentials. The built-in fallback logging
// paths redact URL credentials and common query parameters before printing, but
// external observers receive the raw error and are responsible for their own
// sanitization.
type ShutdownReport struct {
	TransportErr error
	RedisErr     error
	PoolErr      error
}

// ShutdownObserver receives the ShutdownReport after a normal stop completes.
// Implementations must be non-blocking: the observer is called synchronously
// inside the sync.Once-guarded stop path. The report is delivered raw; observers
// and downstream log sinks must sanitize any sensitive substrings (DSNs,
// passwords, tokens) before emitting them.
type ShutdownObserver interface {
	OnShutdown(r ShutdownReport)
}

// Option configures the distributed backend.
type Option func(*config)

type config struct {
	concurrency             int
	execTTL                 time.Duration
	consumer                bool
	resourcePool            types.ResourcePool
	artifactCode            func(ctx context.Context, digest string) ([]byte, error)
	artifactStream          func(ctx context.Context, digest string, w io.Writer) error
	auditObserver           AuditObserver
	leaseObserver           LeaseObserver
	orphanObserver          engine.OrphanReclaimObserver
	shutdownObserver        ShutdownObserver
	logger                  engine.Logger
	transient               bool
	transientTTL            time.Duration
	transientCompletionTTL  time.Duration
	transport               queue.Transport
	kafkaQueue              *KafkaConfig
	blob                    *BlobConfig
	queueObserver           queue.Observer
	queueStatsObserver      queue.StatsObserver
	queueStatsInterval      time.Duration
	queueMaxDepth           int
	queueDepthInterval      time.Duration
	redisConfig             *RedisConfig
	outboxDiscoveryPage     int
	outboxReadyIndex        bool
	outputCompression       bool
	ownedNamespaces         []namespace.Namespace
	deadlineExpiredObserver engine.DeadlineExpiredObserver
}

// WithConcurrency sets the number of task consumer goroutines. Default is 10.
func WithConcurrency(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.concurrency = n
		}
	}
}

// WithExecTTL sets the TTL for all Redis keys belonging to an execution.
// Default is 24 hours.
func WithExecTTL(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.execTTL = d
		}
	}
}

// WithTransientMode enables transient Redis retention with a sliding active TTL
// and a shorter completion TTL.
func WithTransientMode(activeTTL, completionTTL time.Duration) Option {
	return func(c *config) {
		c.transient = true
		c.transientTTL = activeTTL
		c.transientCompletionTTL = completionTTL
	}
}

// WithConsumer controls whether Bind starts a task consumer, the timeout
// monitor and the execution deadline sweeper in this process. Disable it for
// API-only embedded SDK instances.
func WithConsumer(enabled bool) Option {
	return func(c *config) {
		c.consumer = enabled
	}
}

// WithResourcePool installs a process-scope ResourcePool. Worker pods that
// run DatabaseNode / GRPCNode benefit from a pool; API-only pods (consumer
// disabled) can leave it nil. Default is nil: resource-aware nodes
// (DatabaseNode/GRPCNode) error at runtime when invoked without a pool —
// production deployments should always inject a pool.
func WithResourcePool(p types.ResourcePool) Option {
	return func(c *config) { c.resourcePool = p }
}

// WithArtifactCodeResolver installs a script-artifact resolver for the embedded
// dispatcher. ScriptNode calls Input.ArtifactCode(ctx, digest) at Execute time.
func WithArtifactCodeResolver(fn func(ctx context.Context, digest string) ([]byte, error)) Option {
	return func(c *config) { c.artifactCode = fn }
}

// WithArtifactStreamResolver installs a large-artifact stream resolver for the
// embedded dispatcher. Native nodes call Input.ArtifactStream at Execute time.
func WithArtifactStreamResolver(fn func(ctx context.Context, digest string, w io.Writer) error) Option {
	return func(c *config) { c.artifactStream = fn }
}

// WithAuditObserver installs an external observer for audit-store dual-write
// outcomes. Redis is the system of record for scheduling state; the sqlstore
// audit trail is a best-effort mirror written after the Redis commit, and a
// failed audit write is logged/counted but never rolls back or blocks the
// Redis path (see the "Redis as system of record" section of
// internal/rstate/doc.go). This observer is the hook for ops/metrics to count
// and reconcile audit failures. Composes with the built-in atomic counters
// reachable via (*Backend).AuditStats().
func WithAuditObserver(obs AuditObserver) Option {
	return func(c *config) {
		if obs != nil {
			c.auditObserver = obs
		}
	}
}

// WithLeaseObserver installs an external observer for Redis lease acquisition,
// expiry-index scans, and index repairs. It is optional and must not block the
// state-store hot path.
func WithLeaseObserver(obs LeaseObserver) Option {
	return func(c *config) {
		if obs != nil {
			c.leaseObserver = obs
		}
	}
}

// WithOrphanReclaimObserver installs an external observer for applied
// concurrency-orphan convergences (the periodic sweep, promotion repair,
// Cancel's self-heal, and the operator reset surface). It is optional and must
// not block the maintenance path. A nil observer reports nothing.
func WithOrphanReclaimObserver(obs engine.OrphanReclaimObserver) Option {
	return func(c *config) {
		if obs != nil {
			c.orphanObserver = obs
		}
	}
}

// WithDeadlineExpiredObserver installs an external observer for the executions
// the embedded deadline sweeper drives into timeout. It is optional and must
// not block the sweep.
//
// Without one the sweeper still expires overdue executions; it just reports
// nothing, which leaves xflow_execution_deadline_expired_total{source="embedded"}
// at zero for a NewCluster deployment that has no control plane to report the
// transition. Never install it on the control-plane path: there the sweeper's
// own leader-gated pass reports the same expiry as source=sweeper, and two
// owners would make the source of one transition non-deterministic. The same
// holds for a NewCluster that shares its Redis with a control plane: the
// embedded sweeper cannot tell a server is running its own pass, both drive the
// same deadline index, and one expiry can then be counted as embedded and as
// sweeper in an order neither side controls.
//
// The report is at-least-once, not exactly-once: the timeout write is fenced
// and read back, so several embedded sweepers over one Redis can each observe
// the same transition and each report it. Treat the count as an upper bound on
// the expirations behind it, never as one report per expiry.
func WithDeadlineExpiredObserver(obs engine.DeadlineExpiredObserver) Option {
	return func(c *config) {
		if obs != nil {
			c.deadlineExpiredObserver = obs
		}
	}
}

// WithStateLogger installs a logger used by the audit wrapper for failed
// dual-writes. Optional; without one, audit failures are still counted via
// the observer/counters but not logged.
func WithStateLogger(l engine.Logger) Option {
	return func(c *config) {
		if l != nil {
			c.logger = l
		}
	}
}

// WithOutboxDiscoveryPage sizes the outbox dispatcher's per-drain discovery
// page. Zero (the default) keeps engine.DefaultOutboxDiscoveryPage.
//
// It is exposed rather than fixed because the page is the dispatcher's
// discovery ceiling on a Redis-backed keyspace: SCAN's COUNT counts keys
// examined, so the share of a ready backlog one drain can reach is page over
// total keys. A deployment whose keyspace has outgrown the default discovers
// ready work more slowly than it creates it, and the outbox backlog then grows
// even though delivery itself is healthy. See engine.WithOutboxDiscoveryPage.
//
// Since the store can answer discovery from its readiness index, this page now
// bounds the throttled SWEEP that backstops a missed registration rather than
// the whole discovery path — see WithOutboxReadyIndex. It is still the ceiling
// for a backend that has no index, and still the bound on how long a
// registration the index missed can stay invisible.
func WithOutboxDiscoveryPage(page int) Option {
	return func(c *config) {
		if page > 0 {
			c.outboxDiscoveryPage = page
		}
	}
}

// WithOutboxReadyIndex enables or disables the store's best-effort outbox
// readiness index. It is enabled by default.
//
// The index is an accelerator, not part of the state machine: discovery reads
// it in time proportional to the ready backlog instead of walking the keyspace,
// and a registration it misses is still found by the keyspace sweep. Disabling
// it restores scanning-based discovery exactly — it costs throughput, never
// delivery. See rstate's state_outbox_index.go for the whole contract, and
// WithOutboxDiscoveryPage for the page that bounds the sweep either way.
func WithOutboxReadyIndex(enabled bool) Option {
	return func(c *config) {
		c.outboxReadyIndex = enabled
	}
}

// WithOutputCompression stores node outputs — the largest values this backend
// keeps in Redis, one per node — zstd-compressed instead of as plain JSON. It
// is off by default.
//
// Reads are unaffected by the setting in either direction: the store recognises
// a compressed value by its frame header, so a process with this enabled and one
// without both read everything ever written. That is what makes the rollout
// order safe — ship the code everywhere first, then enable it — and what makes
// turning it back off a no-op rather than a migration.
//
// It is worth enabling where node outputs are large, which in practice means a
// workflow whose node emits a batch of records: the values are highly redundant,
// so the keyspace shrink is several-fold for negligible CPU. See
// rstate/output_codec.go for the measurements and the decoder's size bound.
func WithOutputCompression(enabled bool) Option {
	return func(c *config) {
		c.outputCompression = enabled
	}
}

// WithShutdownObserver installs an observer that receives a ShutdownReport
// after normal shutdown completes. When no observer is configured, shutdown
// errors are still logged via the configured engine.Logger, or via the
// standard log package if no logger is configured, so close failures are never
// silently swallowed. The raw error is delivered to the observer; callers must
// ensure observer-side sinks do not emit sensitive substrings such as DSNs or
// credentials in production.
func WithShutdownObserver(obs ShutdownObserver) Option {
	return func(c *config) {
		if obs != nil {
			c.shutdownObserver = obs
		}
	}
}

// WithTransport injects a custom task transport, replacing the default Asynq
// transport entirely. This is the seam that makes the queue technology
// pluggable: a broker only has to implement queue.Transport.
//
// The injected transport owns its queue names, so the per-deployment queue
// separation of WithOwnedNamespaces does not apply to it; New logs a warning
// when a dedicated deployment is combined with an injected transport. It is
// mutually exclusive with WithKafkaQueue: giving both makes New return an error
// instead of silently preferring one.
func WithTransport(t queue.Transport) Option {
	return func(c *config) {
		if t != nil {
			c.transport = t
		}
	}
}

// WithQueueObserver installs a producer-side enqueue observer on the default
// Asynq transport, or on the Kafka transport selected with WithKafkaQueue. It
// is ignored when a custom transport is injected via WithTransport (that
// transport carries its own observer wiring).
func WithQueueObserver(obs QueueObserver) Option {
	return func(c *config) {
		if obs != nil {
			c.queueObserver = obs
		}
	}
}

// WithQueueStatsObserver installs a periodic queue-depth observer on the
// consumer. The sample is the broker-side residency signal: it shows a backlog
// while tasks are still queued, including the case a stalled consumer cannot
// report at all. Sampling is disabled unless a consumer is started
// (WithConsumer) and the transport supports it.
func WithQueueStatsObserver(obs QueueStatsObserver) Option {
	return func(c *config) {
		if obs != nil {
			c.queueStatsObserver = obs
		}
	}
}

// WithQueueStatsInterval overrides how often the queue-depth observer is
// sampled, and how often the Kafka transport samples consumer group lag and
// dead-letter depth for an observer that implements QueueKafkaStatsObserver.
// Values <= 0 mean queue.DefaultStatsInterval.
func WithQueueStatsInterval(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.queueStatsInterval = d
		}
	}
}

// WithQueueMaxDepth bounds producer-side admission on the default Asynq
// transport: once a task's own asynq queue holds n or more pending+active
// tasks, the transport's TryEnqueue reports engine.ErrQueueFull instead of
// enqueuing. Zero (the default) disables the bound. Values <= 0 are ignored.
//
// Only FlushOutbox uses the non-blocking path, because it runs on a queue
// worker and must not park there; Enqueue keeps its blocking semantics. The
// depth is sampled (see WithQueueDepthSampleInterval), not counted exactly,
// so callers should expect a burst to overshoot the bound between samples. The
// fan-out safety this provides is still real: the flush stops once the sampled
// backlog reaches the bound and leaves the rest of the intent in the outbox.
//
// It is a construction error to combine it with WithTransport. The bound lives
// in the Asynq transport's depth sampler, and an injected transport is opaque
// to the backend: queue.Transport exposes neither a depth read nor an admission
// knob, so the bound cannot be applied to it. Rejecting the combination keeps a
// misconfiguration from silently running unbounded; a custom transport owns its
// own admission policy.
func WithQueueMaxDepth(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.queueMaxDepth = n
		}
	}
}

// WithQueueDepthSampleInterval overrides how often the producer-side queue
// depth cache (see WithQueueMaxDepth) is refreshed. Values <= 0 keep the
// transport default of 1s. It has no effect unless WithQueueMaxDepth is set.
func WithQueueDepthSampleInterval(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.queueDepthInterval = d
		}
	}
}

// WithRedisConfig injects a Redis HA connection description. When present,
// New builds the appropriate go-redis client (single/sentinel/cluster) using
// redis.NewUniversalClient and ignores the redisAddr argument. When absent,
// New keeps the legacy single-address behavior.
func WithRedisConfig(rc RedisConfig) Option {
	return func(c *config) { c.redisConfig = &rc }
}

// WithOwnedNamespaces declares the set of namespaces this deployment owns. It
// is the single switch behind deployment isolation: the leader-lock key, the
// rstate maintenance-sweep scope, the asynq queue names, and the runner
// directory prefix are all derived from it (see LeaderLockKey and
// namespace.DeploymentSuffix for the derivation rules).
//
// The set is normalized when New runs; an ambiguous set (two or more
// non-default namespaces without the default) fails construction rather than
// silently sharing one deployment identity. Passing nothing preserves legacy
// behavior: every legacy key and queue name stays byte-identical.
func WithOwnedNamespaces(ns []namespace.Namespace) Option {
	return func(c *config) { c.ownedNamespaces = ns }
}

// Backend wires the Engine Core to Redis state (internal/rstate) and a
// pluggable task transport (default: Asynq). It is a thin facade over the
// internal state, timeout, trigger, and workflow-registry subpackages.
// Call Bind() after creating the engine to start the consumer and monitors.
type Backend struct {
	state          *rstate.Store
	transport      queue.Transport
	registry       *execution.Registry
	workflowReg    *workflowreg.Registry
	triggerRuntime *trigger.Primitives
	rdb            redis.UniversalClient
	timeoutMonitor *timeout.Monitor
	concurrency    int
	consumer       bool
	transient      bool
	resourcePool   types.ResourcePool

	// ownedNamespaces is the normalized owned-namespace set (nil for a legacy
	// unscoped process) from which the leader key, sweep scope, and — in later
	// commits — queue names and the runner directory prefix derive. Set once
	// by New; OwnedNamespaces hands out defensive copies.
	ownedNamespaces []namespace.Namespace

	// queueStatsObserver/queueStatsInterval drive the consumer's periodic
	// queue-depth samples. Nil observer disables sampling.
	queueStatsObserver queue.StatsObserver
	queueStatsInterval time.Duration
	artifactCode       func(ctx context.Context, digest string) ([]byte, error)
	artifactStream     func(ctx context.Context, digest string, w io.Writer) error
	leaderElector      backend.LeaderElector
	shutdownObserver   ShutdownObserver
	logger             engine.Logger
	testHooks          bindStartHooks

	// outboxDiscoveryPage is the outbox dispatcher's per-drain discovery page;
	// zero leaves engine.DefaultOutboxDiscoveryPage in place.
	outboxDiscoveryPage int

	// blob is the validated, defaulted blob configuration, or nil when the blob
	// layer is off. The collection loop is built from it in bindHandler.
	blob *BlobConfig

	// deadlineExpiredObserver reports the executions the embedded deadline
	// sweeper drives into timeout. Nil reports nothing.
	deadlineExpiredObserver engine.DeadlineExpiredObserver
}

// State returns the StateStore implementation.
func (b *Backend) State() engine.StateStore { return b.state }

// Queue returns the TaskQueue implementation (the injected or default transport).
func (b *Backend) Queue() engine.TaskQueue { return b.transport }

// Registry returns the HandlerRegistry implementation.
func (b *Backend) Registry() engine.HandlerRegistry { return b.registry }

// WorkflowRegistry returns the workflow metadata registry.
func (b *Backend) WorkflowRegistry() backend.WorkflowRegistry { return b.workflowReg }

// TriggerPrimitives returns trigger coordination primitives.
func (b *Backend) TriggerPrimitives() backend.TriggerPrimitives { return b.triggerRuntime }

// AuditStats returns a point-in-time snapshot of audit-store dual-write
// outcomes (ok and failed counts keyed by op). Redis is the system of record
// for scheduling state; these counters track only the best-effort sqlstore
// audit mirror, so a nonzero Failed count means the audit trail has drifted
// from Redis for that op, not that scheduling correctness was affected.
func (b *Backend) AuditStats() AuditStats { return b.state.AuditStats() }

// RedisClient exposes the Redis command capability required by optional
// server-side coordination components. It does not add a dependency from the
// reusable backend package to service packages.
func (b *Backend) RedisClient() redis.Cmdable { return b.rdb }

// NewEntryActivationStore returns a Redis-backed engine.EntryActivationStore
// bound to this backend's Redis client. It lets service-layer coordination
// (control plane, integration tests) construct the durable EntryActivation
// store without importing the internal rstate package. ttl bounds how long an
// untouched activation record survives; every write refreshes it.
func (b *Backend) NewEntryActivationStore(ttl time.Duration) engine.EntryActivationStore {
	store := rstate.NewEntryActivationStore(b.rdb, ttl)
	if b.logger != nil {
		// The store's background index rebuilds are best-effort; without the
		// backend's logger their failures would be silent.
		store.SetLogger(b.logger)
	}
	return store
}

// LeaderElector returns the Redis-backed leader election coordinator shared
// by all ControlPlane replicas pointed at the same Redis instance. Used to
// gate leader-only background work (e.g. LeaseSweeper) so only one replica
// runs it at a time.
func (b *Backend) LeaderElector() backend.LeaderElector { return b.leaderElector }

// Campaign, IsLeader, Resign, and Notify forward to the backend's
// RedisLeaderElector, so *Backend itself satisfies backend.LeaderElector —
// required for ControlPlane's type assertion (cfg.Backend.(backend.LeaderElector))
// to actually detect Redis-backed leader election instead of silently
// falling back to AlwaysLeader.
func (b *Backend) Campaign(ctx context.Context) error { return b.leaderElector.Campaign(ctx) }
func (b *Backend) IsLeader() bool                     { return b.leaderElector.IsLeader() }
func (b *Backend) Resign(ctx context.Context) error   { return b.leaderElector.Resign(ctx) }
func (b *Backend) Notify() <-chan bool                { return b.leaderElector.Notify() }

// OwnedNamespaces returns the normalized owned-namespace set this backend was
// constructed with, or nil for a legacy unscoped process. The control plane
// uses it to inherit the embedder's scope when its own config leaves it
// unset, and to reject a mismatch between the two.
func (b *Backend) OwnedNamespaces() []namespace.Namespace {
	if b.ownedNamespaces == nil {
		return nil
	}
	out := make([]namespace.Namespace, len(b.ownedNamespaces))
	copy(out, b.ownedNamespaces)
	return out
}

var _ backend.LeaderElector = (*Backend)(nil)
var _ backend.TaskHandlerBinder = (*Backend)(nil)
var _ backend.StartBinder = (*Backend)(nil)

// New creates a distributed backend connected to the given Redis address.
// db may be nil for pure-Redis mode (no MySQL persistence).
// Call Bind(eng) after creating the engine to start queue consumers.
func New(redisAddr string, db store.Store, opts ...Option) (*Backend, error) {
	cfg := &config{concurrency: 10, execTTL: rstate.DefaultExecTTL, consumer: true, outboxReadyIndex: true}
	for _, o := range opts {
		o(cfg)
	}

	// The depth bound is enforced by the Asynq transport's sampler, and an
	// injected transport is opaque here (queue.Transport exposes no depth read
	// or admission knob). Reject the combination before opening any connection
	// rather than silently running without the bound the caller configured.
	if cfg.transport != nil && cfg.queueMaxDepth > 0 {
		return nil, fmt.Errorf("queue max depth %d: WithQueueMaxDepth cannot be applied to a transport injected via WithTransport; configure the bound on that transport", cfg.queueMaxDepth)
	}

	// The owned set fixes this process's deployment identity, and every derived
	// surface (leader key, queue suffix, sweep scope) is computed from it here,
	// before any connection is opened: an ambiguous or invalid set must fail
	// construction without leaving a Redis client or asynq producer behind.
	owned, err := namespace.NormalizeOwned(cfg.ownedNamespaces)
	if err != nil {
		return nil, fmt.Errorf("owned namespaces: %w", err)
	}
	deploymentSuffix, err := namespace.DeploymentSuffix(owned)
	if err != nil {
		return nil, fmt.Errorf("owned namespaces: %w", err)
	}
	leaderKey, err := LeaderLockKey(owned)
	if err != nil {
		return nil, fmt.Errorf("leader lock key: %w", err)
	}
	// An unusable transport selection (WithKafkaQueue together with
	// WithTransport, or an invalid KafkaConfig) fails here, like the owned set,
	// before any connection exists to release.
	if err := validateKafkaSelection(cfg); err != nil {
		return nil, err
	}
	// The blob selection is validated here for the same reason: an unusable one
	// must not leave a Redis client behind.
	if err := validateBlobSelection(cfg, db); err != nil {
		return nil, err
	}

	var rdb redis.UniversalClient
	if cfg.redisConfig != nil {
		if err := cfg.redisConfig.validate(); err != nil {
			return nil, fmt.Errorf("redis config: %w", err)
		}
		rdb, err = newRedisClient(*cfg.redisConfig)
		if err != nil {
			return nil, fmt.Errorf("redis client: %w", err)
		}
	} else {
		rdb = redis.NewClient(&redis.Options{Addr: redisAddr})
	}

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	state := rstate.New(rdb, db, cfg.execTTL)
	state.SetAuditObserver(cfg.auditObserver)
	state.SetLeaseObserver(cfg.leaseObserver)
	state.SetOrphanReclaimObserver(cfg.orphanObserver)
	state.SetLogger(cfg.logger)
	state.ConfigureTransient(cfg.transient, cfg.transientTTL, cfg.transientCompletionTTL)
	state.ConfigureOutboxReadyIndex(cfg.outboxReadyIndex)
	state.ConfigureOutputCompression(cfg.outputCompression)
	if cfg.blob != nil {
		// Defaults are filled once, here, and the filled copy is what the collector
		// is later built from, so both sides of the grace contract see one value.
		bc := cfg.blob.withDefaults()
		cfg.blob = &bc
		if err := state.ConfigureBlob(bc.stateConfig()); err != nil {
			// No transport exists yet; rdb is the only thing to release.
			_ = rdb.Close()
			return nil, fmt.Errorf("distributed: configure blob: %w", err)
		}
	}

	// Default to the Asynq transport. WithTransport injects an alternative, and
	// WithKafkaQueue selects the built-in Kafka transport; the two are mutually
	// exclusive (validateKafkaSelection), so at most one of them applies.
	// If a RedisConfig was injected, map it to the corresponding asynq HA
	// connection option (single/sentinel/cluster) and use NewWithConnOpt.
	// Otherwise keep the legacy single-address string path via New(redisAddr).
	transport := cfg.transport
	if cfg.transport != nil && deploymentSuffix != "" && cfg.logger != nil {
		// An injected transport owns its own queue names, so the per-deployment
		// queue separation cannot be applied to it. Leader lock and sweep scope
		// still follow the owned set; queues do not. The Kafka transport is not
		// in this case: it derives its topic names from the same suffix.
		cfg.logger.Warn("distributed backend: injected transport bypasses per-deployment queue separation",
			"deployment", deploymentSuffix)
	}
	if cfg.kafkaQueue != nil {
		kt, err := buildKafkaTransport(cfg, deploymentSuffix)
		if err != nil {
			// rdb has been Pinged successfully and is owned by this function
			// until a Backend is returned; on failure it must be released. The
			// Kafka transport has already closed itself.
			_ = rdb.Close()
			return nil, err
		}
		transport = kt
	}
	if transport == nil {
		var topts []asynqtransport.Option
		if cfg.queueObserver != nil {
			topts = append(topts, asynqtransport.WithObserver(cfg.queueObserver))
		}
		if deploymentSuffix != "" {
			topts = append(topts, asynqtransport.WithQueueSuffix(deploymentSuffix))
		}
		// Producer-side backpressure is opt-in: with no bound the transport
		// starts no sampler and TryEnqueue always admits. The interval is only
		// forwarded alongside a bound, where it is meaningful.
		if cfg.queueMaxDepth > 0 {
			topts = append(topts, asynqtransport.WithMaxQueueDepth(cfg.queueMaxDepth))
			if cfg.queueDepthInterval > 0 {
				topts = append(topts, asynqtransport.WithDepthSampleInterval(cfg.queueDepthInterval))
			}
		}
		if cfg.redisConfig != nil {
			connOpt, err := cfg.redisConfig.AsAsynqConnOpt()
			if err != nil {
				// rdb has been Pinged successfully and is owned by this function
				// until a Backend is returned; on failure it must be released.
				_ = rdb.Close()
				return nil, fmt.Errorf("asynq redis conn opt: %w", err)
			}
			transport = asynqtransport.NewWithConnOpt(connOpt, topts...)
		} else {
			transport = asynqtransport.New(redisAddr, topts...)
		}
	}

	registry := execution.NewRegistry()

	state.ConfigureOwnedNamespaces(owned)

	leaderElector := NewRedisLeaderElector(rdb, leaderKey, defaultLeaderLeaseTTL)

	return &Backend{
		state:            state,
		transport:        transport,
		registry:         registry,
		workflowReg:      workflowreg.New(rdb),
		triggerRuntime:   trigger.New(rdb, state),
		rdb:              rdb,
		concurrency:      cfg.concurrency,
		consumer:         cfg.consumer,
		transient:        cfg.transient,
		resourcePool:     cfg.resourcePool,
		artifactCode:     cfg.artifactCode,
		artifactStream:   cfg.artifactStream,
		leaderElector:    leaderElector,
		ownedNamespaces:  owned,
		shutdownObserver: cfg.shutdownObserver,
		logger:           cfg.logger,

		outboxDiscoveryPage: cfg.outboxDiscoveryPage,
		queueStatsObserver:  cfg.queueStatsObserver,
		queueStatsInterval:  cfg.queueStatsInterval,

		blob:                    cfg.blob,
		deadlineExpiredObserver: cfg.deadlineExpiredObserver,
	}, nil
}

// Bind wires the embedded execution dispatcher into the task transport and
// starts the timeout monitor. Returns a stop function for graceful shutdown.
//
// Deprecated: Provider.Bind is the legacy SDK path that cannot propagate start
// errors. New code should use StartBinding, which returns an error so callers
// can fail closed when the consumer does not start.
func (b *Backend) Bind(eng *engine.Engine) func() {
	if !b.consumer {
		return b.nonConsumerStop()
	}

	var opts []execution.RunnerOption
	if b.resourcePool != nil {
		opts = append(opts, execution.WithResourcePool(b.resourcePool))
	}
	if b.artifactCode != nil {
		opts = append(opts, execution.WithArtifactCodeResolver(b.artifactCode))
	}
	if b.artifactStream != nil {
		opts = append(opts, execution.WithArtifactStreamResolver(b.artifactStream))
	}
	dispatcher := execution.NewEmbeddedDispatcher(eng, b.registry, opts...)
	stop, err := b.bindHandler(eng, dispatcher.HandleTask, true)
	if err != nil {
		b.logBindError("Provider.Bind path", err)
		return noopStop()
	}
	return stop
}

// StartBinding implements backend.StartBinder. It wires the embedded execution
// dispatcher into the task transport and starts the durable outbox dispatcher
// and lease timeout monitor, returning an error if any component fails so the
// SDK factory (NewCluster/NewLocal) never returns a ready Engine while the
// consumer is down.
func (b *Backend) StartBinding(eng *engine.Engine) (func(), error) {
	if !b.consumer {
		return b.nonConsumerStop(), nil
	}

	var opts []execution.RunnerOption
	if b.resourcePool != nil {
		opts = append(opts, execution.WithResourcePool(b.resourcePool))
	}
	if b.artifactCode != nil {
		opts = append(opts, execution.WithArtifactCodeResolver(b.artifactCode))
	}
	if b.artifactStream != nil {
		opts = append(opts, execution.WithArtifactStreamResolver(b.artifactStream))
	}
	dispatcher := execution.NewEmbeddedDispatcher(eng, b.registry, opts...)
	return b.bindHandler(eng, dispatcher.HandleTask, true)
}

// BindHandler wires a custom task handler into the task transport and starts
// the outbox dispatcher and timeout monitor. It is retained for compatibility
// with callers that bind a custom handler outside the control-plane contract.
//
// Deprecated: Prefer StartBinding for the SDK path or BindTaskHandler for the
// control-plane path. BindHandler swallows consumer start errors; production
// callers should use the error-returning alternatives.
func (b *Backend) BindHandler(eng *engine.Engine, handler func(context.Context, *engine.Task) error) func() {
	stop, err := b.bindHandler(eng, handler, true)
	if err != nil {
		b.logBindError("BindHandler path", err)
		return noopStop()
	}
	return stop
}

// noopStop returns a truly empty stop func. It is the correct return value
// for the deprecated Bind/BindHandler paths when bindHandler has failed:
// closeOwnedResources has already released transport/Redis/pool, so the
// returned stop must NOT close them again. nonConsumerStop would double-close
// (regression 2026-07-21: ResourcePool.Close calls=2). Idempotent.
func noopStop() func() {
	var once sync.Once
	return func() {
		once.Do(func() {})
	}
}

var (
	// urlCredsRe matches scheme://[user:]password@host patterns. The username
	// is optional so the common redis://:password@host form is also covered.
	// The scheme group is restricted to a leading letter so it does not
	// over-match arbitrary text.
	urlCredsRe = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*)://(?:[^:@\s]*):([^@\s]+)@`)
	// queryCredsRe matches common credential-bearing parameters anywhere in
	// the text, including token-bearing names that commonly leak DSN/transport
	// credentials. The leading boundary accepts the start of the string or any
	// non-word character (space, ;, &, ?, comma, etc.) so parameters appearing
	// in free-form error text are masked, not just those in a query string.
	queryCredsRe = regexp.MustCompile(`(?i)(^|[^a-z0-9_])(password|pwd|secret|token|access_token|api_key|apikey|ak|sk)=([^\s&;]*)`)
	// queryCredsReplacement re-inserts the captured boundary and the param
	// name, masking only the credential value.
	queryCredsReplacement = "${1}${2}=***"
)

// sanitizeLogError masks URL/DSN-like credential substrings and common
// credential query parameters before an error is printed. It is intentionally
// conservative: it only removes substrings that look like credentials, leaving
// the rest of the error intact. Observers receive the raw error unchanged.
func sanitizeLogError(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	s = urlCredsRe.ReplaceAllString(s, "$1://***:***@")
	s = queryCredsRe.ReplaceAllString(s, queryCredsReplacement)
	return s
}

// logBindError records a bind/consumer-start error through the engine.Logger
// when available, otherwise through the stdlib log. The error is sanitized
// first: bind failures can surface transport, Redis or pool errors whose
// message strings carry DSN/credential substrings. Deprecated Bind/BindHandler
// paths swallow the error return, so the only observability is this log line,
// which must not leak credentials.
func (b *Backend) logBindError(path string, err error) {
	if err == nil {
		return
	}
	if b.logger != nil {
		b.logger.Error("distributed backend: bind error", "path", path, "error", sanitizeLogError(err))
		return
	}
	log.Printf("xflow: bind error (%s): %v", path, sanitizeLogError(err))
}

// reportShutdown emits a ShutdownReport to the configured observer or logs any
// non-nil close errors. It is called synchronously from the sync.Once-guarded
// stop path so shutdown remains observable even when no external observer is
// installed. Errors sent to the built-in logger/stdlib log path are sanitized;
// when an observer is configured it receives the raw error. If that observer
// panics, the already-collected report is NOT lost: logShutdownFallback records
// the sanitized errors (and the panic) via the logger or stdlib log so the
// close errors remain observable instead of vanishing.
func (b *Backend) reportShutdown(r ShutdownReport) {
	if b.shutdownObserver != nil {
		// A panicking observer must not crash the shutdown path, and must not
		// cause the collected ShutdownReport to be silently dropped. On panic
		// we fall back to the sanitized logger/stdlib path so the close errors
		// (and a record of the panic) survive.
		panicked := true
		defer func() {
			if !panicked {
				return
			}
			rec := recover()
			if rec == nil {
				return
			}
			if b.logger != nil {
				b.logger.Error("distributed backend: shutdown observer panicked; falling back to sanitized log", "panic", rec)
			} else {
				log.Printf("xflow: distributed backend shutdown observer panicked: %v", rec)
			}
			logShutdownFallback(b.logger, r)
		}()
		b.shutdownObserver.OnShutdown(r)
		panicked = false
		return
	}
	logShutdownFallback(b.logger, r)
}

// logShutdownFallback emits the non-nil close errors of a ShutdownReport via
// the engine.Logger when available, otherwise via the stdlib log. All errors
// are sanitized before being written. It is the shared fallback used both when
// no observer is configured and when a configured observer panics, so a
// collected report is never lost.
func logShutdownFallback(logger engine.Logger, r ShutdownReport) {
	if logger != nil {
		if r.TransportErr != nil {
			logger.Error("distributed backend: transport close error", "error", sanitizeLogError(r.TransportErr))
		}
		if r.RedisErr != nil {
			logger.Error("distributed backend: redis close error", "error", sanitizeLogError(r.RedisErr))
		}
		if r.PoolErr != nil {
			logger.Error("distributed backend: resource pool close error", "error", sanitizeLogError(r.PoolErr))
		}
		return
	}
	if r.TransportErr != nil {
		log.Printf("xflow: distributed backend transport close error: %v", sanitizeLogError(r.TransportErr))
	}
	if r.RedisErr != nil {
		log.Printf("xflow: distributed backend redis close error: %v", sanitizeLogError(r.RedisErr))
	}
	if r.PoolErr != nil {
		log.Printf("xflow: distributed backend resource pool close error: %v", sanitizeLogError(r.PoolErr))
	}
}

// nonConsumerStop releases transport and Redis resources for a backend that is
// not configured to consume (API-only instances). It is idempotent and reports
// a ShutdownReport exactly once.
func (b *Backend) nonConsumerStop() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			var r ShutdownReport
			r.TransportErr = b.transport.Close()
			r.RedisErr = b.rdb.Close()
			if b.resourcePool != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				r.PoolErr = b.resourcePool.Close(ctx)
			}
			b.reportShutdown(r)
		})
	}
}

// bindStartHooks are test-only injection points for the binder lifecycle. They
// are nil in production. Each hook returns an error to simulate a component
// failing to start, so the reverse-order rollback path is covered even though
// the outbox dispatcher and timeout monitor cannot fail to start on their own.
type bindStartHooks struct {
	afterConsumerStart func() error // simulate outbox dispatcher start failure
	afterOutboxStart   func() error // simulate timeout monitor start failure
	onMonitorDone      func()       // nil in production; called after timeout monitor goroutine exits

	// deadlineSweepInterval overrides defaultDeadlineSweepInterval so a test does
	// not wait seconds per sweep. Zero keeps the default.
	deadlineSweepInterval time.Duration
	// onDeadlineSweeperDone is called by the deadline sweeper goroutine as it
	// exits, so a test can prove stop waited for it.
	onDeadlineSweeperDone func()
}

// closeOwnedResources releases the resources owned by bindHandler in
// reverse-acquisition order: transport, Redis client, then the injected
// ResourcePool (if any). Used by all failed-start rollback paths so a failed
// bind leaves no resources behind, mirroring the normal stop order (the pool
// is closed last because it may depend on the Redis client and transport).
//
// The startup error is primary: cleanup errors are joined via errors.Join but
// never mask it — callers can still unwrap the original startup error.
// Each resource is closed at most once along this path because a failed bind
// returns a nil stop func, so the normal stop path is never reached.
func (b *Backend) closeOwnedResources(startupErr error) error {
	transportErr := b.transport.Close()
	rdbErr := b.rdb.Close()
	cleanupErrs := []error{startupErr, transportErr, rdbErr}
	if b.resourcePool != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if cerr := b.resourcePool.Close(ctx); cerr != nil {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("distributed: close resource pool: %w", cerr))
		}
	}
	joined := errors.Join(cleanupErrs...)
	if joined == nil {
		return nil
	}
	return joined
}

// bindHandler is the unified internal lifecycle entry: it wires a task handler
// into the transport and starts the durable outbox dispatcher and lease
// timeout monitor, plus the execution deadline sweeper when sweepDeadlines is
// set (the embedded paths; a control plane runs its own). Components are
// acquired in order; on any failure the already-started components are stopped
// in reverse order and their goroutines awaited before returning. The returned
// stop func is idempotent and waits for background goroutines to exit before
// releasing the resources they depend on.
//
// Fail-closed contract: a consumer start error is returned to the caller
// (BindTaskHandler propagates it to ControlPlane.Start) rather than logged and
// ignored, so readiness can never be reported while the consumer is down.
func (b *Backend) bindHandler(eng *engine.Engine, handler func(context.Context, *engine.Task) error, sweepDeadlines bool) (func(), error) {
	if !b.consumer {
		return b.nonConsumerStop(), nil
	}

	// F1 graph-aware unit-index resolver: the pure queue codec (queue.Unmarshal)
	// cannot access a StateStore/Graph, so it decodes a task with
	// UnitIdx == engine.UnitIdxUnknown when the wire payload has no _unit_idx
	// field (pre-group durable payload). This wrapper is the single owner of
	// graph-aware recovery: it loads the authoritative Graph for the task's
	// execution and resolves the real unit index via Graph.UnitIndexForNode
	// before the task reaches the dispatcher/handler. It never assumes
	// UnitIdx == NodeIdx (only true for graphs with no groups — buildUnits
	// places ungrouped nodes before group units, so a mixed graph's node unit
	// indexes are shifted). A group task (TaskTypeGroupExec) with an unknown
	// UnitIdx fails closed immediately without attempting graph-aware
	// recovery: a durable group payload missing its unit identity cannot be
	// trusted to resolve to the correct group unit even if a graph loads
	// successfully.
	resolvedHandler := func(ctx context.Context, task *engine.Task) error {
		if task != nil && task.UnitIdx == engine.UnitIdxUnknown {
			if task.Type == engine.TaskTypeGroupExec {
				return fmt.Errorf("distributed: group task %q/%q missing durable unit identity (stale payload)", task.ExecutionID, task.NodeName)
			}
			g, err := b.state.LoadGraph(context.Background(), task.ExecutionID)
			if err != nil {
				return fmt.Errorf("distributed: resolve unit index for %q/%q: load graph: %w", task.ExecutionID, task.NodeName, err)
			}
			if g == nil {
				return fmt.Errorf("distributed: resolve unit index for %q/%q: no graph available", task.ExecutionID, task.NodeName)
			}
			if task.NodeIdx < 0 || task.NodeIdx >= g.NodeCount() {
				return fmt.Errorf("distributed: resolve unit index for %q/%q: node index %d out of range", task.ExecutionID, task.NodeName, task.NodeIdx)
			}
			task.UnitIdx = g.UnitIndexForNode(task.NodeIdx)
		}
		return handler(ctx, task)
	}

	// 1. Start the consumer (broker-side task delivery). This is the only step
	//    that can fail against a real broker; its error must propagate.
	stopConsumer, err := b.transport.StartConsumer(
		queue.ConsumerConfig{
			Concurrency:   b.concurrency,
			Transient:     b.transient,
			StatsObserver: b.queueStatsObserver,
			StatsInterval: b.queueStatsInterval,
		},
		queue.TaskHandler(resolvedHandler),
	)
	if err != nil {
		// Consumer never started; release the delivery transport, Redis
		// client, and the injected ResourcePool so a failed bind leaves no
		// resources behind. Mirrors the normal stop order.
		return nil, b.closeOwnedResources(fmt.Errorf("distributed: start consumer: %w", err))
	}
	if b.testHooks.afterConsumerStart != nil {
		if err := b.testHooks.afterConsumerStart(); err != nil {
			stopConsumer()
			return nil, b.closeOwnedResources(fmt.Errorf("distributed: start outbox dispatcher: %w", err))
		}
	}

	// 2. Start the durable outbox dispatcher. It exits when ctx is canceled.
	outboxCtx, cancelOutbox := context.WithCancel(context.Background())
	outboxDispatcher := engine.NewOutboxDispatcher(eng, time.Second,
		engine.WithOutboxDiscoveryPage(b.outboxDiscoveryPage))
	outboxDone := make(chan struct{})
	go func() {
		defer close(outboxDone)
		outboxDispatcher.Run(outboxCtx)
	}()

	// The blob collector is acquired after the outbox dispatcher, so it is released
	// before it (see the rollback and stop paths). stopGC is a no-op when the blob
	// layer is off.
	stopGC := func() {}
	if b.blob != nil {
		run, err := buildBlobGC(*b.blob)
		if err != nil {
			cancelOutbox()
			<-outboxDone
			if stopConsumer != nil {
				stopConsumer()
			}
			return nil, b.closeOwnedResources(fmt.Errorf("distributed: start blob gc: %w", err))
		}
		stopGC = startBlobGC(context.Background(), run, b.blob.gcOptions(b.logger))
	}

	// 3. Start the lease timeout monitor (durable only). Transient mode has no
	//    suspend/timeout semantics, so the poll would be pure overhead.
	var tm *timeout.Monitor
	tmDone := make(chan struct{})
	if !b.transient {
		tm = timeout.New(b.rdb, eng, nil, b.logger, 5*time.Second)
		if b.ownedNamespaces != nil {
			tm.SetNamespaces(b.ownedNamespaces)
		}
		b.timeoutMonitor = tm
		go func() {
			defer close(tmDone)
			tm.Run()
		}()
		if b.testHooks.afterOutboxStart != nil {
			if err := b.testHooks.afterOutboxStart(); err != nil {
				// Reverse-order rollback: stop monitor and wait, stop outbox
				// dispatcher and wait, then stop consumer. The transport,
				// Redis client, and ResourcePool are released via
				// closeOwnedResources (mirroring the normal stop order).
				stopGC()
				if tm != nil {
					tm.Stop()
					<-tmDone
					if b.testHooks.onMonitorDone != nil {
						b.testHooks.onMonitorDone()
					}
				}
				cancelOutbox()
				<-outboxDone
				if stopConsumer != nil {
					stopConsumer()
				}
				return nil, b.closeOwnedResources(fmt.Errorf("distributed: start timeout monitor: %w", err))
			}
		}
	} else {
		close(tmDone)
	}

	// 4. Start the execution deadline sweeper (embedded paths only, durable only).
	//    BindTaskHandler leaves it to the control plane's leader-gated pass, which
	//    would otherwise run once per replica. Transient mode skips it for the
	//    same reason it skips the timeout monitor above. It starts after the last
	//    step that can fail, so no rollback path has to stop it.
	sweepDone := make(chan struct{})
	if sweepDeadlines && !b.transient {
		interval := b.testHooks.deadlineSweepInterval
		go func() {
			defer close(sweepDone)
			defer func() {
				if b.testHooks.onDeadlineSweeperDone != nil {
					b.testHooks.onDeadlineSweeperDone()
				}
			}()
			b.runDeadlineSweeper(outboxCtx, eng, interval)
		}()
	} else {
		close(sweepDone)
	}

	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			// Stop the consumer first to block new work, then cancel background
			// loops and wait for their goroutines to exit before releasing the
			// resources (Redis, transport, pool) they use.
			if stopConsumer != nil {
				stopConsumer()
			}
			stopGC()
			cancelOutbox()
			<-outboxDone
			<-sweepDone
			if tm != nil {
				tm.Stop()
				<-tmDone
				if b.testHooks.onMonitorDone != nil {
					b.testHooks.onMonitorDone()
				}
			}
			var r ShutdownReport
			r.TransportErr = b.transport.Close()
			r.RedisErr = b.rdb.Close()
			if b.resourcePool != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				r.PoolErr = b.resourcePool.Close(ctx)
			}
			b.reportShutdown(r)
		})
	}
	return stop, nil
}

// BindTaskHandler implements backend.TaskHandlerBinder. It is the control-plane
// binding path: the caller-supplied handler (the control-plane dispatcher) is
// wired into the transport, and the durable outbox dispatcher plus lease
// timeout monitor are started. A nil engine is a configuration error — the
// outbox dispatcher and timeout monitor both require it — so we fail closed
// rather than silently starting a backend that cannot make scheduling progress.
//
// A backend configured with WithConsumer(false) is also a configuration error
// for a control plane: without a consumer it cannot receive task results, so
// dispatch would silently go nowhere. We reject it here instead of returning a
// no-op stop.
//
// Consumer start errors propagate to ControlPlane.Start via the returned error
// (fail-closed): readiness can never be reported while the consumer is down.
func (b *Backend) BindTaskHandler(eng *engine.Engine, handler func(context.Context, *engine.Task) error) (func(), error) {
	if eng == nil {
		return nil, errors.New("distributed: BindTaskHandler requires a non-nil engine")
	}
	if handler == nil {
		return nil, errors.New("distributed: BindTaskHandler requires a non-nil handler")
	}
	if !b.consumer {
		return nil, errors.New("distributed: BindTaskHandler requires a backend configured with WithConsumer(true); a non-consumer backend cannot serve a control plane")
	}
	return b.bindHandler(eng, handler, false)
}
