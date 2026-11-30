// cmd/server is the xflow control-plane server.
//
// Responsibilities:
//   - Accept workflow submissions via HTTP/gRPC API
//   - Compile WorkflowDef into Graph IR
//   - Enqueue node tasks via TaskQueue
//   - Dispatch queued node tasks to runners via Runner Protocol
//   - Track execution lifecycle (status, completion, cancellation)
//   - Deliver signals to suspended nodes
//   - Serve query APIs (execution status, pending approvals)
//   - Reclaim expired runner leases via LeaseSweeper
//
// It does NOT execute node handlers — that is the runner's job. Redis, Asynq,
// and StateStore access stay on this side of the boundary.
//
// Transport hosting (listeners, TLS, timeouts, metrics server, graceful
// shutdown) lives in service/apiserver; this command only parses flags,
// builds the logger and authenticator, and invokes APIServer.Run.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/xbcio/xflow/backend/providers/distributed"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/ext/native"
	"github.com/xbcio/xflow/namespace"
	// Blank import: the server compiles, validates and (A6) describes workflows
	// against the builtin node types, so it links them explicitly rather than
	// relying on some other package importing node as a side effect.
	// builtin_types_test.go fails if this set ever shrinks.
	_ "github.com/xbcio/xflow/node"
	obslogger "github.com/xbcio/xflow/observability/logger"
	"github.com/xbcio/xflow/observability/metrics"
	"github.com/xbcio/xflow/observability/tracing"
	xflowsdk "github.com/xbcio/xflow/sdk/xflow"
	"github.com/xbcio/xflow/service/apiserver"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/service/crypto/supplyenc"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/store/sqlstore"
	"github.com/xbcio/xflow/store/sqlstore/mysqlstore"
	"github.com/xbcio/xflow/store/sqlstore/sqlitestore"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type serverConfig struct {
	addr        string
	grpcAddr    string
	redis       string
	memory      bool
	concurrency int
	// outboxDiscoveryPage sizes the durable outbox dispatcher's per-drain
	// discovery page (Redis keyspace keys examined per tick); 0 keeps the
	// engine default. It is the CLI face of xflowsdk.WithServerOutboxDiscoveryPage.
	outboxDiscoveryPage int
	// queueMaxDepth bounds producer-side admission per asynq queue; 0 (the
	// default) disables the bound. queueDepthSampleInterval is how often the
	// sampled depth behind that bound is refreshed. They are the CLI face of
	// xflowsdk.WithServerQueueBackpressure.
	queueMaxDepth            int
	queueDepthSampleInterval time.Duration
	// executionDrift* configure the opt-in durable-projection repair worker:
	// it scans SQL execution rows still reading "running" after
	// executionDriftStaleAfter and rewrites the ones whose authoritative Redis
	// status is terminal. They are the CLI face of
	// xflowsdk.WithServerExecutionDriftRepair. Disabled by default because the
	// worker writes to the durable store.
	executionDriftRepairEnabled bool
	executionDriftInterval      time.Duration
	executionDriftStaleAfter    time.Duration
	executionDriftBatch         int
	executionDriftDryRun        bool
	// redisMode selects the Redis deployment topology: single (default),
	// sentinel, or cluster.
	redisMode string
	// redisSentinelMaster is the name of the Redis master monitored by sentinels.
	redisSentinelMaster string
	// redisClusterAddrs is a comma-separated list of Redis cluster node addresses.
	redisClusterAddrs string
	// redisSentinelAddrs is a comma-separated list of Sentinel node addresses.
	redisSentinelAddrs string
	redisUsername      string
	redisPassword      string
	// redisSentinelUsername and redisSentinelPassword allow sentinel deployments
	// to use ACL credentials that differ from the Redis master credentials.
	// When empty, they fall back to redisUsername/redisPassword for backwards
	// compatibility with shared-credentials setups.
	redisSentinelUsername string
	redisSentinelPassword string
	redisDB               int
	redisTLS              bool
	// kafka* select the optional Kafka task transport (see buildKafkaConfig).
	// All zero means Asynq, the default. kafkaSASLPassword is the flag value;
	// XFLOW_KAFKA_SASL_PASSWORD overrides it and is read at parse time, never
	// stored in a flag default or printed. kafkaPartitions and
	// kafkaReplicationFactor have no default on purpose: they are required with
	// kafkaCreateTopics and an error otherwise.
	kafkaBrokers           string
	kafkaTLS               bool
	kafkaSASLMechanism     string
	kafkaSASLUsername      string
	kafkaSASLPassword      string
	kafkaCreateTopics      bool
	kafkaPartitions        int
	kafkaReplicationFactor int
	// kafka is the validated transport configuration built from the kafka*
	// fields by parseServerConfig; nil selects Asynq.
	kafka *distributed.KafkaConfig
	// blob* select the optional blob layer (see buildBlobConfig). Only blobDir
	// switches it on; the rest tune it. blobGCGrace and blobGCBatch carry
	// non-zero flag defaults because the library has none, so blobRequested
	// compares them with those defaults instead of with zero.
	blobDir             string
	blobInlineMax       int
	blobEnableRefWrites bool
	blobGCGrace         time.Duration
	blobGCBatch         int
	blobGCInterval      time.Duration
	blobCompress        bool
	// authPolicy is the path to runners.yaml. Empty means DisabledAuthenticator
	// (dev / MVP behavior).
	authPolicy string
	// authDryRun logs auth violations but lets the request proceed. Meant for
	// the rollout window between adding runners.yaml and enforcing it.
	authDryRun bool
	// enroll turns on the runner enrollment endpoint. Registration codes are
	// created through the management API; this flag only decides whether the
	// endpoint exists.
	enroll bool
	// runnerIdentityTTL is how long an enrolled runner identity authenticates
	// before it must renew. Zero (the default) means never expires: switching
	// a running fleet onto a TTL must be a deliberate operator act, not
	// something an upgrade of this binary does to it. Meaningful only
	// alongside --enroll.
	runnerIdentityTTL time.Duration
	// runnerInstanceIdleTTL and runnerInstancePruneInterval configure the
	// leader-only pool-instance retirement worker. Zero keeps control defaults.
	runnerInstanceIdleTTL       time.Duration
	runnerInstancePruneInterval time.Duration
	// registrationCodeTTL caps how long a registration code minted through the
	// management API may live. Zero (the default) means no cap, for the same
	// reason runnerIdentityTTL's zero does: an upgrade of this binary must not
	// silently start expiring codes an operator mints on the day they deploy
	// it. Meaningful only alongside --management (codes are minted there).
	//
	// It is a ceiling, not merely a default: a create request may ask for a
	// shorter lifetime, never a longer one, and a registration_code.create_global
	// holder is clamped exactly like a tenant. Raising it is therefore an
	// auditable act on this host, not a scope someone can be granted.
	registrationCodeTTL time.Duration
	// runnerIdentityCacheTTL bounds a process-local read-through cache over the
	// issued-identity store. It is ON by default, because the read it removes sits
	// on the hottest path a runner has and costs 80-2500ms against a remote store,
	// while the staleness it introduces is bounded and priced below.
	//
	// This TTL is the ONLY staleness bound for a process that did not itself
	// perform the revocation — a sibling replica, or an operator at a SQL prompt.
	// A mutation through this process's own store evicts immediately regardless of
	// the TTL, so the TTL prices exactly the cross-process window. Clamped to
	// store.MaxIssuedIdentityCacheTTL; 0 disables the cache; negative is rejected
	// at startup.
	runnerIdentityCacheTTL time.Duration
	// trustedProxies are the direct-peer CIDRs allowed to supply
	// X-Forwarded-For to the runner protocol.
	trustedProxies []netip.Prefix
	// paramValidation is what workflow registration and inline execution do
	// with ParamSpec issues: off, warn, or enforce. Empty (the default) means
	// warn, so an upgrade of this binary never starts rejecting definitions
	// it accepted before; enforce is a deliberate operator act.
	paramValidation xflowsdk.ParamValidationMode
	// apiLimits is the admission layer in front of the mutating workflow /
	// execution routes and the webhook entry: --api-rate, --api-burst,
	// --api-max-inflight and --api-rate-limit-mode, each also settable through
	// its XFLOW_ environment variable (see applyAPILimitEnv).
	apiLimits apiserver.APILimits
	// apiAuthToken, when non-empty, enables BearerTokenAuth on the workflow/
	// control API (/v1/workflows, /v1/executions/*). The same token must be
	// supplied by callers in the Authorization: Bearer <token> header. When set
	// the token is mapped to a principal in namespace.Default (single-namespace
	// compatibility). For multi-namespace operation use --auth-tokens-file.
	apiAuthToken string
	// authTokensFile, when non-empty, loads a JSON array of token→principal
	// mappings (see apiserver.TokenPrincipalMapping) so each token binds to its
	// own (subject, namespace, scopes). This is the multi-namespace path (design §2.3
	// scheme A). When set it takes precedence over --api-auth-token. The file
	// contains sensitive bearer tokens: it must be 0600 and never logged.
	authTokensFile string
	// requireAPIAuth causes the server to fail to start if no workflow API
	// authenticator is configured. Use in production to prevent accidentally
	// serving the workflow API without authentication.
	requireAPIAuth bool
	// management enables the ops read-only management module (/healthz,
	// /readyz, /v1/management/*). The /v1/management/* surface is gated by
	// the management authz middleware (reuses the workflow API authenticator
	// when --api-auth-token is set); /healthz and /readyz stay open for
	// Kubernetes probes. Opt-in because the management surface exposes
	// runner directory and execution state.
	management bool
	// TLS: server cert/key enable TLS on the HTTP + gRPC listeners; presence
	// of tlsClientCA additionally requires a client cert (mTLS).
	tlsCert     string
	tlsKey      string
	tlsClientCA string
	// masterKeyFile is the path to a 0600 file holding the base64 master key.
	// XFLOW_MASTER_KEY takes precedence when both are set.
	masterKeyFile string
	// masterKeyPreviousFile holds the KEK being rotated out; set only during a
	// rotation window. XFLOW_MASTER_KEY_PREVIOUS takes precedence.
	masterKeyPreviousFile string
	// resumeCallbackKeyFile holds the HMAC-SHA256 key (>= 16 bytes) for one-time
	// resume callback URLs. XFLOW_RESUME_CALLBACK_KEY takes precedence.
	resumeCallbackKeyFile string
	publicBaseURL         string
	diagnosticSnapshots   bool
	logFormat             string
	metricsAddr           string
	metricsPath           string
	// enableRunnerMetricsProxy turns on the runner metrics proxy: runners push
	// their registry to this server, which merges it into /metrics. Off by
	// default because single-domain deployments can scrape runners directly.
	enableRunnerMetricsProxy bool
	// runnerMetricsInterval is the cadence pushed to runners for metrics
	// reporting. 0 = let each runner use its own default; negative suspends.
	runnerMetricsInterval time.Duration
	// supplyKeyRotation is how often the supply transport key rotates. 0 =
	// the built-in default (24h); negative disables rotation entirely.
	supplyKeyRotation time.Duration
	// traceMode is one of "disabled", "stdout", or "otlp".
	traceMode     string
	traceEndpoint string
	traceInsecure bool
	traceSampler  string
	traceRatio    float64
	traceBaggage  bool
	// mysqlDSN, when non-empty, opens a MySQL-backed store.Store for durable
	// execution state AND a durable SQL audit sink (replaces the in-memory
	// audit projection). Empty keeps the in-memory store + in-memory audit
	// (dev / single-process preview only).
	mysqlDSN string
	// mode selects the runtime posture: "dev" or "production". Production
	// (the default, fail-closed) requires PrincipalAuthenticator (--auth-tokens-
	// file), Authorizer, a durable AuditSink (--mysql-dsn), and a running
	// Reconciler; missing any one fails to start. Dev allows the in-memory
	// audit sink, the single-token (--api-auth-token) authenticator, and
	// anonymous/allow-all auth, but prints a loud stderr warning. The single-
	// token path is NOT allowed in production: production requires a token→
	// principal/scopes registry so one token cannot self-grant all scopes.
	mode string
	// devStore selects the execution store a --mode=dev server uses when
	// --mysql-dsn is unset. "" is the dev default: SQLite at
	// <UserCacheDir>/xflow/dev.sqlite. "sqlite" is the same default, spelled
	// explicitly; "sqlite:<path>" opens that file; "memory" uses the in-memory
	// store; "none" keeps the storeless posture (GET /v1/executions answers
	// 501). It is rejected in production, where --mysql-dsn is the only
	// durable execution store, and alongside an explicit --mysql-dsn.
	devStore string
}

func main() {
	cfg, err := parseServerConfig(nil)
	if err != nil {
		log.Fatal(err)
	}
	if err := runServer(context.Background(), cfg); err != nil {
		log.Fatal(err)
	}
}

func parseServerConfig(args []string) (serverConfig, error) {
	fs := flag.NewFlagSet("xflow-server", flag.ContinueOnError)
	cfg := serverConfig{addr: ":8080", concurrency: 10}
	var trustedProxyCIDRs string
	fs.StringVar(&cfg.addr, "addr", cfg.addr, "HTTP listen address")
	fs.StringVar(&cfg.grpcAddr, "grpc-addr", "", "gRPC Runner Protocol listen address (empty disables gRPC)")
	fs.StringVar(&cfg.redis, "redis", "", "Redis address for Asynq backend (single-node; legacy compatible)")
	fs.StringVar(&cfg.redisMode, "redis-mode", "", "Redis deployment mode: single|sentinel|cluster (default single)")
	fs.StringVar(&cfg.redisSentinelMaster, "redis-sentinel-master", "", "Redis sentinel master name (required for --redis-mode=sentinel)")
	fs.StringVar(&cfg.redisClusterAddrs, "redis-cluster-addrs", "", "Comma-separated Redis cluster node addresses (required for --redis-mode=cluster)")
	fs.StringVar(&cfg.redisSentinelAddrs, "redis-sentinel-addrs", "", "Comma-separated Redis sentinel node addresses (required for --redis-mode=sentinel)")
	fs.StringVar(&cfg.redisUsername, "redis-username", "", "Redis username (ACL)")
	fs.StringVar(&cfg.redisPassword, "redis-password", "", "Redis password")
	fs.StringVar(&cfg.redisSentinelUsername, "redis-sentinel-username", "", "Redis sentinel username (ACL); falls back to --redis-username if empty")
	fs.StringVar(&cfg.redisSentinelPassword, "redis-sentinel-password", "", "Redis sentinel password; falls back to --redis-password if empty")
	fs.IntVar(&cfg.redisDB, "redis-db", 0, "Redis logical database (single/sentinel)")
	fs.BoolVar(&cfg.redisTLS, "redis-tls", false, "Enable TLS for Redis connections")
	fs.StringVar(&cfg.kafkaBrokers, "kafka-brokers", "", "Comma-separated Kafka bootstrap brokers (host:port). Setting any --kafka-* flag carries tasks over Kafka instead of Asynq and needs --redis or --redis-mode (Redis stays the scheduling authority). Every xflow-server of one deployment must choose the same transport; Asynq backlog is not migrated")
	fs.BoolVar(&cfg.kafkaTLS, "kafka-tls", false, "Encrypt Kafka broker connections with TLS, verified against the system root CAs")
	fs.StringVar(&cfg.kafkaSASLMechanism, "kafka-sasl-mechanism", "", "Kafka SASL mechanism: plain|scram-sha-256|scram-sha-512 (empty disables SASL)")
	fs.StringVar(&cfg.kafkaSASLUsername, "kafka-sasl-username", "", "Kafka SASL username")
	fs.StringVar(&cfg.kafkaSASLPassword, "kafka-sasl-password", "", "Kafka SASL password. Prefer the "+envKafkaSASLPassword+" environment variable, which takes precedence: a flag value shows in the process list")
	fs.BoolVar(&cfg.kafkaCreateTopics, "kafka-create-topics", false, "Create the deployment's Kafka topics at startup when missing; needs --kafka-partitions and --kafka-replication-factor. Otherwise the topics must already exist")
	fs.IntVar(&cfg.kafkaPartitions, "kafka-partitions", 0, "Partitions of each topic --kafka-create-topics creates (required with it, an error without it)")
	fs.IntVar(&cfg.kafkaReplicationFactor, "kafka-replication-factor", 0, "Replication factor of each topic --kafka-create-topics creates (required with it, an error without it)")
	fs.StringVar(&cfg.blobDir, "blob-dir", "", "Directory of the blob store; setting it enables the blob layer for large batch payloads. Needs --mysql-dsn (blob metadata) and a Redis backend. With more than one xflow-server every replica must mount the same shared volume at this path")
	fs.IntVar(&cfg.blobInlineMax, "blob-inline-max", 0, "Largest encoded payload in bytes kept inline instead of in the blob store (0 = library default, 64 KiB); needs --blob-dir")
	fs.BoolVar(&cfg.blobEnableRefWrites, "blob-enable-ref-writes", false, "Write new large payloads to the blob store, which makes them Refs. A version that does not know Refs silently loses that data, so upgrade EVERY replica to a Ref-aware version before enabling this and never roll back afterwards. Without it the layer only reads existing Refs; needs --blob-dir")
	fs.DurationVar(&cfg.blobGCGrace, "blob-gc-grace", defaultBlobGCGrace, "How long an unreferenced blob is kept before the collector may delete it (must be positive); needs --blob-dir")
	fs.IntVar(&cfg.blobGCBatch, "blob-gc-batch", defaultBlobGCBatch, "Blobs one collection pass examines at most (must be positive); needs --blob-dir")
	fs.DurationVar(&cfg.blobGCInterval, "blob-gc-interval", 0, "Wait between collection passes (0 = the collection loop's own default); needs --blob-dir")
	fs.BoolVar(&cfg.blobCompress, "blob-compress", false, "Compress blobs with zstd when that makes them smaller; needs --blob-dir")
	fs.BoolVar(&cfg.memory, "memory", false, "Use in-memory backend")
	fs.IntVar(&cfg.concurrency, "concurrency", cfg.concurrency, "Queue consumer concurrency")
	fs.IntVar(&cfg.outboxDiscoveryPage, "outbox-discovery-page", 0,
		"Outbox dispatcher discovery page: Redis keyspace keys examined per drain (0 = engine default)")
	fs.IntVar(&cfg.queueMaxDepth, "queue-max-depth", 0,
		"Producer-side queue backpressure: stop flushing the outbox into an asynq queue once it holds this many pending+active tasks (0 disables; env XFLOW_QUEUE_MAX_DEPTH)")
	fs.DurationVar(&cfg.queueDepthSampleInterval, "queue-depth-sample-interval", time.Second,
		"How often the queue depth behind --queue-max-depth is sampled (env XFLOW_QUEUE_DEPTH_SAMPLE_INTERVAL)")
	fs.BoolVar(&cfg.executionDriftRepairEnabled, "execution-drift-repair-enabled", false,
		"Repair SQL execution rows stuck at running after Redis reports a terminal status (writes the durable projection; leader-only; env XFLOW_EXECUTION_DRIFT_REPAIR_ENABLED)")
	fs.DurationVar(&cfg.executionDriftInterval, "execution-drift-interval", control.DefaultExecutionDriftPeriod,
		"How often the execution drift repair worker scans (env XFLOW_EXECUTION_DRIFT_INTERVAL)")
	fs.DurationVar(&cfg.executionDriftStaleAfter, "execution-drift-stale-after", control.DefaultExecutionDriftStaleAfter,
		"How long a durable running row must be untouched before it is a repair candidate (env XFLOW_EXECUTION_DRIFT_STALE_AFTER)")
	fs.IntVar(&cfg.executionDriftBatch, "execution-drift-batch", control.DefaultExecutionDriftBatch,
		"Maximum candidate rows one execution drift repair scan fetches; rows skipped as unrepairable count toward it (env XFLOW_EXECUTION_DRIFT_BATCH)")
	fs.BoolVar(&cfg.executionDriftDryRun, "execution-drift-dry-run", false,
		"Classify execution drift without writing the durable projection (env XFLOW_EXECUTION_DRIFT_DRY_RUN)")
	fs.StringVar(&cfg.authPolicy, "auth-policy", "", "Path to runners.yaml (empty = auth disabled); SIGHUP re-reads this file without a restart")
	fs.BoolVar(&cfg.authDryRun, "auth-dry-run", false, "Log auth violations but let requests through (rollout aid)")
	fs.BoolVar(&cfg.enroll, "enroll", false, "Enable the runner enrollment endpoint (/v1/runners/enroll)")
	fs.DurationVar(&cfg.runnerIdentityTTL, "runner-identity-ttl", 0,
		"How long an enrolled runner identity authenticates before it must renew (0 disables expiry)")
	fs.DurationVar(&cfg.runnerInstanceIdleTTL, "runner-instance-idle-ttl", 0,
		"How long a pool runner instance may be idle before leader-only pruning (0 = 24h default)")
	fs.DurationVar(&cfg.runnerInstancePruneInterval, "runner-instance-prune-interval", 0,
		"Leader-only pool runner instance prune cadence (0 = 1m default)")
	fs.DurationVar(&cfg.registrationCodeTTL, "registration-code-ttl", 0,
		"Ceiling on the lifetime of a registration code minted via the management API; also its default (0 disables expiry)")
	fs.DurationVar(&cfg.runnerIdentityCacheTTL, "runner-identity-cache-ttl", store.DefaultIssuedIdentityCacheTTL,
		"Process-local read-through cache for issued-identity lookups (0 disables; capped at 5m). "+
			"Bounds how long a revocation performed by ANOTHER process takes to reach this one's credential checks")
	fs.StringVar(&trustedProxyCIDRs, "trusted-proxies", "",
		"Comma-separated CIDRs of reverse proxies trusted to supply X-Forwarded-For on runner requests")
	var paramValidation string
	fs.StringVar(&paramValidation, "param-validation", "",
		"What workflow registration does with node param issues: off|warn|enforce (default warn; enforce rejects with 400 workflow_param_invalid)")
	fs.Float64Var(&cfg.apiLimits.Rate, "api-rate", 0,
		"Per-namespace rate limit on the mutating workflow/execution routes and the webhook entry, in requests/s (0 = no limit; env XFLOW_API_RATE)")
	fs.IntVar(&cfg.apiLimits.Burst, "api-burst", 0,
		"Requests a namespace may make at once on top of --api-rate (0 = derived from the rate, at least 1; env XFLOW_API_BURST)")
	fs.IntVar(&cfg.apiLimits.MaxInflight, "api-max-inflight", 0,
		"Covered requests this replica serves at once before answering 503 server_overloaded (0 = 1024; negative disables; env XFLOW_API_MAX_INFLIGHT)")
	fs.StringVar(&cfg.apiLimits.Mode, "api-rate-limit-mode", "",
		"Where --api-rate is counted: local (per replica, default) or redis (shared by every replica; needs --redis; falls back to local while Redis is unreachable; env XFLOW_API_RATE_LIMIT_MODE)")
	fs.StringVar(&cfg.apiAuthToken, "api-auth-token", "", "Static bearer token for workflow API authentication (sets Authorization: Bearer guard on /v1/workflows and /v1/executions/*); single-namespace → default namespace. For multi-namespace use --auth-tokens-file.")
	fs.StringVar(&cfg.authTokensFile, "auth-tokens-file", "", "JSON file of [{token,subject,namespace,scopes}] mappings; each token binds to its own namespace (multi-namespace). Takes precedence over --api-auth-token. File must be 0600.")
	fs.BoolVar(&cfg.requireAPIAuth, "require-api-auth", false, "Fail to start if no workflow API authenticator is configured (production fail-closed)")
	fs.BoolVar(&cfg.management, "management", false, "Enable ops management module (/healthz /readyz /v1/management/*); /v1/management/* gated by --api-auth-token")
	fs.StringVar(&cfg.tlsCert, "tls-cert", "", "Path to server TLS certificate (enables TLS); SIGHUP re-reads this file (with --tls-key and --tls-client-ca) without a restart")
	fs.StringVar(&cfg.tlsKey, "tls-key", "", "Path to server TLS private key (required with --tls-cert); SIGHUP re-reads this file without a restart")
	fs.StringVar(&cfg.tlsClientCA, "tls-client-ca", "", "Path to CA bundle to verify runner certs (enables mTLS); SIGHUP re-reads this file without a restart")
	fs.StringVar(&cfg.masterKeyFile, "master-key-file", "", "Path to a 0600 file holding the base64-encoded 32-byte master encryption key; XFLOW_MASTER_KEY takes precedence. Required in production: without it supply content is stored in plaintext. Generate with: openssl rand -base64 32")
	fs.StringVar(&cfg.masterKeyPreviousFile, "master-key-previous-file", "", "KEK rotation only: path to a 0600 file holding the master key being rotated out; XFLOW_MASTER_KEY_PREVIOUS takes precedence. Rows sealed under it stay readable until `xflow supply reseal` rewrites them; remove it afterwards")
	fs.StringVar(&cfg.resumeCallbackKeyFile, "resume-callback-key-file", "", "Path to a 0600 file holding the HMAC key (>= 16 bytes) for one-time resume callback URLs; XFLOW_RESUME_CALLBACK_KEY takes precedence")
	fs.StringVar(&cfg.publicBaseURL, "public-base-url", "", "Externally reachable base URL used when minting one-time resume callback URLs")
	fs.BoolVar(&cfg.diagnosticSnapshots, "diagnostic-snapshots", false, "Capture opt-in scrubbed resolved-input and attempt-history diagnostic snapshots")
	fs.StringVar(&cfg.logFormat, "log-format", "text", "Log format: text or json")
	fs.StringVar(&cfg.metricsAddr, "metrics-addr", "", "Prometheus metrics listen address (empty disables metrics)")
	fs.StringVar(&cfg.metricsPath, "metrics-path", "/metrics", "Prometheus metrics path")
	fs.BoolVar(&cfg.enableRunnerMetricsProxy, "enable-runner-metrics-proxy", false,
		"Accept metrics reports from runners that cannot be scraped directly, and merge them into /metrics")
	fs.DurationVar(&cfg.runnerMetricsInterval, "runner-metrics-interval", 0,
		"Cadence pushed to runners for metrics reporting (0 = let each runner use its own default; negative suspends reporting)")
	fs.DurationVar(&cfg.supplyKeyRotation, "supply-key-rotation", 0,
		"How often the supply transport key rotates (0 = 24h default; negative disables rotation)")
	fs.StringVar(&cfg.traceMode, "trace", "disabled", "Tracing mode: disabled|stdout|otlp")
	fs.StringVar(&cfg.traceEndpoint, "trace-endpoint", "localhost:4317", "OTLP collector gRPC endpoint (--trace=otlp)")
	fs.BoolVar(&cfg.traceInsecure, "trace-insecure", false, "Disable TLS verification for OTLP connection")
	fs.StringVar(&cfg.traceSampler, "trace-sampler", "parentbased", "OTel sampler: parentbased|always_on|always_off|traceidratio")
	fs.Float64Var(&cfg.traceRatio, "trace-ratio", 1.0, "Sampling ratio for --trace-sampler=traceidratio, in [0,1]")
	fs.BoolVar(&cfg.traceBaggage, "trace-baggage", false, "Propagate W3C baggage in addition to tracecontext (opt-in; bound accepted keys)")
	fs.StringVar(&cfg.mysqlDSN, "mysql-dsn", "", "MySQL DSN for durable execution state + durable SQL audit sink (parseTime=true required). Empty = in-memory store + in-memory audit (dev only)")
	fs.StringVar(&cfg.mode, "mode", "production", "Runtime posture: dev|production. Production (default, fail-closed) requires --auth-tokens-file + --mysql-dsn + reconciler. Dev allows in-memory audit + single-token with a stderr warning.")
	fs.StringVar(&cfg.devStore, "dev-store", "",
		"Dev-mode execution store when --mysql-dsn is unset: sqlite (default; <UserCacheDir>/xflow/dev.sqlite), sqlite:<path>, memory, or none. Only valid with --mode=dev.")
	if args == nil {
		args = os.Args[1:]
	}
	if err := fs.Parse(args); err != nil {
		return serverConfig{}, err
	}
	if err := applyAPILimitEnv(&cfg.apiLimits, os.LookupEnv); err != nil {
		return serverConfig{}, err
	}
	applyKafkaEnv(&cfg, os.LookupEnv)
	if err := applyQueueEnv(&cfg, os.LookupEnv); err != nil {
		return serverConfig{}, err
	}
	if err := applyExecutionDriftEnv(&cfg, os.LookupEnv); err != nil {
		return serverConfig{}, err
	}
	if err := validateAPILimitFlags(cfg.apiLimits); err != nil {
		return serverConfig{}, err
	}
	trustedProxies, err := parseTrustedProxyPrefixes(trustedProxyCIDRs)
	if err != nil {
		return serverConfig{}, err
	}
	cfg.trustedProxies = trustedProxies
	switch cfg.mode {
	case "dev", "production":
		// valid
	default:
		return serverConfig{}, fmt.Errorf("--mode must be one of: dev|production")
	}
	// --dev-store is a dev-posture flag. Production keeps exactly one durable
	// execution-store path (--mysql-dsn) so the fail-closed posture gate cannot
	// be satisfied by a file in someone's cache directory.
	if cfg.mode != "dev" && cfg.devStore != "" {
		return serverConfig{}, fmt.Errorf("--dev-store is only valid with --mode=dev; production uses --mysql-dsn")
	}
	if cfg.mysqlDSN != "" && cfg.devStore != "" {
		return serverConfig{}, fmt.Errorf("--dev-store and --mysql-dsn are mutually exclusive")
	}
	if _, err := parseDevStoreSpec(cfg.devStore); err != nil {
		return serverConfig{}, err
	}
	switch cfg.traceMode {
	case "disabled", "stdout", "otlp":
		// valid
	default:
		return serverConfig{}, fmt.Errorf("--trace must be one of: disabled|stdout|otlp")
	}
	switch cfg.redisMode {
	case "", distributed.RedisModeSingle, distributed.RedisModeSentinel, distributed.RedisModeCluster:
		// valid
	default:
		return serverConfig{}, fmt.Errorf("--redis-mode must be one of: single|sentinel|cluster")
	}
	if cfg.runnerIdentityTTL < 0 {
		return serverConfig{}, fmt.Errorf("--runner-identity-ttl must not be negative")
	}
	if cfg.runnerInstanceIdleTTL < 0 {
		return serverConfig{}, fmt.Errorf("--runner-instance-idle-ttl must not be negative")
	}
	if cfg.runnerInstancePruneInterval < 0 {
		return serverConfig{}, fmt.Errorf("--runner-instance-prune-interval must not be negative")
	}
	if cfg.registrationCodeTTL < 0 {
		return serverConfig{}, fmt.Errorf("--registration-code-ttl must not be negative")
	}
	if cfg.runnerIdentityCacheTTL < 0 {
		// 0 is the documented way to turn the cache off; a negative value is an
		// operator who meant something this binary cannot honour, so it fails
		// loudly rather than silently disabling.
		return serverConfig{}, fmt.Errorf("--runner-identity-cache-ttl must not be negative (use 0 to disable)")
	}
	if cfg.queueMaxDepth < 0 {
		return serverConfig{}, fmt.Errorf("--queue-max-depth must not be negative (0 disables the bound)")
	}
	if cfg.queueDepthSampleInterval <= 0 {
		// The flag default is already the transport's 1s. Zero or a negative
		// value is an operator who meant something this binary cannot honour,
		// so it fails loudly instead of silently sampling at a different rate.
		return serverConfig{}, fmt.Errorf("--queue-depth-sample-interval must be positive")
	}
	// The repair worker's knobs are validated even when it is disabled: a
	// negative value is a typo either way, and discovering it on the day the
	// worker is enabled is worse than at startup.
	if cfg.executionDriftInterval <= 0 {
		return serverConfig{}, fmt.Errorf("--execution-drift-interval must be positive")
	}
	if cfg.executionDriftStaleAfter <= 0 {
		return serverConfig{}, fmt.Errorf("--execution-drift-stale-after must be positive")
	}
	if cfg.executionDriftBatch <= 0 {
		return serverConfig{}, fmt.Errorf("--execution-drift-batch must be positive")
	}
	cfg.paramValidation = xflowsdk.ParamValidationMode(paramValidation)
	if cfg.paramValidation != "" && !cfg.paramValidation.Valid() {
		return serverConfig{}, fmt.Errorf("--param-validation must be one of: off|warn|enforce")
	}
	// Backwards compatibility: when no Redis address and no HA topology flags
	// are provided, default to the in-memory backend.
	haConfigured := cfg.redisMode != "" || cfg.redisSentinelAddrs != "" || cfg.redisClusterAddrs != ""
	if cfg.redis == "" && !haConfigured {
		cfg.memory = true
	}
	if cfg.apiLimits.Mode == apiserver.APIRateLimitModeRedis && cfg.memory {
		return serverConfig{}, fmt.Errorf("--api-rate-limit-mode=redis needs a Redis backend (--redis or --redis-mode); it cannot share a rate through --memory")
	}
	// Kafka only carries the tasks; Redis stays the scheduling authority, and the
	// in-memory backend has no task transport to replace. Refuse here, before
	// anything connects, instead of letting the setting be ignored.
	if cfg.kafkaRequested() && cfg.memory {
		return serverConfig{}, fmt.Errorf("--kafka-* settings need a Redis backend (--redis or --redis-mode); they cannot take effect with --memory or without Redis")
	}
	kafkaCfg, err := buildKafkaConfig(cfg)
	if err != nil {
		return serverConfig{}, err
	}
	cfg.kafka = kafkaCfg
	// The blob layer keeps bytes on a shared volume and metadata in the
	// database, and it rides on the Redis-backed backend. Refuse any selection
	// that cannot work here, before anything opens.
	if err := validateBlobFlags(cfg); err != nil {
		return serverConfig{}, err
	}
	return cfg, nil
}

// apiLimitEnv names the environment variables that set the API admission
// limits. Each overrides its flag when set to a non-empty value, the same
// precedence XFLOW_MASTER_KEY has over --master-key-file: a container
// platform's environment is the operator's last word over an image's baked-in
// argv.
const (
	envAPIRate          = "XFLOW_API_RATE"
	envAPIBurst         = "XFLOW_API_BURST"
	envAPIMaxInflight   = "XFLOW_API_MAX_INFLIGHT"
	envAPIRateLimitMode = "XFLOW_API_RATE_LIMIT_MODE"
)

// applyAPILimitEnv overlays the XFLOW_API_* environment onto l. A value that
// does not parse fails startup rather than silently keeping the flag's value.
func applyAPILimitEnv(l *apiserver.APILimits, lookup func(string) (string, bool)) error {
	if v, ok := lookup(envAPIRate); ok && v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("%s: %q is not a number", envAPIRate, v)
		}
		l.Rate = f
	}
	for _, e := range []struct {
		name string
		dst  *int
	}{{envAPIBurst, &l.Burst}, {envAPIMaxInflight, &l.MaxInflight}} {
		if v, ok := lookup(e.name); ok && v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("%s: %q is not an integer", e.name, v)
			}
			*e.dst = n
		}
	}
	if v, ok := lookup(envAPIRateLimitMode); ok && v != "" {
		l.Mode = v
	}
	return nil
}

// Queue backpressure environment variables, following the same overlay rule
// as the XFLOW_API_* set above: a non-empty value overrides the flag, and an
// unparseable one fails startup rather than silently keeping the flag.
const (
	envQueueMaxDepth            = "XFLOW_QUEUE_MAX_DEPTH"
	envQueueDepthSampleInterval = "XFLOW_QUEUE_DEPTH_SAMPLE_INTERVAL"
)

// applyQueueEnv overlays the XFLOW_QUEUE_* environment onto cfg.
func applyQueueEnv(cfg *serverConfig, lookup func(string) (string, bool)) error {
	if v, ok := lookup(envQueueMaxDepth); ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("%s: %q is not an integer", envQueueMaxDepth, v)
		}
		cfg.queueMaxDepth = n
	}
	if v, ok := lookup(envQueueDepthSampleInterval); ok && v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("%s: %q is not a duration", envQueueDepthSampleInterval, v)
		}
		cfg.queueDepthSampleInterval = d
	}
	return nil
}

// Execution drift repair environment variables, following the same overlay
// rule as the XFLOW_QUEUE_* set: a non-empty value overrides the flag, and an
// unparseable one fails startup rather than silently keeping the flag.
const (
	envExecutionDriftRepairEnabled = "XFLOW_EXECUTION_DRIFT_REPAIR_ENABLED"
	envExecutionDriftInterval      = "XFLOW_EXECUTION_DRIFT_INTERVAL"
	envExecutionDriftStaleAfter    = "XFLOW_EXECUTION_DRIFT_STALE_AFTER"
	envExecutionDriftBatch         = "XFLOW_EXECUTION_DRIFT_BATCH"
	envExecutionDriftDryRun        = "XFLOW_EXECUTION_DRIFT_DRY_RUN"
)

// applyExecutionDriftEnv overlays the XFLOW_EXECUTION_DRIFT_* environment onto
// cfg. The booleans are parsed rather than read as "set means true" so an
// operator can turn a value baked into an image's environment back off.
func applyExecutionDriftEnv(cfg *serverConfig, lookup func(string) (string, bool)) error {
	for _, e := range []struct {
		name string
		dst  *bool
	}{
		{envExecutionDriftRepairEnabled, &cfg.executionDriftRepairEnabled},
		{envExecutionDriftDryRun, &cfg.executionDriftDryRun},
	} {
		if v, ok := lookup(e.name); ok && v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return fmt.Errorf("%s: %q is not a boolean", e.name, v)
			}
			*e.dst = b
		}
	}
	for _, e := range []struct {
		name string
		dst  *time.Duration
	}{
		{envExecutionDriftInterval, &cfg.executionDriftInterval},
		{envExecutionDriftStaleAfter, &cfg.executionDriftStaleAfter},
	} {
		if v, ok := lookup(e.name); ok && v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("%s: %q is not a duration", e.name, v)
			}
			*e.dst = d
		}
	}
	if v, ok := lookup(envExecutionDriftBatch); ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("%s: %q is not an integer", envExecutionDriftBatch, v)
		}
		cfg.executionDriftBatch = n
	}
	return nil
}

// validateAPILimitFlags reports a limit this binary cannot honour in the flag
// vocabulary; apiserver.New checks the same rules again for embedders.
func validateAPILimitFlags(l apiserver.APILimits) error {
	if l.Rate < 0 || math.IsNaN(l.Rate) || math.IsInf(l.Rate, 0) {
		return fmt.Errorf("--api-rate must be a finite number no less than 0 (0 disables the limit)")
	}
	if l.Burst < 0 {
		return fmt.Errorf("--api-burst must not be negative (0 derives it from --api-rate)")
	}
	switch l.Mode {
	case "", apiserver.APIRateLimitModeLocal, apiserver.APIRateLimitModeRedis:
	default:
		return fmt.Errorf("--api-rate-limit-mode must be one of: local|redis")
	}
	return nil
}

// devStoreKind is the execution-store family a --dev-store value names.
type devStoreKind int

const (
	// devStoreSQLite is the dev default. path is empty for the default file.
	devStoreSQLite devStoreKind = iota
	devStoreMemory
	devStoreNone
)

// devStoreSpec is the parsed form of --dev-store. It is resolved once during
// flag validation and again when the store is opened; both go through
// parseDevStoreSpec so an invalid value can never reach startup.
type devStoreSpec struct {
	kind devStoreKind
	// path is the SQLite file, empty meaning the dev default path.
	path string
}

// parseDevStoreSpec parses --dev-store. "" and "sqlite" select the default
// SQLite file, "sqlite:<path>" an explicit one, "memory" the in-memory store,
// and "none" the storeless posture.
func parseDevStoreSpec(raw string) (devStoreSpec, error) {
	switch raw {
	case "", "sqlite":
		return devStoreSpec{kind: devStoreSQLite}, nil
	case "memory":
		return devStoreSpec{kind: devStoreMemory}, nil
	case "none":
		return devStoreSpec{kind: devStoreNone}, nil
	}
	path, ok := strings.CutPrefix(raw, "sqlite:")
	if !ok {
		return devStoreSpec{}, fmt.Errorf("--dev-store must be one of: sqlite, sqlite:<path>, memory, none")
	}
	if strings.TrimSpace(path) == "" {
		return devStoreSpec{}, fmt.Errorf("--dev-store=sqlite:<path> requires a non-empty path")
	}
	return devStoreSpec{kind: devStoreSQLite, path: path}, nil
}

// defaultDevStorePath is the SQLite file a dev server uses when --dev-store
// does not name one. It lives under the OS user cache directory, never in the
// working tree: starting a server from a checkout must not create a database
// file there.
func defaultDevStorePath() (string, error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("--dev-store: resolve user cache directory: %w", err)
	}
	return filepath.Join(dir, "xflow", "dev.sqlite"), nil
}

// openDevExecutionStore builds the execution store a --mode=dev server runs
// on. Nothing here applies in production: --dev-store is rejected by
// parseServerConfig, and production builds its store exclusively from
// --mysql-dsn.
//
// The dev store is deliberately the same sqlstore core production uses, so
// listing, filtering and (later) the statistics aggregates exercise the real
// SQL on a developer machine. Side effects of a non-nil store are printed
// rather than hidden — supplies, schedule overlays and audit reconciliation
// become SQL-backed, which is a behaviour change from the storeless posture.
func openDevExecutionStore(raw string, supplyAtRest sqlstore.SupplyEncryption) (store.Store, error) {
	spec, err := parseDevStoreSpec(raw)
	if err != nil {
		return nil, err
	}
	switch spec.kind {
	case devStoreNone:
		log.Println("xflow-server: WARNING --dev-store=none: no execution store; GET /v1/executions answers 501 and latest_execution stays absent")
		return nil, nil
	case devStoreMemory:
		log.Println("xflow-server: dev execution store: in-memory (lost on restart)")
		return memstore.New(), nil
	}
	path := spec.path
	if path == "" {
		if path, err = defaultDevStorePath(); err != nil {
			return nil, err
		}
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("--dev-store: create %s: %w", dir, err)
		}
	}
	if err := secureDevStoreFile(path); err != nil {
		return nil, fmt.Errorf("--dev-store: secure %s: %w", path, err)
	}
	p, err := sqlitestore.New(path, sqlitestore.WithAutoMigrate(), sqlitestore.WithSupplyEncryption(supplyAtRest))
	if err != nil {
		return nil, fmt.Errorf("--dev-store: open sqlite at %s: %w", path, err)
	}
	if err := secureDevStoreSidecars(path); err != nil {
		return nil, fmt.Errorf("--dev-store: secure sidecars of %s: %w", path, err)
	}
	log.Printf("xflow-server: dev execution store: SQLite at %s (also enables SQL supplies, schedule overlays and audit reconciliation; not production)", path)
	return p, nil
}

// secureDevStoreFile makes the dev SQLite file owner-only (0600) before the
// driver opens it. The driver creates a missing file with the process default
// (typically 0644), and this store holds execution rows, supplies and audit
// data, so a world-readable file is not acceptable even in dev. Creating the
// empty file here with O_EXCL makes the driver open an existing file instead
// of creating one, so the mode is ours from the first byte. An existing file
// that is wider than 0600 (an older release created it, or it was copied)
// is tightened in place; only the path and the old mode are logged.
func secureDevStoreFile(path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	switch {
	case err == nil:
		return f.Close()
	case !errors.Is(err, os.ErrExist):
		return err
	}
	return tightenDevStorePermission(path)
}

// secureDevStoreSidecars tightens SQLite's -wal and -shm files after the driver
// has created them. The ncruces/go-sqlite3 VFS opens both with mode 0666, so
// they follow the umask (typically 0644) instead of the database file's 0600 —
// measured, not assumed: pre-creating them does not help either, because
// SQLite replaces the WAL when it opens the database. The WAL holds committed
// rows, so it must not be readable by other local users. Both files disappear
// when the last connection closes and are recreated on the next open, which is
// why the tightening has to run here after every open.
func secureDevStoreSidecars(path string) error {
	for _, sidecar := range []string{path + "-wal", path + "-shm"} {
		if err := tightenDevStorePermission(sidecar); err != nil {
			return err
		}
	}
	return nil
}

// tightenDevStorePermission narrows an existing store artifact to 0600. A
// missing file is fine: not every SQLite mode creates every sidecar.
func tightenDevStorePermission(path string) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	perm := info.Mode().Perm()
	if perm&^os.FileMode(0o600) == 0 {
		return nil
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return err
	}
	log.Printf("xflow-server: dev execution store: tightened permissions on %s from %04o to 0600", path, perm)
	return nil
}

// buildRedisConfig assembles a distributed.RedisConfig from CLI flags. It
// returns nil when the legacy single-address path should be used, preserving
// backwards compatibility for deployments that only pass --redis. It is
// fail-closed: invalid mode/address combinations return an error.
func buildRedisConfig(cfg serverConfig) (*distributed.RedisConfig, error) {
	mode := cfg.redisMode
	if mode == "" {
		mode = distributed.RedisModeSingle
	}

	// If only --redis is provided (no HA-specific flags), keep the legacy
	// RedisAddr path so existing deployments are untouched.
	haConfigured := cfg.redisMode != "" ||
		cfg.redisSentinelAddrs != "" ||
		cfg.redisClusterAddrs != "" ||
		cfg.redisSentinelMaster != "" ||
		cfg.redisUsername != "" ||
		cfg.redisPassword != "" ||
		cfg.redisSentinelUsername != "" ||
		cfg.redisSentinelPassword != "" ||
		cfg.redisDB != 0 ||
		cfg.redisTLS

	// Sentinel deployments may use credentials that differ from the Redis
	// master credentials. Fall back to the master credentials when the
	// sentinel-specific flags are not supplied.
	sentinelUsername := cfg.redisSentinelUsername
	if sentinelUsername == "" {
		sentinelUsername = cfg.redisUsername
	}
	sentinelPassword := cfg.redisSentinelPassword
	if sentinelPassword == "" {
		sentinelPassword = cfg.redisPassword
	}

	var rc *distributed.RedisConfig
	switch mode {
	case distributed.RedisModeSingle:
		if !haConfigured {
			return nil, nil
		}
		if cfg.redis != "" {
			rc = &distributed.RedisConfig{
				Mode:     distributed.RedisModeSingle,
				Addrs:    []string{cfg.redis},
				Username: cfg.redisUsername,
				Password: cfg.redisPassword,
				DB:       cfg.redisDB,
			}
		} else {
			rc = &distributed.RedisConfig{
				Mode:     distributed.RedisModeSingle,
				Username: cfg.redisUsername,
				Password: cfg.redisPassword,
				DB:       cfg.redisDB,
			}
		}

	case distributed.RedisModeSentinel:
		rc = &distributed.RedisConfig{
			Mode:             distributed.RedisModeSentinel,
			Addrs:            splitAddrs(cfg.redisSentinelAddrs),
			MasterName:       cfg.redisSentinelMaster,
			Username:         cfg.redisUsername,
			Password:         cfg.redisPassword,
			SentinelUsername: sentinelUsername,
			SentinelPassword: sentinelPassword,
			DB:               cfg.redisDB,
		}

	case distributed.RedisModeCluster:
		rc = &distributed.RedisConfig{
			Mode:     distributed.RedisModeCluster,
			Addrs:    splitAddrs(cfg.redisClusterAddrs),
			Username: cfg.redisUsername,
			Password: cfg.redisPassword,
		}

	default:
		return nil, fmt.Errorf("unsupported redis mode %q", mode)
	}

	if cfg.redisTLS {
		rc.TLSConfig = &tls.Config{}
	}
	if err := rc.Validate(); err != nil {
		return nil, err
	}
	return rc, nil
}

// envKafkaSASLPassword names the environment variable that supplies the Kafka
// SASL password. It overrides --kafka-sasl-password when non-empty, the same
// precedence XFLOW_MASTER_KEY has over --master-key-file: a secret belongs in the
// environment, not in an argv that every local user can read.
const envKafkaSASLPassword = "XFLOW_KAFKA_SASL_PASSWORD"

// applyKafkaEnv overlays the Kafka SASL password environment variable onto cfg.
func applyKafkaEnv(cfg *serverConfig, lookup func(string) (string, bool)) {
	if v, ok := lookup(envKafkaSASLPassword); ok && v != "" {
		cfg.kafkaSASLPassword = v
	}
}

// kafkaRequested reports whether any Kafka setting was given. The password
// counts, so a credential supplied without brokers is reported as a
// misconfiguration instead of silently leaving the deployment on Asynq.
func (c serverConfig) kafkaRequested() bool {
	return c.kafkaBrokers != "" || c.kafkaTLS || c.kafkaSASLMechanism != "" ||
		c.kafkaSASLUsername != "" || c.kafkaSASLPassword != "" ||
		c.kafkaCreateTopics || c.kafkaPartitions != 0 || c.kafkaReplicationFactor != 0
}

// buildKafkaConfig turns the --kafka-* flags into the transport configuration,
// or nil when none was given (Asynq stays the transport). It validates with the
// same rules distributed.New applies, so a bad setting fails at flag parsing,
// before any connection is opened. Nothing is defaulted here: partitions and
// the replication factor stay as given, and Validate rejects them when they are
// missing with --kafka-create-topics or present without it.
//
// The SASL password is scrubbed from a Validate error: the SCRAM mechanism
// builder quotes the password in its SASLprep failure, and a startup error ends
// up in logs.
func buildKafkaConfig(cfg serverConfig) (*distributed.KafkaConfig, error) {
	if !cfg.kafkaRequested() {
		return nil, nil
	}
	if cfg.kafkaBrokers == "" {
		return nil, fmt.Errorf("--kafka-brokers is required when any other --kafka-* setting or %s is given", envKafkaSASLPassword)
	}
	kc := &distributed.KafkaConfig{
		Brokers:           splitAddrs(cfg.kafkaBrokers),
		SASLMechanism:     cfg.kafkaSASLMechanism,
		SASLUsername:      cfg.kafkaSASLUsername,
		SASLPassword:      cfg.kafkaSASLPassword,
		CreateTopics:      cfg.kafkaCreateTopics,
		Partitions:        cfg.kafkaPartitions,
		ReplicationFactor: cfg.kafkaReplicationFactor,
	}
	if cfg.kafkaTLS {
		// A nil RootCAs verifies against the system roots, and the broker name
		// is taken from each broker address.
		kc.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if err := kc.Validate(); err != nil {
		msg := err.Error()
		if cfg.kafkaSASLPassword != "" {
			msg = strings.ReplaceAll(msg, cfg.kafkaSASLPassword, "[redacted]")
		}
		return nil, fmt.Errorf("kafka flags: %s", msg)
	}
	return kc, nil
}

func splitAddrs(s string) []string {
	parts := strings.Split(s, ",")
	addrs := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			addrs = append(addrs, p)
		}
	}
	return addrs
}

func parseTrustedProxyPrefixes(raw string) ([]netip.Prefix, error) {
	cidrs := splitAddrs(raw)
	prefixes := make([]netip.Prefix, 0, len(cidrs))
	for _, cidr := range cidrs {
		prefix, err := netip.ParsePrefix(cidr)
		if err != nil {
			return nil, fmt.Errorf("--trusted-proxies contains invalid CIDR %q: %w", cidr, err)
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes, nil
}

// resolveBackendTarget decides which backend the server actually connects to.
//
// --memory is a safety net, not a preference: an operator who passes it is
// saying "do not touch a shared Redis", and the flags that name one are
// frequently inherited from an environment file rather than typed on the
// command line. So --memory has to win over both the legacy --redis address
// and the HA config built from the sentinel/cluster flags — dropping either
// one silently points a throwaway process at a real, possibly production,
// Redis instance and lets it write leases and queues there.
//
// It is a separate function because runServer needs a listener, a store, a
// tracer and a Redis before it reaches this branch, which is why nothing
// executed the branch: cmd/server has no test that calls runServer at all.
// overrode reports whether a Redis configuration was actually discarded, so
// the caller only warns when there was something to ignore.
func resolveBackendTarget(memory bool, redisAddr string, redisConfig *distributed.RedisConfig) (addr string, rc *distributed.RedisConfig, overrode bool) {
	if !memory {
		return redisAddr, redisConfig, false
	}
	return "", nil, redisAddr != "" || redisConfig != nil
}

// serverDeps carries the dependencies buildServerOptions needs but does not
// build itself: everything runServer constructs earlier in its body (logger,
// tracer, authenticators, audit sink, enrollment stores, ...) arrives here
// through this struct rather than being re-derived from cfg, so there is one
// place — runServer — that decides how each dependency gets built.
type serverDeps struct {
	logger                engine.Logger
	m                     *metrics.Metrics
	tracer                tracing.Tracer
	workflowAuth          apiserver.WorkflowAuthenticator
	principalAuth         apiserver.PrincipalAuthenticator
	audit                 apiserver.AuditSink
	artifactStore         *store.ArtifactStore
	auth                  control.Authenticator
	registrationCodeStore control.RegistrationCodeStore
	issuedIdentityStore   control.IssuedIdentityStore
	runnerPoolStore       store.RunnerPoolStore
	singleToken           bool
	durableAudit          bool
	supplyAtRest          *supplyenc.AtRest
	resumeCallbackKey     []byte
}

// buildServerOptions translates cfg and deps into the xflowsdk.ServerOption
// slice that runServer hands to xflowsdk.NewServer. It is split out of
// runServer so a test can drive it directly: xflowsdk.serverConfig is
// unexported and *Server has no accessor for identity TTL (or most of the
// other options), so the only way to check what an option slice actually
// does is to feed it to NewServer and observe behaviour — which requires
// this exact assembly, not a hand-rolled stand-in for it.
func buildServerOptions(cfg serverConfig, deps serverDeps) []xflowsdk.ServerOption {
	// The assembly lives in sdk/xflow, not here. Every option below is a
	// translation of a flag; the wiring those options drive — supply wire
	// encryption, the audit reconcile worker and its leader gate, the module
	// set — is the SDK's, so an embedded host and this binary cannot end up
	// with different postures. Before this, they did: an SDK server had no
	// workflow-API authenticator at all, left supply content unencrypted on the
	// runner hop, and built no reconciler.
	//
	// Options are passed unconditionally wherever the zero value already means
	// "off" — a nil metrics registry, an empty artifact store, an unset address.
	// The conditionals below are only the ones a flag genuinely gates. Wrapping
	// the rest in nil checks would reintroduce, one `if` at a time, the same
	// per-field transcription this refactor removes.
	serverOpts := []xflowsdk.ServerOption{
		xflowsdk.WithServerLogger(deps.logger),
		xflowsdk.WithServerMetrics(deps.m),
		xflowsdk.WithServerMetricsAddr(cfg.metricsAddr, cfg.metricsPath),
		xflowsdk.WithServerTracer(deps.tracer),
		xflowsdk.WithServerConcurrency(cfg.concurrency),
		xflowsdk.WithServerOutboxDiscoveryPage(cfg.outboxDiscoveryPage),
		// Unconditional: maxDepth 0 (the flag default) disables the bound and
		// starts no sampler, so a deployment that never passes the flags keeps
		// the pre-existing unbounded behaviour. The interval is validated to
		// be positive and is ignored by the SDK unless maxDepth is set.
		xflowsdk.WithServerQueueBackpressure(cfg.queueMaxDepth, cfg.queueDepthSampleInterval),
		xflowsdk.WithServerWorkflowAuth(deps.workflowAuth, cfg.requireAPIAuth),
		xflowsdk.WithServerPrincipalAuth(deps.principalAuth, apiserver.NamespaceAwareAuthorizer{}, deps.audit),
		xflowsdk.WithServerArtifacts(deps.artifactStore),
		xflowsdk.WithServerHTTPAddr(cfg.addr),
		xflowsdk.WithServerGRPCAddr(cfg.grpcAddr),
		xflowsdk.WithServerTLS(cfg.tlsCert, cfg.tlsKey, cfg.tlsClientCA),
		xflowsdk.WithServerTrustedProxies(cfg.trustedProxies),
		xflowsdk.WithServerSupplyKeyRotation(cfg.supplyKeyRotation),
		// The two runner-metrics flags are deliberately unbound:
		// --enable-runner-metrics-proxy opens the inbox, --runner-metrics-interval
		// annotates every heartbeat response. A negative interval suspends
		// reporting fleet-wide, which is exactly the case an operator reaches
		// for while the inbox is off.
		xflowsdk.WithServerRunnerMetricsInterval(cfg.runnerMetricsInterval),
		xflowsdk.WithServerRunnerInstancePruning(cfg.runnerInstanceIdleTTL, cfg.runnerInstancePruneInterval),
		xflowsdk.WithServerDiagnosticSnapshots(cfg.diagnosticSnapshots),
		xflowsdk.WithServerResumeCallbackKey(deps.resumeCallbackKey),
		xflowsdk.WithServerPublicBaseURL(cfg.publicBaseURL),
		// POST /v1/artifacts?kind=native checks the ELF header before storing.
		// Registering the validator only makes the kind available; uploading
		// still needs a principal holding artifact.native.write.
		xflowsdk.WithServerArtifactValidator(apiserver.ArtifactKindNative, native.ValidateELFHeader),
		// xflow.native executes only on runners with a sandbox. The server
		// declares its descriptor so the type is listed and its params are
		// validated, without registering the handler or needing a sandbox.
		xflowsdk.WithServerNodeDescriptors(native.Descriptors()...),
	}
	if cfg.enableRunnerMetricsProxy {
		serverOpts = append(serverOpts, xflowsdk.WithServerRunnerMetricsProxy())
	}
	// Conditional because the option takes a value: nil (no --kafka-* flag) must
	// leave the transport at Asynq. parseServerConfig already validated it.
	if cfg.kafka != nil {
		serverOpts = append(serverOpts, xflowsdk.WithServerKafkaQueue(*cfg.kafka))
	}
	// The drift repair worker is opt-in because it writes to the durable
	// projection. The other knobs are forwarded only with it: passing them
	// unconditionally would read as "configured" while the worker stays off.
	if cfg.executionDriftRepairEnabled {
		serverOpts = append(serverOpts, xflowsdk.WithServerExecutionDriftRepair(
			cfg.executionDriftInterval,
			cfg.executionDriftStaleAfter,
			cfg.executionDriftBatch,
			cfg.executionDriftDryRun,
		))
	}
	// Runner-auth posture. buildAuthenticator returns DisabledAuthenticator{}
	// for an empty --auth-policy, which control.IsConfigured rejects — so
	// passing it unconditionally made NewServer fail with
	// ErrRunnerAuthPostureUndeclared, whose remedy names SDK options an
	// operator of this binary cannot reach. Declaring the posture in the
	// binary's own terms instead means --mode=dev starts, and --mode=production
	// reaches the gate below, which answers in flag names.
	switch runnerAuthPostureFor(deps.auth, cfg.enroll) {
	case posturePolicy:
		serverOpts = append(serverOpts, xflowsdk.WithServerAuth(deps.auth))
	case postureInsecure:
		serverOpts = append(serverOpts, xflowsdk.WithServerInsecureNoRunnerAuth())
	}
	if cfg.enroll {
		serverOpts = append(serverOpts,
			xflowsdk.WithServerEnroll(deps.registrationCodeStore, deps.issuedIdentityStore),
			xflowsdk.WithServerRunnerPools(deps.runnerPoolStore),
		)
	}
	// Unconditional: cfg.runnerIdentityTTL defaults to (and is validated to be
	// no less than) zero, and zero has no observable effect unless --enroll is
	// also set (there is no issued identity to stamp an expiry on otherwise).
	serverOpts = append(serverOpts, xflowsdk.WithServerIdentityTTL(cfg.runnerIdentityTTL))
	// Unconditional for the same reason: zero is a no-op ceiling, and the flag
	// is validated to be no less than zero.
	serverOpts = append(serverOpts, xflowsdk.WithServerRegistrationCodeTTL(cfg.registrationCodeTTL))
	// Unconditional: an empty mode is the SDK default (warn).
	serverOpts = append(serverOpts, xflowsdk.WithServerParamValidation(cfg.paramValidation))
	// Unconditional: the zero value is the default admission posture (no rate
	// limit, a 1024 inflight bound).
	serverOpts = append(serverOpts, xflowsdk.WithServerAPILimits(cfg.apiLimits))
	// Production posture (Task 8 blocker 3), enforced by apiserver.New — the
	// one layer both this binary and every SDK embedder pass through. The
	// declaration carries the three facts that layer cannot see for itself:
	// they describe how the dependencies below were BUILT, not anything the
	// built objects expose. Everything else the gate checks (principal auth,
	// authorizer, audit sink, runner auth, reconcilable store) it reads
	// directly off the config it is handed.
	if cfg.mode == "production" {
		serverOpts = append(serverOpts, xflowsdk.WithServerProduction(
			productionDeclaration(deps.principalAuth, deps.singleToken, deps.durableAudit, deps.supplyAtRest != nil)))
	}
	if cfg.management {
		serverOpts = append(serverOpts, xflowsdk.WithServerManagement())
		// Gate /v1/management/* with the workflow API authenticator when
		// configured; /healthz and /readyz stay open for probes. When no
		// token is set the management surface is open (dev / behind an
		// external gateway) — log a warning so production mis-config is loud.
		if deps.workflowAuth != nil {
			serverOpts = append(serverOpts,
				xflowsdk.WithServerHTTPMiddleware(apiserver.ManagementAuthMiddleware(deps.workflowAuth)))
			log.Println("xflow-server: management module enabled; /v1/management/* gated by --api-auth-token")
		} else {
			log.Println("xflow-server: WARNING management module enabled without --api-auth-token; /v1/management/* is open (dev only)")
		}
	}
	return serverOpts
}

// runServer builds every dependency from cfg, assembles the server and blocks
// in srv.Run until shutdown.
//
// ctx is the parent of the signal context installed below, and is the only
// reason this takes a context at all: main passes context.Background(), which
// never cancels, so the production lifecycle is still driven purely by
// SIGINT/SIGTERM. A test passes a cancellable ctx so it can drive the same
// graceful-shutdown path without sending the test binary a real signal.
func runServer(ctx context.Context, cfg serverConfig) error {
	logger, err := buildLogger(cfg)
	if err != nil {
		return err
	}
	auth, err := buildAuthenticator(cfg)
	if err != nil {
		return err
	}

	var m *metrics.Metrics
	if cfg.metricsAddr != "" {
		m = metrics.New()
	}

	tracer, shutdownTracing, err := tracing.NewTracerProvider(context.Background(), tracing.ProviderConfig{
		Mode:        cfg.traceMode,
		Endpoint:    cfg.traceEndpoint,
		Insecure:    cfg.traceInsecure,
		ServiceName: "xflow-server",
		Sampler:     tracing.SamplerMode(cfg.traceSampler),
		SampleRatio: cfg.traceRatio,
		Baggage:     cfg.traceBaggage,
	})
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer shutdownTracing(context.Background())

	var workflowAuth apiserver.WorkflowAuthenticator
	var principalAuth apiserver.PrincipalAuthenticator
	singleToken := false
	if mappings, err := loadAuthTokenMappings(cfg); err != nil {
		return err
	} else if len(mappings) > 0 {
		// Multi-namespace path (design §2.3 scheme A): each token binds to its
		// own (subject, namespace, scopes). The same multi-token registry gates
		// the outer management middleware (via WorkflowAuthenticator) and the
		// route-level authz wrapper (via PrincipalAuthenticator). Plaintext
		// tokens are hashed in the constructor and never retained or logged.
		auth := apiserver.NewBearerPrincipalAuthMulti(mappings)
		workflowAuth = auth
		principalAuth = auth
		log.Printf("xflow-server: multi-namespace principal auth enabled (%d token(s))", len(mappings))
	} else if cfg.apiAuthToken != "" {
		// Single-token path: DEV ONLY. Production must use --auth-tokens-file
		// so one token cannot self-grant all scopes (Task 8 blocker 4). The
		// single token is mapped to the G1 operator scopes under the default
		// namespace; the subject is server-configured, callers cannot self-report
		// it. runServer rejects this in production mode (see validateProduction).
		auth := apiserver.NewBearerPrincipalAuth(cfg.apiAuthToken, "xflow-operator",
			[]string{"workflow", "execution", "execution.control", "execution.rerun", "deadletter.list", "deadletter.replay",
				"management.read", "management.write",
				"management.leader.read", "management.runner.read"})
		workflowAuth = auth
		principalAuth = auth
		singleToken = true
	}
	// Master key: env wins over file. ErrNotConfigured is not fatal here —
	// validateProduction decides, so dev keeps working without a key. The
	// previous-key pair is set only during a KEK rotation window.
	supplyAtRest, mkErr := loadSupplyAtRest(supplyKeyInputs{
		currentEnv:   os.Getenv("XFLOW_MASTER_KEY"),
		currentFile:  cfg.masterKeyFile,
		previousEnv:  os.Getenv("XFLOW_MASTER_KEY_PREVIOUS"),
		previousFile: cfg.masterKeyPreviousFile,
	}, os.Stderr)
	if mkErr != nil {
		// A key that was supplied but is unusable is always fatal, in every
		// mode: continuing would silently write plaintext after the operator
		// explicitly asked for encryption.
		return mkErr
	}
	resumeCallbackKey, cbErr := loadResumeCallbackKey(os.Getenv("XFLOW_RESUME_CALLBACK_KEY"), cfg.resumeCallbackKeyFile)
	if cbErr != nil {
		return cbErr
	}

	// G1 audit projection. When --mysql-dsn is set, a durable SQL sink is the
	// authoritative audit target (admission audit persisted before mutations,
	// fail-closed on sink error). Without MySQL, the in-memory sink is the
	// G0/prod-preview projection and is NOT authoritative — production must
	// configure --mysql-dsn. See docs/design/RELEASE-GATES.md §4.
	var sqlStore store.Store
	// enrollDB is the same *gorm.DB the SQL store.Store above is built on
	// (Provider.DB()), lifted to this outer scope so the registrationCodeStore /
	// issuedIdentityStore wiring below — which needs a *gorm.DB, not a
	// store.Store — can reach it without opening a second connection pool.
	// nil in the in-memory (--mysql-dsn unset) case, same as sqlStore.
	var enrollDB *gorm.DB
	// artifactStore serves GET/HEAD /v1/artifacts/{digest}. It needs the two
	// concrete artifact repos rather than the store.Store interface (object
	// storage cannot join a MySQL transaction, so those repos are deliberately
	// outside store.Store — see store/sqlstore/provider.go), which is why it is
	// built from the *sqlstore.Provider directly and stays nil in the in-memory
	// dev mode. A nil store leaves the route unregistered, which is the right
	// outcome: without MySQL there is nowhere authoritative to serve bytes from.
	var artifactStore *store.ArtifactStore
	var audit apiserver.AuditSink
	durableAudit := false
	if cfg.mysqlDSN != "" {
		p, err := mysqlstore.New(cfg.mysqlDSN, mysqlstore.WithSupplyEncryption(supplyAtRest))
		if err != nil {
			return fmt.Errorf("open mysql store: %w", err)
		}
		sqlStore = p
		enrollDB = p.DB()
		artifactStore = store.NewArtifactStore(p.ArtifactObjects(), p.ArtifactIndex())
		audit = apiserver.NewSQLAuditSink(p)
		durableAudit = true
		log.Println("xflow-server: durable SQL store + audit sink enabled (MySQL)")
	} else {
		audit = apiserver.NewInMemoryAuditSink()
		if cfg.mode == "dev" {
			// The dev posture defaults to a SQLite execution store so the
			// execution collection and the workflow list's latest_execution
			// actually work without a MySQL instance. --dev-store=none keeps
			// the old storeless behaviour.
			st, err := openDevExecutionStore(cfg.devStore, supplyAtRest)
			if err != nil {
				return err
			}
			sqlStore = st
		} else {
			log.Println("xflow-server: WARNING --mysql-dsn not set; using in-memory store + in-memory audit (dev only; not production)")
		}
	}

	redisConfig, err := buildRedisConfig(cfg)
	if err != nil {
		return fmt.Errorf("redis config: %w", err)
	}

	redisAddr, redisConfig, overrodeRedis := resolveBackendTarget(cfg.memory, cfg.redis, redisConfig)
	if cfg.memory {
		log.Println("xflow-server: using in-memory backend")
		if overrodeRedis {
			log.Println("xflow-server: WARNING memory flag set, ignoring redis configuration")
		}
	} else if redisConfig != nil {
		log.Printf("xflow-server: using distributed backend (mode=%s addrs=%d master=%q tls=%v db=%d)", redisConfig.Mode, len(redisConfig.Addrs), redisConfig.MasterName, redisConfig.TLSConfig != nil, redisConfig.DB)
	} else if cfg.redis != "" {
		log.Printf("xflow-server: using distributed backend (redis=%s)", cfg.redis)
	}
	if cfg.kafka != nil {
		// Never log the credentials: brokers are addresses, the rest are flags.
		log.Printf("xflow-server: carrying tasks over Kafka (brokers=%d tls=%v sasl=%q create_topics=%v)",
			len(cfg.kafka.Brokers), cfg.kafka.TLS != nil, cfg.kafka.SASLMechanism, cfg.kafka.CreateTopics)
	}

	// registrationCodeStore / issuedIdentityStore back the runner enrollment
	// endpoint. Both are constructed here, in one place, so there is a single
	// pair of variables regardless of which implementation backs them.
	//
	// SQL-backed when --mysql-dsn is set (Task 7): issued runner identities
	// then survive a server restart, using the same *gorm.DB connection pool
	// as the durable execution store above (enrollDB, aliased from
	// sqlStore's Provider.DB()) rather than opening a second one.
	// In-memory otherwise (dev only): every enrolled runner must re-enroll
	// after a restart.
	var registrationCodeStore control.RegistrationCodeStore
	var issuedIdentityStore control.IssuedIdentityStore
	var runnerPoolStore store.RunnerPoolStore
	if cfg.enroll {
		if enrollDB != nil {
			registrationCodeStore = sqlstore.NewRegistrationCodeStore(enrollDB)
			// The SQL store is the only one worth wrapping: the in-memory
			// alternative is already a map read. An operator who wants the
			// pre-cache behaviour passes --runner-identity-cache-ttl=0, which
			// returns this store unchanged.
			issuedIdentityStore = store.NewCachedIssuedIdentityStore(
				sqlstore.NewIssuedIdentityStore(enrollDB), cfg.runnerIdentityCacheTTL, nil)
			runnerPoolStore = sqlstore.NewRunnerPoolStore(enrollDB)
		} else {
			registrationCodeStore = control.NewMemoryRegistrationCodeStore()
			issuedIdentityStore = control.NewMemoryIssuedIdentityStore()
			runnerPoolStore = control.NewMemoryRunnerPoolStore()
		}
	}

	serverOpts := buildServerOptions(cfg, serverDeps{
		logger:                logger,
		m:                     m,
		tracer:                tracer,
		workflowAuth:          workflowAuth,
		principalAuth:         principalAuth,
		audit:                 audit,
		artifactStore:         artifactStore,
		auth:                  auth,
		registrationCodeStore: registrationCodeStore,
		issuedIdentityStore:   issuedIdentityStore,
		runnerPoolStore:       runnerPoolStore,
		singleToken:           singleToken,
		durableAudit:          durableAudit,
		supplyAtRest:          supplyAtRest,
		resumeCallbackKey:     resumeCallbackKey,
	})
	// The blob option needs enrollDB, which exists only here: buildServerOptions
	// runs from tests with no database, so the option is appended after it.
	if serverOpts, err = appendBlobOption(serverOpts, cfg, enrollDB); err != nil {
		return fmt.Errorf("blob store: %w", err)
	}

	srv, err := xflowsdk.NewServer(xflowsdk.ServerConfig{
		RedisAddr:   redisAddr, // legacy single-node path
		RedisConfig: redisConfig,
		Store:       sqlStore,
	}, serverOpts...)
	if err != nil {
		// Rewrite the production posture error into this binary's flags. The
		// gate itself lives in apiserver, which is also what an SDK embedder
		// passes through, so both get the same enforcement and each gets
		// remediation in a vocabulary it has.
		return explainProductionGate(err)
	}

	if cfg.mode == "dev" {
		fmt.Fprintln(os.Stderr, "xflow-server: WARNING --mode=dev: in-memory audit / single-token / anonymous auth are non-production; do not run in production")
	}
	if cfg.mode == "dev" && supplyAtRest == nil {
		fmt.Fprintln(os.Stderr, "xflow-server: WARNING no XFLOW_MASTER_KEY: supply content is stored in plaintext")
	}

	// signal.NotifyContext so SIGINT/SIGTERM trigger graceful shutdown: the
	// HTTP server drains in-flight requests, gRPC GracefulStops, and the
	// control plane's background goroutines (dispatcher, lease sweeper,
	// leader election) exit cleanly instead of being killed mid-transition.
	// Rooted at the caller's ctx so cancelling that drives the identical
	// drain; main's ctx never cancels, leaving signals as the only trigger.
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	// SIGHUP hot-reloads runner auth policy and, when TLS is configured, the
	// server certificate/key/client-CA — both without restarting this process.
	// Registered before srv.Run so no signal delivered after this point can
	// race the wiring; the TLS getter defers reading srv.TLSReloader() until a
	// signal actually arrives, since Run has not yet started the transports
	// (and therefore not yet populated it) at this point in the function.
	//
	// Policy reload is deliberately conditional on --auth-policy: a
	// DisabledAuthenticator has no file to re-read, and buildAuthenticator only
	// returns a *control.FilePolicyStore when --auth-policy was set.
	reload := newReloader()
	if policyStore, ok := auth.(*control.FilePolicyStore); ok && cfg.authPolicy != "" {
		reload.add("auth policy", newPolicyReloadFunc(policyStore, cfg.authPolicy, m))
	}
	reload.add("tls material", newTLSReloadFunc(srv.TLSReloader))
	sig, stopSignal := notifyReloadSignal()
	defer stopSignal()
	go reload.run(ctx, sig)

	// Run starts the reconcile worker along with the transports.
	return srv.Run(ctx)
}

func buildLogger(cfg serverConfig) (engine.Logger, error) {
	var zapCfg zap.Config
	switch cfg.logFormat {
	case "", "text":
		zapCfg = zap.NewDevelopmentConfig()
		zapCfg.Encoding = "console"
	case "json":
		zapCfg = zap.NewProductionConfig()
	default:
		return nil, fmt.Errorf("--log-format must be text or json")
	}
	zapCfg.OutputPaths = []string{"stderr"}
	zapCfg.ErrorOutputPaths = []string{"stderr"}
	log, err := zapCfg.Build()
	if err != nil {
		return nil, err
	}
	return obslogger.NewZapLogger(log), nil
}

// runnerAuthPosture names which of the SDK's three runner-auth declarations
// this binary's flags amount to. NewServer requires exactly one of them and
// rejects combinations: WithServerAuth conflicts with
// WithServerInsecureNoRunnerAuth on `sc.auth != nil` — note, not on
// IsConfigured, so handing it a DisabledAuthenticator still counts as a
// conflict — and WithServerEnroll conflicts with it as well. Deciding once,
// here, is what keeps that invariant checkable.
type runnerAuthPosture int

const (
	// posturePolicy: --auth-policy loaded a real policy store.
	posturePolicy runnerAuthPosture = iota
	// postureEnroll: --enroll declares the posture on its own; runners obtain
	// identities at enrollment time, so no authenticator is passed.
	postureEnroll
	// postureInsecure: neither is set. The SDK requires this to be said out
	// loud rather than inferred from a permissive default.
	postureInsecure
)

func runnerAuthPostureFor(auth control.Authenticator, enroll bool) runnerAuthPosture {
	switch {
	case control.IsConfigured(auth):
		return posturePolicy
	case enroll:
		return postureEnroll
	default:
		return postureInsecure
	}
}

// buildAuthenticator resolves the runner-protocol authenticator from CLI
// flags. Empty --auth-policy falls back to the permissive dev default.
func buildAuthenticator(cfg serverConfig) (control.Authenticator, error) {
	if cfg.authPolicy == "" {
		if cfg.authDryRun {
			log.Println("xflow-server: --auth-dry-run has no effect without --auth-policy; auth remains disabled")
		}
		return control.DisabledAuthenticator{}, nil
	}
	store, err := control.NewFilePolicyStore(cfg.authPolicy, cfg.authDryRun)
	if err != nil {
		return nil, err
	}
	mode := "enforcing"
	if cfg.authDryRun {
		mode = "dry-run"
	}
	log.Printf("xflow-server: runner auth policy loaded from %q (%s)", cfg.authPolicy, mode)
	return store, nil
}

// loadAuthTokenMappings resolves the multi-namespace token→principal registry
// from --auth-tokens-file. The file is a JSON array of objects with fields
// token, subject, namespace, scopes. It returns nil (no error) when neither
// --auth-tokens-file nor --api-auth-token is set so the caller falls back to
// the legacy single-token path. Plaintext tokens are read only here and hashed
// inside NewBearerPrincipalAuthMulti; they are never logged.
//
// File permissions are checked: a world- or group-readable token file is
// rejected (0600 recommended) to avoid leaking bearer tokens.
func loadAuthTokenMappings(cfg serverConfig) ([]apiserver.TokenPrincipalMapping, error) {
	if cfg.authTokensFile == "" {
		return nil, nil
	}
	info, err := os.Stat(cfg.authTokensFile)
	if err != nil {
		return nil, fmt.Errorf("auth-tokens-file: %w", err)
	}
	if mode := info.Mode().Perm(); mode&0077 != 0 {
		return nil, fmt.Errorf("auth-tokens-file %s is group/world readable (mode %o); chmod 0600", cfg.authTokensFile, mode)
	}
	data, err := os.ReadFile(cfg.authTokensFile)
	if err != nil {
		return nil, fmt.Errorf("auth-tokens-file: %w", err)
	}
	var raw []struct {
		Token            string   `json:"token"`
		Subject          string   `json:"subject"`
		Namespace        string   `json:"namespace"`
		Scopes           []string `json:"scopes"`
		AllowedWorkflows []string `json:"allowed_workflows,omitempty"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("auth-tokens-file: invalid JSON: %w", err)
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("auth-tokens-file: no token mappings")
	}
	out := make([]apiserver.TokenPrincipalMapping, 0, len(raw))
	for _, r := range raw {
		if r.Token == "" || r.Subject == "" || r.Namespace == "" {
			return nil, fmt.Errorf("auth-tokens-file: each mapping requires token, subject, and namespace")
		}
		// namespace.Validate rejects "*" along with every other Redis-key-schema
		// character. Skipping this here would let a mapping like
		// {"namespace":"*", ...} reach resolveRequestedNamespaces, which is the
		// first code path that puts a principal's own namespace on the policy
		// side of RunnerPolicy.AllowsNamespace — where "*" means match
		// everything, reopening H1 (an unbounded registration-code ceiling).
		// Reject it loudly at startup instead of silently at request time.
		if err := namespace.Validate(namespace.Namespace(r.Namespace)); err != nil {
			return nil, fmt.Errorf("auth-tokens-file: namespace %q is not a legal namespace name: %w", r.Namespace, err)
		}
		out = append(out, apiserver.TokenPrincipalMapping{
			Token: r.Token, Subject: r.Subject, Namespace: r.Namespace, Scopes: r.Scopes, AllowedWorkflows: r.AllowedWorkflows,
		})
	}
	return out, nil
}

// loadResumeCallbackKey loads the HMAC key for one-time resume callbacks from
// XFLOW_RESUME_CALLBACK_KEY or a 0600 file. Absence is not fatal (leaving the
// callback endpoints fail-closed 501); a supplied key shorter than 16 bytes or
// from a group/world-readable file is rejected at startup.
func loadResumeCallbackKey(envVal, filePath string) ([]byte, error) {
	if s := strings.TrimSpace(envVal); s != "" {
		if len(s) < 16 {
			return nil, fmt.Errorf("XFLOW_RESUME_CALLBACK_KEY must be at least 16 bytes")
		}
		return []byte(s), nil
	}
	if filePath == "" {
		return nil, nil
	}
	info, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("resume-callback-key-file: %w", err)
	}
	if mode := info.Mode().Perm(); mode&0077 != 0 {
		return nil, fmt.Errorf("resume-callback-key-file %s is group/world readable (mode %o); chmod 0600", filePath, mode)
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("resume-callback-key-file: %w", err)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) < 16 {
		return nil, fmt.Errorf("resume-callback-key-file %s must hold at least 16 bytes", filePath)
	}
	return trimmed, nil
}

// productionDeclaration derives the three facts apiserver's production gate
// cannot observe for itself from how this binary built its dependencies.
//
// It is a function rather than a struct literal at the call site so it can be
// tested: a declaration is only worth what its derivation is worth, and
// hard-coding any field to true would silently disable the corresponding
// check with nothing to catch it.
func productionDeclaration(principalAuth apiserver.PrincipalAuthenticator, singleToken, durableAudit, masterKeyLoaded bool) apiserver.ProductionDeclaration {
	return apiserver.ProductionDeclaration{
		DurableAudit: durableAudit,
		// A nil principalAuth is caught by the gate's own principal-auth
		// requirement; declaring "multi-token" for something that does not
		// exist would be a claim about nothing.
		MultiTokenPrincipalAuth: principalAuth != nil && !singleToken,
		SupplyEncryptionAtRest:  masterKeyLoaded,
	}
}

// productionFlagHint maps each production requirement to the flags that
// satisfy it here. apiserver states requirements in front-end-neutral terms
// because an embedded host has no flags; this is where they become the
// vocabulary of THIS binary's operator. TestProductionFlagHintsAreExhaustive
// keeps it in step with apiserver.AllProductionRequirements.
var productionFlagHint = map[apiserver.ProductionRequirement]string{
	apiserver.RequireRunnerAuth:              "--auth-policy or --enroll",
	apiserver.RequirePrincipalAuth:           "--auth-tokens-file",
	apiserver.RequireMultiTokenPrincipalAuth: "--auth-tokens-file (--api-auth-token is a single shared token and is dev-only)",
	apiserver.RequireAuthorizer:              "no flag: this binary always wires one, so reaching this is a bug worth reporting",
	apiserver.RequireAuditSink:               "--mysql-dsn",
	apiserver.RequireDurableAudit:            "--mysql-dsn (the in-memory sink is dev-only)",
	apiserver.RequireAuditReconciler:         "--mysql-dsn",
	apiserver.RequireSupplyEncryptionAtRest:  "XFLOW_MASTER_KEY or --master-key-file (generate with: openssl rand -base64 32)",
}

// explainProductionGate rewrites apiserver's production posture error into
// this binary's terms: every unmet requirement, why it matters, and the flag
// that fixes it. Any other error passes through untouched.
//
// The operator sees the whole list, not the first item — a server that named
// one missing piece per start would turn a fresh production deploy into a
// sequence of start-fix-restart cycles.
func explainProductionGate(err error) error {
	var gate *apiserver.ProductionGateError
	if !errors.As(err, &gate) {
		return err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "xflow-server: --mode=production is not satisfied (%d requirement(s)); pass --mode=dev to run without them:", len(gate.Unmet))
	for _, r := range gate.Unmet {
		fmt.Fprintf(&b, "\n  - %s\n      why:  %s\n      set:  %s", r, r.Reason(), productionFlagHint[r])
	}
	return errors.New(b.String())
}
