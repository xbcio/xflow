package xflow

import (
	"errors"
	"fmt"

	"github.com/xbcio/xflow/backend/providers/distributed"
	"github.com/xbcio/xflow/store"
)

// ClusterConfig holds Redis/Asynq adapter configuration for NewCluster.
//
// Common runtime settings such as concurrency, hooks, logger, and supported
// node definitions are passed with Option values.
type ClusterConfig struct {
	// RedisAddr is the Redis server address used by the Asynq queue and Redis
	// state store. It is required, for example "localhost:6379".
	RedisAddr string

	// Store is an optional durable metadata store, such as sqlstore over GORM
	// or memstore for tests. Nil means Redis-only runtime state with no SQL
	// persistence mirror. xflow.WithStore supplies the same value through the
	// common option set; this field wins when both are set.
	Store store.Store

	// DisableConsumer leaves this SDK instance as an API/control client only:
	// it can submit, inspect, cancel, and signal executions, but this process
	// will not consume Asynq tasks or run timeout monitoring. Use this for
	// API-only pods; worker pods should leave it false and register executable
	// node definitions with WithNodes.
	DisableConsumer bool

	// OutputCompression stores node outputs zstd-compressed in Redis. Off by
	// default. Node outputs are the largest values a workflow keeps there, so
	// this is the knob that bounds the keyspace a busy workflow needs.
	//
	// Enable it only once every process reading this Redis can decode a frame.
	// Reads do not depend on the setting in either direction — the store
	// recognises a compressed value by its header — so the safe sequence is to
	// ship the code everywhere first and enable this afterwards, and disabling it
	// again needs no migration. See rstate/output_codec.go.
	OutputCompression bool

	// Kafka selects Kafka as the task transport instead of the default Asynq.
	// Nil (the default) keeps Asynq, exactly as before.
	//
	// Redis stays the scheduling authority — execution state, the durable
	// outbox and task leases all remain there, and Kafka only carries the
	// tasks — so RedisAddr is still required. Every process of one deployment
	// (API pods, worker pods, the server) must select the same transport:
	// a producer on one and a consumer on the other never meet. Tasks already
	// waiting in Asynq queues are not migrated to Kafka when a running
	// deployment switches over; drain them first.
	//
	// The configuration is validated, and the deployment's topics are checked
	// (and created when KafkaConfig.CreateTopics is set), inside NewCluster; an
	// invalid configuration or an unreachable broker makes it return an error.
	// See distributed.WithKafkaQueue.
	Kafka *distributed.KafkaConfig

	// Blob turns on the blob layer: batch items above Blob.InlineMax are kept in
	// Blob.Store instead of in Redis, and a background collector reclaims blobs
	// nothing references any more. Nil (the default) leaves the backend exactly
	// as before.
	//
	// The blob layer is part of the durable mode, so it needs a persistent store
	// (ClusterConfig.Store, or xflow.WithStore); NewCluster returns an error
	// without one. Blob.Store and Blob.Index are built by the caller, and
	// Blob.Enabled stays false unless set: while it is false the backend only
	// reads references that already exist and never stores a payload. The
	// collector runs only in consuming processes, so a deployment needs at least
	// one with DisableConsumer false. See distributed.WithBlobStore.
	Blob *distributed.BlobConfig
}

// NewCluster creates a distributed engine backed by Redis/Asynq and an optional
// persistent Store.
//
// Use NewCluster when executions may outlive a process, multiple instances need
// to share the queue/state, or API pods and worker pods are separated. Cluster
// workflows must use portable typed nodes (node.Define, built-ins); LocalNode
// submissions are rejected because Go function values cannot be serialized or
// executed by another process.
//
// Consumer-capable worker processes should pass xflow.WithNodes for every
// custom node type they may execute. API-only processes can set
// ClusterConfig.DisableConsumer=true to submit, signal, cancel, and inspect
// without consuming tasks.
//
// Example:
//
//	eng, err := xflow.NewCluster(xflow.ClusterConfig{RedisAddr: "localhost:6379"})
//	eng, err := xflow.NewCluster(xflow.ClusterConfig{RedisAddr: addr, Store: sqlstore.New(db)}, xflow.WithConcurrency(16))
func NewCluster(clusterCfg ClusterConfig, opts ...Option) (*Engine, error) {
	cfg := &engineConfig{concurrency: 10}
	for _, o := range opts {
		o(cfg)
	}
	if err := validateExecutionModeConfig(cfg); err != nil {
		return nil, err
	}
	if err := validateNamespaceConfig(cfg); err != nil {
		return nil, err
	}
	if clusterCfg.RedisAddr == "" {
		return nil, errors.New("xflow.NewCluster: RedisAddr is required")
	}
	if cfg.concurrency <= 0 {
		cfg.concurrency = 10
	}

	asynqOpts := []distributed.Option{
		distributed.WithConcurrency(cfg.concurrency),
		distributed.WithConsumer(!clusterCfg.DisableConsumer),
		distributed.WithOutputCompression(clusterCfg.OutputCompression),
	}
	if cfg.executionMode == ExecutionModeTransient {
		asynqOpts = append(asynqOpts, distributed.WithTransientMode(cfg.transientTTL, cfg.transientCompletionTTL))
	}
	if clusterCfg.Kafka != nil {
		asynqOpts = append(asynqOpts, distributed.WithKafkaQueue(*clusterCfg.Kafka))
	}
	if clusterCfg.Blob != nil {
		asynqOpts = append(asynqOpts, distributed.WithBlobStore(*clusterCfg.Blob))
	}
	if pool := resolveResourcePool(cfg); pool != nil && !clusterCfg.DisableConsumer {
		// Only worker pods need a pool; API-only pods don't dispatch handlers.
		asynqOpts = append(asynqOpts, distributed.WithResourcePool(pool))
	}
	if fn := artifactCodeResolverFor(cfg.artifactStore); fn != nil && !clusterCfg.DisableConsumer {
		asynqOpts = append(asynqOpts, distributed.WithArtifactCodeResolver(fn))
	}
	if fn := artifactStreamResolverFor(cfg.artifactStore); fn != nil && !clusterCfg.DisableConsumer {
		asynqOpts = append(asynqOpts, distributed.WithArtifactStreamResolver(fn))
	}
	if cfg.deadlineExpiredObserver != nil {
		asynqOpts = append(asynqOpts, distributed.WithDeadlineExpiredObserver(cfg.deadlineExpiredObserver))
	}
	if cfg.orphanObserver != nil {
		asynqOpts = append(asynqOpts, distributed.WithOrphanReclaimObserver(cfg.orphanObserver))
	}
	db := clusterCfg.Store
	if db == nil {
		// The common option set is honoured here so a caller can configure the
		// durable store the same way for NewLocal and NewCluster. The explicit
		// field wins when both are present.
		db = cfg.metadataStore
	}
	a, err := distributed.New(clusterCfg.RedisAddr, db, asynqOpts...)
	if err != nil {
		return nil, fmt.Errorf("cluster: %w", err)
	}

	return newFromConfig(cfg, a)
}
