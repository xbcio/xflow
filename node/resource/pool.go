// Package resource provides the default in-process ResourcePool
// implementation shared by DatabaseNode and GRPCNode.
package resource

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

// defaultGRPCConnMaxLifetime bounds how long a pooled gRPC connection may be
// reused. A long-lived connection keeps the IP a DNS name resolved to at dial
// time, so without an upper bound a DNS change (or a policy change that should
// make the peer unreachable) never takes effect. It is a ceiling, not a
// tunable that removes the bound: a non-positive config value falls back here.
const defaultGRPCConnMaxLifetime = 30 * time.Minute

// pooledGRPC remembers when a connection was created so the pool can retire it
// when the configured lifetime elapses.
type pooledGRPC struct {
	conn    *grpc.ClientConn
	created time.Time
}

func (c *pooledGRPC) Close() error { return c.conn.Close() }

// defaultResourcePool is the in-process implementation backing
// NewDefaultResourcePool. SQL handles are keyed by driver|dsn; gRPC
// connections by namespace|host|secureFlag|policyEpoch.
type defaultResourcePool struct {
	cfg types.ResourcePoolConfig

	sqlMu sync.Mutex
	dbs   map[string]*sql.DB

	grpcMu sync.Mutex
	conns  map[string]*pooledGRPC

	closed atomic.Bool
}

// NewDefaultResourcePool builds a process-scope pool. Pass to a backend via
// the backend's WithResourcePool option (memory or distributed).
func NewDefaultResourcePool(cfg types.ResourcePoolConfig) types.ResourcePool {
	cfg = normalizeConfig(cfg)
	return &defaultResourcePool{
		cfg:   cfg,
		dbs:   make(map[string]*sql.DB),
		conns: make(map[string]*pooledGRPC),
	}
}

func normalizeConfig(cfg types.ResourcePoolConfig) types.ResourcePoolConfig {
	if cfg.SQL.MaxOpenConns <= 0 {
		cfg.SQL.MaxOpenConns = 25
	}
	if cfg.SQL.MaxIdleConns <= 0 {
		cfg.SQL.MaxIdleConns = 5
	}
	if cfg.SQL.ConnMaxLifetime <= 0 {
		cfg.SQL.ConnMaxLifetime = 30 * time.Minute
	}
	if cfg.GRPC.KeepaliveTime <= 0 {
		cfg.GRPC.KeepaliveTime = 30 * time.Second
	}
	if cfg.GRPC.KeepaliveTimeout <= 0 {
		cfg.GRPC.KeepaliveTimeout = 10 * time.Second
	}
	return cfg
}

func (p *defaultResourcePool) SQL(_ context.Context, driver, dsn string) (*sql.DB, error) {
	key := driver + "|" + dsn
	p.sqlMu.Lock()
	defer p.sqlMu.Unlock()
	if p.closed.Load() {
		return nil, errPoolClosed
	}
	if db, ok := p.dbs[key]; ok {
		return db, nil
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(p.cfg.SQL.MaxOpenConns)
	db.SetMaxIdleConns(p.cfg.SQL.MaxIdleConns)
	db.SetConnMaxLifetime(p.cfg.SQL.ConnMaxLifetime)
	p.dbs[key] = db
	return db, nil
}

func (p *defaultResourcePool) GRPC(ctx context.Context, host string, secure bool, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	// Isolation and policy identity are part of the key:
	//   - namespace: two tenants dialing the same host must not share a
	//     connection (and therefore credentials/metadata state);
	//   - policy epoch: a connection dialed under a permissive policy must not
	//     be reused after AgentSafe or an explicit DialPolicy tightens it.
	ns := namespace.Default
	if ctx != nil {
		ns = namespace.FromContext(ctx)
	}
	key := string(ns) + "|" + host + "|" + boolFlag(secure) + "|" + strconv.FormatUint(netguard.PolicyEpoch(), 10)
	p.grpcMu.Lock()
	defer p.grpcMu.Unlock()
	if p.closed.Load() {
		return nil, errPoolClosed
	}
	if !secure && !netguard.PlaintextGRPCAllowed(host) {
		return nil, fmt.Errorf("node: plaintext gRPC is disabled by the AgentSafe policy for %s", host)
	}
	lifetime := p.cfg.GRPC.ConnMaxLifetime
	if lifetime <= 0 {
		lifetime = defaultGRPCConnMaxLifetime
	}
	if entry, ok := p.conns[key]; ok {
		if time.Since(entry.created) < lifetime {
			return entry.conn, nil
		}
		// Expired: drop it and dial fresh so a DNS/IP change takes effect.
		delete(p.conns, key)
		_ = entry.conn.Close()
	}
	dialOpts := append([]grpc.DialOption{}, opts...)
	dialOpts = append(dialOpts, grpc.WithKeepaliveParams(keepalive.ClientParameters{
		Time:                p.cfg.GRPC.KeepaliveTime,
		Timeout:             p.cfg.GRPC.KeepaliveTimeout,
		PermitWithoutStream: true,
	}))
	// Install the guard inside the pool, after the caller's options, so a
	// caller cannot (accidentally or otherwise) replace the validated dialer
	// with an unguarded one.
	if policy, ok := netguard.CurrentDialPolicy(); ok {
		dialOpts = append(dialOpts, grpc.WithContextDialer(netguard.SafeGRPCDialer(policy)))
	}
	conn, err := grpc.NewClient(host, dialOpts...)
	if err != nil {
		return nil, err
	}
	p.conns[key] = &pooledGRPC{conn: conn, created: time.Now()}
	return conn, nil
}

// closer is the close contract shared by *sql.DB and *grpc.ClientConn.
type closer interface {
	Close() error
}

// Close shuts down every cached resource. Subsequent SQL/GRPC calls return
// errPoolClosed. Idempotent. ctx bounds the wait for in-flight close
// goroutines; on timeout the close continues in the background. Every close
// error is joined (not discarded) so the backend observes DB/gRPC shutdown
// failures instead of silently dropping them.
func (p *defaultResourcePool) Close(ctx context.Context) error {
	if p.closed.Load() {
		return nil
	}
	p.sqlMu.Lock()
	dbs := p.dbs
	p.dbs = nil
	p.closed.Store(true)
	p.sqlMu.Unlock()

	// Note: ctx timeout is only checked after acquiring grpcMu below. In
	// practice grpc.NewClient is non-blocking, so GRPC holds grpcMu briefly;
	// this is a theoretical constraint, not a practical one.
	p.grpcMu.Lock()
	conns := p.conns
	p.conns = nil
	p.grpcMu.Unlock()

	errCh := make(chan error, 2)
	go func() { errCh <- closeAll(dbs) }()
	go func() { errCh <- closeAll(conns) }()

	var errs []error
	for i := 0; i < 2; i++ {
		select {
		case e := <-errCh:
			if e != nil {
				errs = append(errs, e)
			}
		case <-ctx.Done():
			return errors.Join(append(errs, ctx.Err())...)
		}
	}
	return errors.Join(errs...)
}

// closeAll closes every cached resource of one kind, joining all errors so a
// caller sees every failure rather than only the first. Every resource is
// closed regardless of individual failures so a partial close still releases
// the whole set.
func closeAll[K comparable, V closer](items map[K]V) error {
	var errs []error
	for _, c := range items {
		if err := c.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func boolFlag(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

// errPoolClosed is returned when SQL/GRPC are called after Close.
var errPoolClosed = poolClosedErr{}

type poolClosedErr struct{}

func (poolClosedErr) Error() string { return "node: resource pool is closed" }
