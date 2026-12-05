package rstate

// Local-cluster harness for the lease-sweep starvation question. It answers,
// with numbers:
//
//	When walkLeaseExpiryKeys cannot return (a full backfill on an uneven
//	3-master cluster never sees every master's SCAN cursor back at zero at the
//	same moment), does the prune that runs before it in the SAME
//	ListExpiredLeases call get starved — i.e. the sweeper, which calls
//	ListExpiredLeases serially, stops pruning until the walk returns? And once
//	the walk is throttled (walk-done present) or does not hold the walk lock,
//	does the prune run on every call?
//
// Three scenarios, each in its own private namespace:
//
//	A — no walk-lock, no walk-done: the first call prunes once, then the walk
//	    blocks; later calls never start, so the prune stops. A second batch of
//	    orphans appended mid-scenario is never reclaimed.
//	B — a walk-lock held by a foreign owner with a 25s TTL, no walk-done: while
//	    the foreign lock lives, every call returns fast and prunes; after it
//	    expires the first call that acquires the lock enters A's blocked shape
//	    and the prune stops.
//	C — walk-done present (throttled walk): every call returns fast and the
//	    prune keeps running.
//
// It is NOT part of the regular suite: XFLOW_SKV_VERIFY != "1" skips before any
// network I/O, so `go test ./...` never reaches a Redis by accident.
//
// Environment (same contract as zz_skv_proxy_verify_test.go):
//
//	XFLOW_SKV_VERIFY=1
//	XFLOW_SKV_VERIFY_MODE    "cluster" (all addrs) or "single" (addrs[0])
//	XFLOW_SKV_VERIFY_ADDRS   comma-separated host:port list
//	XFLOW_SKV_VERIFY_PASSWORD optional
//
// Safety: every key written lives under the private namespace prefix
// xflow:ns:zz-starve-<unixnano>-<scenario>:, asserted by skvVerifyGuard;
// cleanup deletes exactly those keys, one key per DEL. No FLUSHALL, no KEYS.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/xbcio/xflow/backend/providers/distributed/internal/redisx"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

const (
	// Live executions seeded as real per-execution lease ZSETs, so the walk has
	// a keyspace to scan. Their members are scored in the future: not orphans
	// (the lease ZSET exists) and not due (the sweep's read window ends at now).
	starvationLiveCount = 30000
	// Orphan index members whose per-execution lease ZSET never existed.
	starvationOrphanCount = 60000
	// Orphans appended mid-scenario, to test whether they get reclaimed.
	starvationAppendCount = 20000

	// One sweeper call per second, measured from the previous call's return.
	starvationCallInterval = time.Second
	// One monitoring sample every two seconds.
	starvationSampleEvery = 2 * time.Second
	// Scenario wall-clock. Long enough for the walk to stay blocked and for
	// appended orphans to be (or not be) reclaimed.
	starvationDuration = 75 * time.Second
	// Append the second orphan batch at this offset into the scenario.
	starvationAppendAt = 30 * time.Second
	// TTL of the foreign walk-lock in scenario B, mirroring redisx.WalkLockTTL
	// shortened to fit the scenario.
	starvationLockTTL = 25 * time.Second

	starvationForeignOwner = "zz-starve-foreign-walk-owner"

	// The prune's success log line in state_lease_index.go.
	starvationPruneLogMsg = "lease index prune removed orphan members"
)

// starveLogger records the lease-index prune log lines the store emits: the
// success line ("lease index prune removed orphan members", Info) and any
// failure line (Error). Everything else is dropped.
type starveLogger struct {
	mu      sync.Mutex
	prunes  int
	removed int
	errors  []string
}

func (l *starveLogger) Info(msg string, args ...any) {
	if !strings.HasPrefix(msg, starvationPruneLogMsg) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.prunes++
	l.removed += starveRemovedFromArgs(args)
}

func (l *starveLogger) Error(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.errors) < 16 {
		l.errors = append(l.errors, fmt.Sprintf("%s %v", msg, args))
	}
}

func (l *starveLogger) Debug(string, ...any)  {}
func (l *starveLogger) Debugf(string, ...any) {}
func (l *starveLogger) Warn(string, ...any)   {}
func (l *starveLogger) Warnf(string, ...any)  {}
func (l *starveLogger) Panic(string, ...any)  {}
func (l *starveLogger) Panicf(string, ...any) {}
func (l *starveLogger) Infof(string, ...any)  {}
func (l *starveLogger) Errorf(string, ...any) {}

func (l *starveLogger) snapshot() (prunes, removed int, errors []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.prunes, l.removed, append([]string(nil), l.errors...)
}

// starveRemovedFromArgs pulls the "removed" field out of the structured fields
// the prune logs (namespace, rounds, checked, orphans, removed, ...).
func starveRemovedFromArgs(args []any) int {
	for i := 0; i+1 < len(args); i += 2 {
		if fmt.Sprint(args[i]) != "removed" {
			continue
		}
		switch v := args[i+1].(type) {
		case int:
			return v
		case int64:
			return int(v)
		case float64:
			return int(v)
		}
	}
	return 0
}

// starveScenario is one of the three experiments.
type starveScenario struct {
	name    string
	preLock time.Duration // >0: preset a foreign-owned walk-lock with this TTL
	preDone bool          // preset a walk-done marker (throttled walk branch)
}

// starveSample is one monitoring observation.
type starveSample struct {
	at      time.Duration
	zcard   int64
	zcount  int64
	calls   int64
	prunes  int
	removed int
	lock    string // "absent" | "foreign" | "own"
	done    bool
	note    string
}

// starveCall is one ListExpiredLeases call the sweeper goroutine made.
type starveCall struct {
	seq       int
	elapsed   time.Duration
	err       string
	cancelled bool
}

// TestLocalClusterStarvation is the experiment. Run:
//
//	XFLOW_SKV_VERIFY=1 XFLOW_SKV_VERIFY_MODE=cluster \
//	XFLOW_SKV_VERIFY_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//	go test ./backend/providers/distributed/internal/rstate/ \
//	  -run TestLocalClusterStarvation -count=1 -v -timeout 900s
func TestLocalClusterStarvation(t *testing.T) {
	cfg := skvVerifyConfigFromEnv(t)
	rdb := skvVerifyNewClient(t, cfg)
	baseCtx, baseCancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer baseCancel()
	if err := rdb.Ping(baseCtx).Err(); err != nil {
		t.Fatalf("STARVE ping (mode=%q): %v", cfg.mode, err)
	}
	if cfg.mode == "cluster" {
		// Self-check the local CRC16 against the server's own key-slot command;
		// the 60/30/10 seed distribution (uneven keyspace) is load-bearing.
		for i := 0; i < 5; i++ {
			id := types.ExecutionID(fmt.Sprintf("zzstarve-%06d", i))
			key := leaseExpiryZSetKey(namespace.Namespace("seed"), id)
			want, err := rdb.ClusterKeySlot(baseCtx, key).Result()
			if err != nil {
				t.Fatalf("STARVE ClusterKeySlot: %v", err)
			}
			if got := localWalkSlot(key); int(want) != got {
				t.Fatalf("STARVE crc16 self-check: key=%q server_slot=%d local_slot=%d", key, want, got)
			}
		}
		t.Logf("STARVE crc16 self-check OK against server CLUSTER KEYSLOT")
	}

	scenarios := []starveScenario{
		{name: "A_no_walk_lock_expect_starvation"},
		{name: "B_stale_leader_walk_lock_ttl25s", preLock: starvationLockTTL},
		{name: "C_walk_done_throttled_control", preDone: true},
	}
	for _, sc := range scenarios {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			starveRunScenario(t, baseCtx, rdb, cfg.mode, sc)
		})
	}
}

// starveRunScenario seeds one private namespace, runs the sweeper-like call
// loop and the monitor loop, and logs the measured curve.
func starveRunScenario(t *testing.T, baseCtx context.Context, rdb redis.UniversalClient, mode string, sc starveScenario) {
	ns := namespace.Namespace(fmt.Sprintf("zz-starve-%d-%s", time.Now().UnixNano(), sc.name))
	guard := skvVerifyGuard{t: t, ns: ns}
	written := &skvVerifyWritten{}
	indexKey := leaseExpiryExecIndexKey(ns)
	lockKey := redisx.WalkLockKey(string(ns), leaseWalkKind)
	doneKey := redisx.WalkDoneKey(string(ns), leaseWalkKind)
	written.keys = append(written.keys, guard.key(indexKey), guard.key(lockKey), guard.key(doneKey))
	t.Cleanup(skvVerifyCleanup(t, rdb, guard, written))

	ctx, cancel := context.WithTimeout(baseCtx, starvationDuration+3*time.Minute)
	defer cancel()

	store := New(rdb, nil, time.Minute)
	log := &starveLogger{}
	store.SetLogger(log)
	// Scope every sweep to this scenario's namespace only; without this the
	// sweeper would read the (shared) default namespace and its registry.
	store.ConfigureOwnedNamespaces([]namespace.Namespace{ns})

	cluster := mode == "cluster"
	seed := localWalkSeedIDs(starvationLiveCount, cluster)
	if len(seed.ids) != starvationLiveCount {
		t.Fatalf("STARVE %s seed produced %d live ids, want %d", sc.name, len(seed.ids), starvationLiveCount)
	}
	futureScore := float64(time.Now().Add(time.Hour).UnixMilli())
	pastScore := float64(time.Now().Add(-time.Hour).UnixMilli())

	seedStart := time.Now()
	starveSeedLive(t, ctx, rdb, ns, guard, written, seed, futureScore)
	starveSeedOrphans(t, ctx, rdb, indexKey, 0, starvationOrphanCount, pastScore)
	t.Logf("STARVE %s seeded live=%d (buckets=%v) orphans=%d elapsed=%s",
		sc.name, len(seed.ids), seed.byBucket, starvationOrphanCount, time.Since(seedStart).Round(time.Millisecond))

	switch {
	case sc.preLock > 0:
		if err := rdb.Set(ctx, lockKey, starvationForeignOwner, sc.preLock).Err(); err != nil {
			t.Fatalf("STARVE %s preset foreign walk-lock: %v", sc.name, err)
		}
		t.Logf("STARVE %s preset foreign walk-lock ttl=%s", sc.name, sc.preLock)
	case sc.preDone:
		if err := rdb.Set(ctx, doneKey, "1", 2*time.Hour).Err(); err != nil {
			t.Fatalf("STARVE %s preset walk-done: %v", sc.name, err)
		}
		t.Logf("STARVE %s preset walk-done", sc.name)
	}

	var (
		callMu    sync.Mutex
		calls     []starveCall
		completed atomic.Int64
		samples   []starveSample
		wg        sync.WaitGroup
	)

	sample := func(at time.Duration, note string) {
		zcard, err := rdb.ZCard(ctx, indexKey).Result()
		if err != nil {
			t.Errorf("STARVE %s ZCARD: %v", sc.name, err)
		}
		nowMs := fmt.Sprintf("%d", time.Now().UnixMilli())
		zcount, err := rdb.ZCount(ctx, indexKey, "-inf", nowMs).Result()
		if err != nil {
			t.Errorf("STARVE %s ZCOUNT: %v", sc.name, err)
		}
		prunes, removed, _ := log.snapshot()
		samples = append(samples, starveSample{
			at: at, zcard: zcard, zcount: zcount,
			calls: completed.Load(), prunes: prunes, removed: removed,
			lock: starveLockState(t, ctx, rdb, lockKey),
			done: starveExists(t, ctx, rdb, doneKey),
			note: note,
		})
	}

	sweepStart := time.Now()
	sample(0, "start")

	loopCtx, loopCancel := context.WithCancel(ctx)
	defer loopCancel()
	callCtx, callCancel := context.WithCancel(ctx)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for seq := 1; ; seq++ {
			select {
			case <-loopCtx.Done():
				return
			default:
			}
			started := time.Now()
			_, err := store.ListExpiredLeases(callCtx, time.Now())
			elapsed := time.Since(started)
			cancelled := callCtx.Err() != nil
			rec := starveCall{seq: seq, elapsed: elapsed, cancelled: cancelled}
			if err != nil {
				rec.err = err.Error()
			}
			callMu.Lock()
			calls = append(calls, rec)
			callMu.Unlock()
			if cancelled {
				return
			}
			completed.Add(1)
			select {
			case <-time.After(starvationCallInterval):
			case <-loopCtx.Done():
				return
			}
		}
	}()

	appended := false
	appendBeforeZcard, appendBeforeZcount := int64(-1), int64(-1)
	appendAfterZcount := int64(-1)
	for {
		elapsed := time.Since(sweepStart)
		if elapsed >= starvationDuration {
			break
		}
		if !appended && elapsed >= starvationAppendAt {
			appended = true
			appendBeforeZcard, _ = rdb.ZCard(ctx, indexKey).Result()
			appendBeforeZcount, _ = rdb.ZCount(ctx, indexKey, "-inf",
				fmt.Sprintf("%d", time.Now().UnixMilli())).Result()
			starveSeedOrphans(t, ctx, rdb, indexKey, starvationOrphanCount, starvationAppendCount, pastScore)
			appendAfterZcount, _ = rdb.ZCount(ctx, indexKey, "-inf",
				fmt.Sprintf("%d", time.Now().UnixMilli())).Result()
			sample(elapsed, fmt.Sprintf("after_append before_zcard=%d before_zcount=%d appended=%d",
				appendBeforeZcard, appendBeforeZcount, starvationAppendCount))
			continue
		}
		select {
		case <-time.After(starvationSampleEvery):
		case <-ctx.Done():
		}
		sample(time.Since(sweepStart), "")
	}

	// Teardown: cancel the in-flight call (if the walk is blocked) so the
	// goroutine does not leak, then wait for it.
	callCancel()
	loopCancel()
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(2 * time.Minute):
		t.Errorf("STARVE %s sweep goroutine did not stop after teardown", sc.name)
	}
	sample(time.Since(sweepStart), "end")

	prunes, removed, errs := log.snapshot()
	callMu.Lock()
	recorded := append([]starveCall(nil), calls...)
	callMu.Unlock()

	var blocked time.Duration
	startedCalls := len(recorded)
	for _, c := range recorded {
		status := "returned"
		if c.cancelled {
			status = "BLOCKED (returned only at teardown)"
			if c.elapsed > blocked {
				blocked = c.elapsed
			}
		}
		t.Logf("STARVE %s call=%d elapsed=%s status=%s err=%q",
			sc.name, c.seq, c.elapsed.Round(time.Millisecond), status, c.err)
	}
	for _, s := range samples {
		t.Logf("STARVE %s sample t=+%s zcard=%d zcount_expired=%d calls_completed=%d prune_lines=%d prune_removed=%d walk_lock=%s walk_done=%t %s",
			sc.name, s.at.Round(time.Second), s.zcard, s.zcount, s.calls, s.prunes, s.removed, s.lock, s.done, s.note)
	}
	final := samples[len(samples)-1]
	clearedAppended := appendAfterZcount >= 0 && final.zcount <= appendBeforeZcount
	t.Logf("STARVE %s RESULT calls_started=%d calls_completed=%d blocked_elapsed=%s "+
		"zcount_start=%d zcount_after_append=%d zcount_end=%d zcard_start=%d zcard_end=%d "+
		"prune_lines=%d prune_removed=%d append_cleared=%t store_errors=%d",
		sc.name, startedCalls, completed.Load(), blocked.Round(time.Millisecond),
		samples[0].zcount, appendAfterZcount, final.zcount,
		samples[0].zcard, final.zcard,
		prunes, removed, clearedAppended, len(errs))
	for _, e := range errs {
		t.Logf("STARVE %s store_error=%q", sc.name, e)
	}
}

// starveSeedLive writes one lease ZSET per id, scored in the future so the
// members are neither orphans nor due. It deliberately does NOT write the
// lease index: the walk must discover these by SCAN, as under test.
func starveSeedLive(t *testing.T, ctx context.Context, rdb redis.UniversalClient, ns namespace.Namespace, guard skvVerifyGuard, written *skvVerifyWritten, seed localWalkSeed, score float64) {
	t.Helper()
	const batch = 500
	for start := 0; start < len(seed.ids); start += batch {
		end := min(start+batch, len(seed.ids))
		pipe := rdb.Pipeline()
		for _, id := range seed.ids[start:end] {
			key := leaseExpiryZSetKey(ns, id)
			written.keys = append(written.keys, guard.key(key))
			pipe.ZAdd(ctx, key, redis.Z{Score: score, Member: leaseExpiryMember(id, "run")})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatalf("STARVE seed live leases [%d:%d]: %v", start, end, err)
		}
	}
}

// starveSeedOrphans ZADDs n orphan members to the lease index, scored in the
// past so they are inside the prune's read window. Their per-execution lease
// keys never exist, so every one is a pure orphan.
func starveSeedOrphans(t *testing.T, ctx context.Context, rdb redis.UniversalClient, indexKey string, first, n int, score float64) {
	t.Helper()
	const batch = 2000
	for start := first; start < first+n; start += batch {
		end := min(start+batch, first+n)
		members := make([]redis.Z, 0, end-start)
		for i := start; i < end; i++ {
			members = append(members, redis.Z{
				Score:  score,
				Member: fmt.Sprintf("zzstarve-orphan-%06d", i),
			})
		}
		if err := rdb.ZAdd(ctx, indexKey, members...).Err(); err != nil {
			t.Fatalf("STARVE seed orphan index members [%d:%d]: %v", start, end, err)
		}
	}
}

func starveExists(t *testing.T, ctx context.Context, rdb redis.UniversalClient, key string) bool {
	t.Helper()
	n, err := rdb.Exists(ctx, key).Result()
	if err != nil {
		t.Errorf("STARVE EXISTS %q: %v", key, err)
		return false
	}
	return n > 0
}

func starveLockState(t *testing.T, ctx context.Context, rdb redis.UniversalClient, key string) string {
	t.Helper()
	val, err := rdb.Get(ctx, key).Result()
	if err == redis.Nil {
		return "absent"
	}
	if err != nil {
		t.Errorf("STARVE GET %q: %v", key, err)
		return "error"
	}
	if val == starvationForeignOwner {
		return "foreign"
	}
	return "own"
}
