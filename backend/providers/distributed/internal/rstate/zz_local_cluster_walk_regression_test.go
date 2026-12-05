package rstate

// Regression harness for the lease-walk starvation defect, on a real local
// 3-master Redis Cluster. It reuses the starvation harness's seeding and
// monitoring fixtures, but it ASSERTS instead of merely observing:
//
//	Scenario A — no walk-lock, no walk-done marker: every sweep call must
//	  return in under walkRegCallCeiling (the backfill now has a per-call time
//	  budget), the 60k seeded orphans must be gone by the 30s append point,
//	  the 20k appended orphans must be reclaimed within walkRegClearWindow of
//	  the append, calls_completed must keep growing, and walk-done must be
//	  written within the scenario.
//
//	Scenario B — a foreign walk-lock with a 25s TTL: after it expires the
//	  walk must not wedge; the same orphan/append/call-cadence assertions hold
//	  and walk-done must appear before the scenario ends.
//
// On the pre-fix code scenario A's first call never returns (the full backfill
// waits for every master's SCAN cursor to be zero in the same page), so no call
// completes, orphans only drain once, and walk-done is never written.
//
// It is NOT part of the regular suite: XFLOW_SKV_VERIFY != "1" skips before any
// network I/O, so `go test ./...` never reaches a Redis by accident.
//
// Environment (same contract as zz_skv_proxy_verify_test.go):
//
//	XFLOW_SKV_VERIFY=1
//	XFLOW_SKV_VERIFY_MODE=cluster
//	XFLOW_SKV_VERIFY_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
//	XFLOW_SKV_VERIFY_PASSWORD optional
//
// Safety: every key written lives under the private namespace prefix
// xflow:ns:zz-walkreg-<unixnano>-<scenario>:, asserted by skvVerifyGuard;
// cleanup deletes exactly those keys one key per DEL. No FLUSHALL, no KEYS.

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/xbcio/xflow/backend/providers/distributed/internal/redisx"
	"github.com/xbcio/xflow/namespace"
)

const (
	// A sweep call that takes this long did not return; the backfill wedged.
	walkRegCallCeiling = 10 * time.Second
	// Appended orphans must be reclaimed within this after the append.
	walkRegClearWindow = 30 * time.Second
	// Scenario wall-clock. A is long enough for a budgeted backfill round;
	// B adds the 25s foreign-lock TTL before the walk can start.
	walkRegScenarioA = 120 * time.Second
	walkRegScenarioB = 90 * time.Second
)

type walkRegScenario struct {
	name     string
	preLock  time.Duration
	duration time.Duration
}

// TestLocalClusterWalkRegression is the asserted regression. Run:
//
//	XFLOW_SKV_VERIFY=1 XFLOW_SKV_VERIFY_MODE=cluster \
//	XFLOW_SKV_VERIFY_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//	go test ./backend/providers/distributed/internal/rstate/ \
//	  -run TestLocalClusterWalkRegression -count=1 -v -timeout 900s
func TestLocalClusterWalkRegression(t *testing.T) {
	cfg := skvVerifyConfigFromEnv(t)
	if cfg.mode != "cluster" {
		t.Skipf("WALK-REG needs a real multi-master cluster (mode=%q)", cfg.mode)
	}
	rdb := skvVerifyNewClient(t, cfg)
	baseCtx, baseCancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer baseCancel()
	if err := rdb.Ping(baseCtx).Err(); err != nil {
		t.Fatalf("WALK-REG ping: %v", err)
	}

	scenarios := []walkRegScenario{
		{name: "A_backfill_with_budget", duration: walkRegScenarioA},
		{name: "B_after_foreign_lock_ttl25s", preLock: starvationLockTTL, duration: walkRegScenarioB},
	}
	for _, sc := range scenarios {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			walkRegRunScenario(t, baseCtx, rdb, sc)
		})
	}
}

// walkRegRunScenario seeds one private namespace, drives a sweeper-shaped call
// loop plus the monitor, appends a second orphan batch mid-scenario, and then
// asserts the recovery contract.
func walkRegRunScenario(t *testing.T, baseCtx context.Context, rdb redis.UniversalClient, sc walkRegScenario) {
	ns := namespace.Namespace(fmt.Sprintf("zz-walkreg-%d-%s", time.Now().UnixNano(), sc.name))
	guard := skvVerifyGuard{t: t, ns: ns}
	written := &skvVerifyWritten{}
	indexKey := leaseExpiryExecIndexKey(ns)
	lockKey := redisx.WalkLockKey(string(ns), leaseWalkKind)
	doneKey := redisx.WalkDoneKey(string(ns), leaseWalkKind)
	written.keys = append(written.keys, guard.key(indexKey), guard.key(lockKey), guard.key(doneKey))
	t.Cleanup(skvVerifyCleanup(t, rdb, guard, written))

	// Shorten the new per-call backfill budget so the round finishes quickly.
	oldBudget := leaseWalkBackfillBudget
	leaseWalkBackfillBudget = time.Second
	t.Cleanup(func() { leaseWalkBackfillBudget = oldBudget })

	ctx, cancel := context.WithTimeout(baseCtx, sc.duration+3*time.Minute)
	defer cancel()

	store := New(rdb, nil, time.Minute)
	log := &starveLogger{}
	store.SetLogger(log)
	store.ConfigureOwnedNamespaces([]namespace.Namespace{ns})

	seed := localWalkSeedIDs(starvationLiveCount, true)
	if len(seed.ids) != starvationLiveCount {
		t.Fatalf("WALK-REG %s seed produced %d live ids, want %d", sc.name, len(seed.ids), starvationLiveCount)
	}
	futureScore := float64(time.Now().Add(time.Hour).UnixMilli())
	pastScore := float64(time.Now().Add(-time.Hour).UnixMilli())

	seedStart := time.Now()
	starveSeedLive(t, ctx, rdb, ns, guard, written, seed, futureScore)
	starveSeedOrphans(t, ctx, rdb, indexKey, 0, starvationOrphanCount, pastScore)
	t.Logf("WALK-REG %s seeded live=%d (buckets=%v) orphans=%d elapsed=%s",
		sc.name, len(seed.ids), seed.byBucket, starvationOrphanCount, time.Since(seedStart).Round(time.Millisecond))

	if sc.preLock > 0 {
		if err := rdb.Set(ctx, lockKey, starvationForeignOwner, sc.preLock).Err(); err != nil {
			t.Fatalf("WALK-REG %s preset foreign walk-lock: %v", sc.name, err)
		}
		t.Logf("WALK-REG %s preset foreign walk-lock ttl=%s", sc.name, sc.preLock)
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
			t.Errorf("WALK-REG %s ZCARD: %v", sc.name, err)
		}
		nowMs := fmt.Sprintf("%d", time.Now().UnixMilli())
		zcount, err := rdb.ZCount(ctx, indexKey, "-inf", nowMs).Result()
		if err != nil {
			t.Errorf("WALK-REG %s ZCOUNT: %v", sc.name, err)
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
	appendAt := time.Duration(-1)
	preAppendZcount := int64(-1)
	for {
		elapsed := time.Since(sweepStart)
		if elapsed >= sc.duration {
			break
		}
		if !appended && elapsed >= starvationAppendAt {
			appended = true
			appendAt = elapsed
			preAppendZcount, _ = rdb.ZCount(ctx, indexKey, "-inf",
				fmt.Sprintf("%d", time.Now().UnixMilli())).Result()
			starveSeedOrphans(t, ctx, rdb, indexKey, starvationOrphanCount, starvationAppendCount, pastScore)
			sample(elapsed, fmt.Sprintf("after_append (before_append_zcount=%d appended=%d)",
				preAppendZcount, starvationAppendCount))
			continue
		}
		select {
		case <-time.After(starvationSampleEvery):
		case <-ctx.Done():
		}
		sample(time.Since(sweepStart), "")
	}

	callCancel()
	loopCancel()
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(2 * time.Minute):
		t.Errorf("WALK-REG %s sweep goroutine did not stop after teardown", sc.name)
	}
	sample(time.Since(sweepStart), "end")

	prunes, removed, errs := log.snapshot()
	callMu.Lock()
	recorded := append([]starveCall(nil), calls...)
	callMu.Unlock()

	wantInitialClearBy := starvationAppendAt
	var maxElapsed time.Duration
	for _, c := range recorded {
		if c.elapsed > maxElapsed {
			maxElapsed = c.elapsed
		}
		if c.cancelled {
			t.Errorf("WALK-REG %s call=%d never returned before teardown (elapsed=%s)",
				sc.name, c.seq, c.elapsed.Round(time.Millisecond))
			continue
		}
		if c.elapsed >= walkRegCallCeiling {
			t.Errorf("WALK-REG %s call=%d elapsed=%s >= %s: the sweep call blocked",
				sc.name, c.seq, c.elapsed.Round(time.Millisecond), walkRegCallCeiling)
		}
		if c.err != "" {
			t.Errorf("WALK-REG %s call=%d returned error %q", sc.name, c.seq, c.err)
		}
	}

	completedCalls := completed.Load()
	if completedCalls < 10 {
		t.Errorf("WALK-REG %s calls_completed=%d: the sweep loop stalled", sc.name, completedCalls)
	}

	final := samples[len(samples)-1]
	clearedAppendedAt := time.Duration(-1)
	firstDoneAt := time.Duration(-1)
	for _, s := range samples {
		if s.done && firstDoneAt < 0 {
			firstDoneAt = s.at
		}
		if appendAt >= 0 && s.at >= appendAt && s.zcount == 0 && clearedAppendedAt < 0 {
			clearedAppendedAt = s.at
		}
	}
	if preAppendZcount != 0 {
		t.Errorf("WALK-REG %s seeded orphans still %d at the %s append point, want 0",
			sc.name, preAppendZcount, wantInitialClearBy)
	}
	if clearedAppendedAt < 0 || clearedAppendedAt-appendAt > walkRegClearWindow {
		t.Errorf("WALK-REG %s appended orphans not reclaimed within %s of %s (cleared at %s, final zcount=%d)",
			sc.name, walkRegClearWindow, appendAt, clearedAppendedAt, final.zcount)
	}
	if final.zcount != 0 {
		t.Errorf("WALK-REG %s final expired-member count = %d, want 0", sc.name, final.zcount)
	}
	if firstDoneAt < 0 {
		t.Errorf("WALK-REG %s walk-done:leases was never written within %s", sc.name, sc.duration)
	} else if firstDoneAt > sc.duration {
		t.Errorf("WALK-REG %s walk-done:leases appeared at %s, past %s", sc.name, firstDoneAt, sc.duration)
	}

	t.Logf("WALK-REG %s RESULT calls_completed=%d calls_recorded=%d max_call_elapsed=%s "+
		"zcount_pre_append=%d zcount_end=%d zcard_end=%d appended_cleared_at=%s done_at=%s "+
		"prune_lines=%d prune_removed=%d store_errors=%d",
		sc.name, completedCalls, len(recorded), maxElapsed.Round(time.Millisecond),
		preAppendZcount, final.zcount, final.zcard, clearedAppendedAt, firstDoneAt,
		prunes, removed, len(errs))
	for _, e := range errs {
		t.Logf("WALK-REG %s store_error=%q", sc.name, e)
	}
}
