package rstate

// Local-cluster harness for the lease-expiry safety-net walk
// (walkLeaseExpiryKeys). The question it answers, with numbers:
//
//	On a 3-master Redis Cluster, can one full backfill round finish (i.e. can
//	it write the walk-done:leases marker), and at what call count / elapsed
//	time? A single-node Redis is run through the same flow as the baseline.
//
// It is NOT part of the regular suite: XFLOW_SKV_VERIFY != "1" skips before
// any network I/O, so `go test ./...` never reaches a Redis by accident.
//
// Environment (same contract as zz_skv_proxy_verify_test.go):
//
//	XFLOW_SKV_VERIFY=1
//	XFLOW_SKV_VERIFY_MODE    "cluster" (all addrs) or "single" (addrs[0])
//	XFLOW_SKV_VERIFY_ADDRS   comma-separated host:port list
//	XFLOW_SKV_VERIFY_PASSWORD optional
//
// Safety: every key written lives under the private namespace prefix
// xflow:ns:zzwalk-<unixnano>:, asserted by skvVerifyGuard; cleanup deletes
// exactly those keys one key per DEL. No FLUSHALL, no KEYS.

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/xbcio/xflow/backend/providers/distributed/internal/redisx"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

const (
	localWalkScaleSmall = 3000
	localWalkScaleLarge = 30000

	// Per-call cap: a backfill call on !backfilled runs an unbounded page loop,
	// so a call that cannot finish would otherwise never return.
	localWalkPerCallTimeout = 20 * time.Second
	// Overall cap across all calls for one scale.
	localWalkTotalBudget = 120 * time.Second
	// Hard call cap.
	localWalkMaxCalls = 200

	// Pure-SCAN diagnostic: how many single-page iterations to observe before
	// declaring the scan cursor sequences non-aligning.
	localWalkDiagIterations = 5000
	localWalkDiagBudget     = 60 * time.Second
)

// localWalkSlotsPerThird assumes the local cluster splits the 16384 slots into
// three contiguous, equal thirds, one per master (true for the environment this
// harness targets: 0-5460 / 5461-10922 / 10923-16383). It is used only to seed
// an intentionally uneven key distribution.
func localWalkBucket(slot int) int {
	if slot < 5461 {
		return 0
	}
	if slot < 10923 {
		return 1
	}
	return 2
}

// crc16tab is the CCITT table Redis Cluster uses (identical to go-redis
// internal/hashtag). Local to the test so the seeding can pick slots without
// one round trip per candidate id.
var crc16tab = [256]uint16{
	0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50a5, 0x60c6, 0x70e7,
	0x8108, 0x9129, 0xa14a, 0xb16b, 0xc18c, 0xd1ad, 0xe1ce, 0xf1ef,
	0x1231, 0x0210, 0x3273, 0x2252, 0x52b5, 0x4294, 0x72f7, 0x62d6,
	0x9339, 0x8318, 0xb37b, 0xa35a, 0xd3bd, 0xc39c, 0xf3ff, 0xe3de,
	0x2462, 0x3443, 0x0420, 0x1401, 0x64e6, 0x74c7, 0x44a4, 0x5485,
	0xa56a, 0xb54b, 0x8528, 0x9509, 0xe5ee, 0xf5cf, 0xc5ac, 0xd58d,
	0x3653, 0x2672, 0x1611, 0x0630, 0x76d7, 0x66f6, 0x5695, 0x46b4,
	0xb75b, 0xa77a, 0x9719, 0x8738, 0xf7df, 0xe7fe, 0xd79d, 0xc7bc,
	0x48c4, 0x58e5, 0x6886, 0x78a7, 0x0840, 0x1861, 0x2802, 0x3823,
	0xc9cc, 0xd9ed, 0xe98e, 0xf9af, 0x8948, 0x9969, 0xa90a, 0xb92b,
	0x5af5, 0x4ad4, 0x7ab7, 0x6a96, 0x1a71, 0x0a50, 0x3a33, 0x2a12,
	0xdbfd, 0xcbdc, 0xfbbf, 0xeb9e, 0x9b79, 0x8b58, 0xbb3b, 0xab1a,
	0x6ca6, 0x7c87, 0x4ce4, 0x5cc5, 0x2c22, 0x3c03, 0x0c60, 0x1c41,
	0xedae, 0xfd8f, 0xcdec, 0xddcd, 0xad2a, 0xbd0b, 0x8d68, 0x9d49,
	0x7e97, 0x6eb6, 0x5ed5, 0x4ef4, 0x3e13, 0x2e32, 0x1e51, 0x0e70,
	0xff9f, 0xefbe, 0xdfdd, 0xcffc, 0xbf1b, 0xaf3a, 0x9f59, 0x8f78,
	0x9188, 0x81a9, 0xb1ca, 0xa1eb, 0xd10c, 0xc12d, 0xf14e, 0xe16f,
	0x1080, 0x00a1, 0x30c2, 0x20e3, 0x5004, 0x4025, 0x7046, 0x6067,
	0x83b9, 0x9398, 0xa3fb, 0xb3da, 0xc33d, 0xd31c, 0xe37f, 0xf35e,
	0x02b1, 0x1290, 0x22f3, 0x32d2, 0x4235, 0x5214, 0x6277, 0x7256,
	0xb5ea, 0xa5cb, 0x95a8, 0x8589, 0xf56e, 0xe54f, 0xd52c, 0xc50d,
	0x34e2, 0x24c3, 0x14a0, 0x0481, 0x7466, 0x6447, 0x5424, 0x4405,
	0xa7db, 0xb7fa, 0x8799, 0x97b8, 0xe75f, 0xf77e, 0xc71d, 0xd73c,
	0x26d3, 0x36f2, 0x0691, 0x16b0, 0x6657, 0x7676, 0x4615, 0x5634,
	0xd94c, 0xc96d, 0xf90e, 0xe92f, 0x99c8, 0x89e9, 0xb98a, 0xa9ab,
	0x5844, 0x4865, 0x7806, 0x6827, 0x18c0, 0x08e1, 0x3882, 0x28a3,
	0xcb7d, 0xdb5c, 0xeb3f, 0xfb1e, 0x8bf9, 0x9bd8, 0xabbb, 0xbb9a,
	0x4a75, 0x5a54, 0x6a37, 0x7a16, 0x0af1, 0x1ad0, 0x2ab3, 0x3a92,
	0xfd2e, 0xed0f, 0xdd6c, 0xcd4d, 0xbdaa, 0xad8b, 0x9de8, 0x8dc9,
	0x7c26, 0x6c07, 0x5c64, 0x4c45, 0x3ca2, 0x2c83, 0x1ce0, 0x0cc1,
	0xef1f, 0xff3e, 0xcf5d, 0xdf7c, 0xaf9b, 0xbfba, 0x8fd9, 0x9ff8,
	0x6e17, 0x7e36, 0x4e55, 0x5e74, 0x2e93, 0x3eb2, 0x0ed1, 0x1ef0,
}

func localWalkCRC16(key string) uint16 {
	var crc uint16
	for i := 0; i < len(key); i++ {
		crc = (crc << 8) ^ crc16tab[(byte(crc>>8)^key[i])&0x00ff]
	}
	return crc
}

// localWalkSlot returns the cluster slot of a key, honouring the {...} hash tag
// exactly as Redis does.
func localWalkSlot(key string) int {
	hashed := key
	if s := strings.IndexByte(key, '{'); s > -1 {
		if e := strings.IndexByte(key[s+1:], '}'); e > 0 {
			hashed = key[s+1 : s+e+1]
		}
	}
	return int(localWalkCRC16(hashed)) % 16384
}

type localWalkSeed struct {
	ids      []types.ExecutionID
	byBucket [3]int
}

// localWalkSeedIDs produces exactly total ids. Cluster mode fills slot thirds
// in a 60/30/10 split so the three masters carry deliberately unequal key
// counts; single mode just takes the first total ids.
func localWalkSeedIDs(total int, cluster bool) localWalkSeed {
	seed := localWalkSeed{ids: make([]types.ExecutionID, 0, total)}
	if !cluster {
		for i := 0; i < total; i++ {
			seed.ids = append(seed.ids, types.ExecutionID(fmt.Sprintf("zzwalk-%06d", i)))
		}
		seed.byBucket[0] = total
		return seed
	}

	quotas := [3]int{
		(total*60 + 50) / 100,
		(total*30 + 50) / 100,
		0,
	}
	quotas[2] = total - quotas[0] - quotas[1]
	filled := [3]int{}
	for i := 0; len(seed.ids) < total && i < total*10; i++ {
		id := types.ExecutionID(fmt.Sprintf("zzwalk-%06d", i))
		key := "xflow:ns:seed:exec:{" + string(id) + "}:leases"
		b := localWalkBucket(localWalkSlot(key))
		if filled[b] >= quotas[b] {
			continue
		}
		filled[b]++
		seed.ids = append(seed.ids, id)
	}
	seed.byBucket = filled
	return seed
}

// localWalkSeedLeases writes one ZSET per id under the private namespace. It
// deliberately does NOT write the lease-index: the walk must discover the keys
// by scanning, which is the behaviour under test.
func localWalkSeedLeases(t *testing.T, ctx context.Context, rdb redis.UniversalClient, ns namespace.Namespace, guard skvVerifyGuard, written *skvVerifyWritten, seed localWalkSeed) {
	t.Helper()
	const batch = 500
	score := float64(time.Now().UTC().UnixMilli())
	for start := 0; start < len(seed.ids); start += batch {
		end := start + batch
		if end > len(seed.ids) {
			end = len(seed.ids)
		}
		pipe := rdb.Pipeline()
		for _, id := range seed.ids[start:end] {
			key := leaseExpiryZSetKey(ns, id)
			written.keys = append(written.keys, guard.key(key))
			pipe.ZAdd(ctx, key, redis.Z{Score: score, Member: leaseExpiryMember(id, "run")})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatalf("LOCAL-WALK seed [%d:%d]: %v", start, end, err)
		}
	}
}

// localWalkDBSize reports the key count on each master (or the single node).
func localWalkDBSize(t *testing.T, ctx context.Context, rdb redis.UniversalClient) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	if cluster, ok := rdb.(*redis.ClusterClient); ok {
		err := cluster.ForEachMaster(ctx, func(ctx context.Context, c *redis.Client) error {
			n, err := c.DBSize(ctx).Result()
			if err != nil {
				return err
			}
			out[c.NodeAddress()] = n
			return nil
		})
		if err != nil {
			t.Fatalf("LOCAL-WALK dbsize per master: %v", err)
		}
		return out
	}
	n, err := rdb.DBSize(ctx).Result()
	if err != nil {
		t.Fatalf("LOCAL-WALK dbsize: %v", err)
	}
	out["single"] = n
	return out
}

func localWalkParseScanCalls(info string) int64 {
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "cmdstat_scan:calls=") {
			continue
		}
		rest := strings.TrimPrefix(line, "cmdstat_scan:calls=")
		v := strings.SplitN(rest, ",", 2)[0]
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	}
	return 0
}

// localWalkScanCalls returns the cumulative SCAN call count per master.
func localWalkScanCalls(t *testing.T, ctx context.Context, rdb redis.UniversalClient) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	if cluster, ok := rdb.(*redis.ClusterClient); ok {
		err := cluster.ForEachMaster(ctx, func(ctx context.Context, c *redis.Client) error {
			info, err := c.Info(ctx, "commandstats").Result()
			if err != nil {
				return err
			}
			out[c.NodeAddress()] = localWalkParseScanCalls(info)
			return nil
		})
		if err != nil {
			t.Fatalf("LOCAL-WALK commandstats per master: %v", err)
		}
		return out
	}
	info, err := rdb.Info(ctx, "commandstats").Result()
	if err != nil {
		t.Fatalf("LOCAL-WALK commandstats: %v", err)
	}
	out["single"] = localWalkParseScanCalls(info)
	return out
}

func localWalkScanDelta(before, after map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(after))
	for id, a := range after {
		out[id] = a - before[id]
	}
	return out
}

// localWalkSnapshot reads the walk state without advancing it. Safe only after
// a call has returned (the function holds leaseWalkMu for its whole duration).
func localWalkSnapshot(store *Store, ns namespace.Namespace) (redisx.Cursors, bool, bool) {
	store.leaseWalkMu.Lock()
	defer store.leaseWalkMu.Unlock()
	st := store.leaseWalks[ns]
	if st == nil {
		return nil, false, false
	}
	clone := make(redisx.Cursors, len(st.cursors))
	for k, v := range st.cursors {
		clone[k] = v
	}
	return clone, st.backfilled, true
}

// localWalkTraceScan runs the exact ScanPage/cursorsAtStart pair the walk uses,
// without any re-arm work, and reports when (if ever) all cursors return to
// zero. This isolates the cursor-alignment question from the re-arm cost.
func localWalkTraceScan(t *testing.T, ctx context.Context, rdb redis.UniversalClient, ns namespace.Namespace) (allZeroAt int, periods map[string]int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, localWalkDiagBudget)
	defer cancel()

	cursors := redisx.Cursors{}
	periods = make(map[string]int)
	allZeroAt = -1
	pattern := execScanPattern(ns, "leases")
	var matched int
	for it := 1; it <= localWalkDiagIterations; it++ {
		keys, next, err := redisx.ScanPage(ctx, rdb, cursors, pattern, redisx.WalkScanCount)
		if err != nil {
			t.Fatalf("LOCAL-WALK scan trace iteration %d: %v", it, err)
		}
		matched += len(keys)
		cursors = next
		for id, v := range next {
			if v == 0 {
				if _, seen := periods[id]; !seen {
					periods[id] = it
				}
			}
		}
		if cursorsAtStart(next) {
			allZeroAt = it
			break
		}
	}
	t.Logf("LOCAL-WALK scan-trace: iterations=%d all_zero_at=%d matched_keys_total=%d periods(first_zero_iteration)=%v",
		localWalkDiagIterations, allZeroAt, matched, periods)
	return allZeroAt, periods
}

// TestLocalClusterWalk is the experiment. Run once per mode:
//
//	XFLOW_SKV_VERIFY=1 XFLOW_SKV_VERIFY_MODE=cluster \
//	XFLOW_SKV_VERIFY_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//	go test ./backend/providers/distributed/internal/rstate/ -run LocalClusterWalk -count=1 -v
//
//	XFLOW_SKV_VERIFY=1 XFLOW_SKV_VERIFY_MODE=single \
//	XFLOW_SKV_VERIFY_ADDRS=127.0.0.1:6379 ... (baseline)
func TestLocalClusterWalk(t *testing.T) {
	cfg := skvVerifyConfigFromEnv(t)
	rdb := skvVerifyNewClient(t, cfg)
	baseCtx, cancelBase := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancelBase()
	if err := rdb.Ping(baseCtx).Err(); err != nil {
		t.Fatalf("LOCAL-WALK ping (mode=%q): %v", cfg.mode, err)
	}

	log := &skvVerifyLogger{}
	store := New(rdb, nil, time.Minute)
	store.SetLogger(log)

	cluster := cfg.mode == "cluster"
	if cluster {
		// Self-check the local CRC16 against the server's own key-slot command
		// for a handful of keys before relying on it for seeding.
		for i := 0; i < 5; i++ {
			id := types.ExecutionID(fmt.Sprintf("zzwalk-%06d", i))
			key := leaseExpiryZSetKey(namespace.Namespace("seed"), id)
			want, err := rdb.ClusterKeySlot(baseCtx, key).Result()
			if err != nil {
				t.Fatalf("LOCAL-WALK ClusterKeySlot: %v", err)
			}
			if got := localWalkSlot(key); int(want) != got {
				t.Fatalf("LOCAL-WALK crc16 self-check: key=%q server_slot=%d local_slot=%d", key, want, got)
			}
		}
		t.Logf("LOCAL-WALK crc16 self-check OK against server CLUSTER KEYSLOT")
	}

	for _, scale := range []int{localWalkScaleSmall, localWalkScaleLarge} {
		scale := scale
		t.Run(fmt.Sprintf("scale_%d", scale), func(t *testing.T) {
			localWalkRunScale(t, baseCtx, rdb, store, log, cfg.mode, scale)
		})
	}

	if err := baseCtx.Err(); err != nil && err != context.Canceled {
		t.Logf("LOCAL-WALK overall context ended: %v", err)
	}
}

func localWalkRunScale(t *testing.T, baseCtx context.Context, rdb redis.UniversalClient, store *Store, log *skvVerifyLogger, mode string, scale int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(baseCtx, 5*time.Minute)
	defer cancel()

	ns := namespace.Namespace(fmt.Sprintf("zzwalk-%d-%d", time.Now().UnixNano(), scale))
	guard := skvVerifyGuard{t: t, ns: ns}
	written := &skvVerifyWritten{}
	// The walk itself creates these namespace-scoped keys; register them for
	// cleanup up front (none carries an exec hash tag).
	for _, key := range []string{
		leaseExpiryExecIndexKey(ns),
		redisx.WalkLockKey(string(ns), leaseWalkKind),
		redisx.WalkDoneKey(string(ns), leaseWalkKind),
	} {
		written.keys = append(written.keys, guard.key(key))
	}
	t.Cleanup(skvVerifyCleanup(t, rdb, guard, written))

	cluster := mode == "cluster"
	seed := localWalkSeedIDs(scale, cluster)
	t.Logf("LOCAL-WALK scale=%d ns=%q mode=%q ids_by_slot_third=%v total_ids=%d",
		scale, ns, mode, seed.byBucket, len(seed.ids))
	if len(seed.ids) != scale {
		t.Fatalf("LOCAL-WALK seed produced %d ids, want %d", len(seed.ids), scale)
	}

	seededBefore := localWalkDBSize(t, ctx, rdb)
	seedStart := time.Now()
	localWalkSeedLeases(t, ctx, rdb, ns, guard, written, seed)
	seeded := localWalkDBSize(t, ctx, rdb)
	t.Logf("LOCAL-WALK scale=%d seeded=%d zsets elapsed=%s dbsize_before=%v dbsize_after_seed=%v",
		scale, len(seed.ids), time.Since(seedStart), seededBefore, seeded)

	allZeroAt, periods := localWalkTraceScan(t, ctx, rdb, ns)
	t.Logf("LOCAL-WALK scale=%d scan-trace conclusion: all_zero_at=%d (periods=%v)", scale, allZeroAt, periods)

	doneKey := redisx.WalkDoneKey(string(ns), leaseWalkKind)
	callCount := 0
	var totalElapsed time.Duration
	finished := false
	var lastErr error
	allZeroCalls := 0
	var cursorsAtEnd redisx.Cursors
	var backfilledAtEnd bool

	overallStart := time.Now()
	for callCount < localWalkMaxCalls && time.Since(overallStart) < localWalkTotalBudget {
		before := localWalkScanCalls(t, ctx, rdb)
		callCtx, callCancel := context.WithTimeout(ctx, localWalkPerCallTimeout)
		callStart := time.Now()
		err := store.walkLeaseExpiryKeys(callCtx, ns)
		callElapsed := time.Since(callStart)
		callCancel()
		totalElapsed += callElapsed
		callCount++
		if err != nil {
			lastErr = err
		}

		after := localWalkScanCalls(t, ctx, rdb)
		delta := localWalkScanDelta(before, after)
		cursors, backfilled, tracked := localWalkSnapshot(store, ns)
		cursorsAtEnd, backfilledAtEnd = cursors, backfilled
		done, existsErr := rdb.Exists(ctx, doneKey).Result()
		if existsErr != nil {
			lastErr = existsErr
		}
		if cursorsAtStart(cursors) {
			allZeroCalls++
		}
		status := "ok"
		if err != nil {
			status = "TIMEOUT/ERR"
		}
		t.Logf("LOCAL-WALK scale=%d call=%d elapsed=%s status=%s err=%v scan_delta=%v cursors=%v backfilled=%t tracked=%t done=%t",
			scale, callCount, callElapsed.Round(time.Millisecond), status, err, delta, cursors, backfilled, tracked, done == 1)
		if done == 1 {
			finished = true
			break
		}
	}

	if cursorsAtStart(cursorsAtEnd) {
		t.Logf("LOCAL-WALK scale=%d final cursors all zero at call end", scale)
	} else if cursorsAtEnd != nil {
		t.Logf("LOCAL-WALK scale=%d final cursors NOT all zero: %v", scale, cursorsAtEnd)
	}
	t.Logf("LOCAL-WALK scale=%d RESULT: walk_done_written=%t calls=%d total_call_elapsed=%s final_backfilled=%t calls_ending_all_zero=%d last_err=%v",
		scale, finished, callCount, totalElapsed.Round(time.Millisecond), backfilledAtEnd, allZeroCalls, lastErr)

	if errs := log.recorded(); len(errs) > 0 {
		t.Logf("LOCAL-WALK scale=%d store_logged_errors=%d first=%q", scale, len(errs), errs[0])
	} else {
		t.Logf("LOCAL-WALK scale=%d store_logged_errors=0", scale)
	}
}
