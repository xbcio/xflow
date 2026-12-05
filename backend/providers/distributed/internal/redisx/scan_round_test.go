package redisx

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"

	"github.com/redis/go-redis/v9"
)

// runRoundPages drives scanMasterRoundPages until the round ends and reports
// the merged keys, calls made, and whether the round completed.
func runRoundPages(t *testing.T, cursors Cursors, masters []namedScanner, counts map[string]int64, pattern string, count int64, limit int) ([]string, Cursors, bool, int) {
	t.Helper()
	var keys []string
	for call := 1; call <= limit; call++ {
		page, next, done, err := scanMasterRoundPages(context.Background(), cursors, pattern, count, counts, concurrentNamedMasters(masters...))
		if err != nil {
			t.Fatalf("scanMasterRoundPages() call %d error = %v", call, err)
		}
		keys = append(keys, page...)
		cursors = next
		if done {
			sort.Strings(keys)
			return keys, next, true, call
		}
	}
	sort.Strings(keys)
	return keys, cursors, false, limit
}

func masterCallCount(master namedScanner) int {
	return len(master.scanner.callsSnapshot())
}

func TestScanMasterRoundPagesCompletesInMaxPagesNotLCM(t *testing.T) {
	// 2/3/5 pages: the old all-cursors-zero-at-once rule needs lcm(2,3,5)=30
	// pages; a round must finish in max(2,3,5)=5 calls.
	masters := []namedScanner{
		{id: "master-a", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			0:  {keys: []string{"a1"}, next: 10},
			10: {keys: []string{"a2"}, next: 0},
		}}},
		{id: "master-b", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			0:  {keys: []string{"b1"}, next: 20},
			20: {keys: []string{"b2"}, next: 21},
			21: {keys: []string{"b3"}, next: 0},
		}}},
		{id: "master-c", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			0:  {keys: []string{"c1"}, next: 30},
			30: {keys: []string{"c2"}, next: 31},
			31: {keys: []string{"c3"}, next: 32},
			32: {keys: []string{"c4"}, next: 33},
			33: {keys: []string{"c5"}, next: 0},
		}}},
	}
	counts := map[string]int64{"master-a": 1, "master-b": 1, "master-c": 1}

	keys, next, done, calls := runRoundPages(t, nil, masters, counts, "wanted:*", 3, 100)
	if !done {
		t.Fatalf("round did not finish within %d calls", calls)
	}
	if calls != 5 {
		t.Fatalf("round took %d calls, want max(pages)=5", calls)
	}
	if next != nil {
		t.Fatalf("round-done cursors = %v, want nil", next)
	}
	want := []string{"a1", "a2", "b1", "b2", "b3", "c1", "c2", "c3", "c4", "c5"}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("merged keys = %v, want %v", keys, want)
	}
	// A master must receive SCAN only until it finishes its round: exactly one
	// call per page, no post-completion SCAN.
	for i, want := range []int{2, 3, 5} {
		if got := masterCallCount(masters[i]); got != want {
			t.Errorf("%s SCAN calls = %d, want its page count %d", masters[i].id, got, want)
		}
	}

	// Round done returns nil cursors, so the next call restarts every master at
	// cursor zero instead of reusing a stale round state.
	_, _, _, _ = runRoundPages(t, next, masters, counts, "wanted:*", 3, 1)
	for i := range masters {
		calls := masters[i].scanner.callsSnapshot()
		last := calls[len(calls)-1]
		if last.cursor != 0 {
			t.Errorf("%s restarted at cursor %d after round-done, want 0", masters[i].id, last.cursor)
		}
	}
}

func TestScanMasterRoundPagesCompletesEqualPages(t *testing.T) {
	masters := []namedScanner{
		{id: "master-a", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			0: {keys: []string{"a1"}, next: 1}, 1: {keys: []string{"a2"}, next: 0},
		}}},
		{id: "master-b", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			0: {keys: []string{"b1"}, next: 1}, 1: {keys: []string{"b2"}, next: 0},
		}}},
	}
	counts := map[string]int64{"master-a": 1, "master-b": 1}

	_, next, done, calls := runRoundPages(t, nil, masters, counts, "*", 2, 10)
	if !done || calls != 2 {
		t.Fatalf("done=%t calls=%d, want done after 2 calls", done, calls)
	}
	if next != nil {
		t.Fatalf("round-done cursors = %v, want nil", next)
	}
	for _, m := range masters {
		if got := masterCallCount(m); got != 2 {
			t.Errorf("%s SCAN calls = %d, want 2", m.id, got)
		}
	}
}

func TestScanMasterRoundPagesSingleMaster(t *testing.T) {
	masters := []namedScanner{
		{id: "master-a", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			0: {keys: []string{"a1"}, next: 1},
			1: {keys: []string{"a2"}, next: 2},
			2: {keys: []string{"a3"}, next: 0},
		}}},
	}
	counts := map[string]int64{"master-a": 1}

	keys, next, done, calls := runRoundPages(t, nil, masters, counts, "*", 1, 10)
	if !done || calls != 3 {
		t.Fatalf("done=%t calls=%d, want done after 3 calls", done, calls)
	}
	if next != nil {
		t.Fatalf("round-done cursors = %v, want nil", next)
	}
	if want := []string{"a1", "a2", "a3"}; !reflect.DeepEqual(keys, want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}
	if got := masterCallCount(masters[0]); got != 3 {
		t.Fatalf("master-a SCAN calls = %d, want 3", got)
	}
}

func TestScanMasterRoundPagesHandlesTopologyChange(t *testing.T) {
	// master-a finished earlier in the round and must not be SCANned again;
	// master-b continues from its cursor; master-new appeared after round start
	// and starts at zero. The departed master's stale cursor is dropped.
	masters := []namedScanner{
		{id: "master-a", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{}}},
		{id: "master-b", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			5: {keys: []string{"wanted:b"}, next: 0},
		}}},
		{id: "master-new", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			0: {keys: []string{"wanted:new"}, next: 0},
		}}},
	}
	cursors := Cursors{"master-a": CursorDone, "master-b": 5, "master-departed": 99}
	counts := map[string]int64{"master-a": 1, "master-b": 1}

	keys, next, done, err := scanMasterRoundPages(context.Background(), cursors, "wanted:*", 4, counts, concurrentNamedMasters(masters...))
	if err != nil {
		t.Fatalf("scanMasterRoundPages() error = %v", err)
	}
	if !done {
		t.Fatal("round with every current master done reported roundDone=false")
	}
	if next != nil {
		t.Fatalf("round-done cursors = %v, want nil", next)
	}
	if want := []string{"wanted:b", "wanted:new"}; !reflect.DeepEqual(keys, want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}
	if calls := masters[0].scanner.callsSnapshot(); len(calls) != 0 {
		t.Errorf("completed master-a was SCANned again: %+v", calls)
	}
	if want := []scanCall{{cursor: 5, pattern: "wanted:*", count: 1}}; !reflect.DeepEqual(masters[1].scanner.callsSnapshot(), want) {
		t.Errorf("master-b calls = %+v, want %+v", masters[1].scanner.callsSnapshot(), want)
	}
	// The new master has no entry in counts, so it gets the positive fallback.
	if want := []scanCall{{cursor: 0, pattern: "wanted:*", count: 1}}; !reflect.DeepEqual(masters[2].scanner.callsSnapshot(), want) {
		t.Errorf("master-new calls = %+v, want %+v", masters[2].scanner.callsSnapshot(), want)
	}
	if cursors["master-departed"] != 99 {
		t.Fatalf("input cursors were mutated: %v", cursors)
	}
}

func TestScanMasterRoundPagesReturnsErrorWithoutKeysOrCursorProgress(t *testing.T) {
	wantErr := errors.New("page failed")
	masters := []namedScanner{
		{id: "master-a", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			1: {keys: []string{"partial"}, next: 0},
		}}},
		{id: "master-b", scanner: &scriptedScanner{pages: map[uint64]scriptedPage{
			2: {err: wantErr},
		}}},
	}
	keys, next, done, err := scanMasterRoundPages(
		context.Background(),
		Cursors{"master-a": 1, "master-b": 2},
		"*", 8,
		map[string]int64{"master-a": 4, "master-b": 4},
		concurrentNamedMasters(masters...),
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("scanMasterRoundPages() error = %v, want %v", err, wantErr)
	}
	if keys != nil || next != nil || done {
		t.Fatalf("partial result keys/cursors/done = %v/%v/%t, want nil/nil/false", keys, next, done)
	}
}

func TestScanRoundPageUsesSingleNodeCursorForOrdinaryClient(t *testing.T) {
	script := &scriptedScanner{pages: map[uint64]scriptedPage{
		0: {keys: []string{"wanted:b", "wanted:a", "wanted:a"}, next: 9},
		9: {keys: []string{"wanted:c"}, next: 0},
	}}
	rdb := redis.NewClient(&redis.Options{Addr: "standalone.invalid:6379"})
	rdb.AddHook(scanHook{scanner: script})
	t.Cleanup(func() { _ = rdb.Close() })

	keys, next, done, err := ScanRoundPage(context.Background(), rdb, nil, "wanted:*", 4)
	if err != nil {
		t.Fatalf("ScanRoundPage() error = %v", err)
	}
	if done {
		t.Fatal("single-node first page reported roundDone=true")
	}
	if want := []string{"wanted:a", "wanted:b"}; !reflect.DeepEqual(keys, want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}
	if want := (Cursors{"": 9}); !reflect.DeepEqual(next, want) {
		t.Fatalf("cursors = %v, want %v", next, want)
	}

	keys, next, done, err = ScanRoundPage(context.Background(), rdb, next, "wanted:*", 4)
	if err != nil {
		t.Fatalf("ScanRoundPage() second call error = %v", err)
	}
	if !done || next != nil {
		t.Fatalf("second call done=%t cursors=%v, want true/nil", done, next)
	}
	if want := []string{"wanted:c"}; !reflect.DeepEqual(keys, want) {
		t.Fatalf("second call keys = %v, want %v", keys, want)
	}
	wantCalls := []scanCall{
		{cursor: 0, pattern: "wanted:*", count: 4},
		{cursor: 9, pattern: "wanted:*", count: 4},
	}
	if calls := script.callsSnapshot(); !reflect.DeepEqual(calls, wantCalls) {
		t.Fatalf("single-node SCAN calls = %+v, want %+v", calls, wantCalls)
	}
}

func TestScanRoundPageReturnsSingleNodeErrorWithoutCursorProgress(t *testing.T) {
	wantErr := errors.New("single-node round page failed")
	script := &scriptedScanner{pages: map[uint64]scriptedPage{
		7: {keys: []string{"partial"}, next: 0, err: wantErr},
	}}
	rdb := redis.NewClient(&redis.Options{Addr: "standalone.invalid:6379"})
	rdb.AddHook(scanHook{scanner: script})
	t.Cleanup(func() { _ = rdb.Close() })

	keys, next, done, err := ScanRoundPage(context.Background(), rdb, Cursors{"": 7}, "*", 1)
	if !errors.Is(err, wantErr) {
		t.Fatalf("ScanRoundPage() error = %v, want %v", err, wantErr)
	}
	if keys != nil || next != nil || done {
		t.Fatalf("partial result keys/cursors/done = %v/%v/%t, want nil/nil/false", keys, next, done)
	}
}

func TestCursorDoneValueDoesNotCollideWithRealCursors(t *testing.T) {
	// CursorDone must be a sentinel no real SCAN cursor can be: cursors are
	// uint64 values produced by Redis, and the round scanner treats this one as
	// "skip". Pin the value so a refactor cannot silently change it.
	if CursorDone != ^uint64(0) {
		t.Fatalf("CursorDone = %d, want ^uint64(0)", CursorDone)
	}
}
