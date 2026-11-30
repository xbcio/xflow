package native

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/types"
)

func hexName(c byte) string { return strings.Repeat(string(c), 64) }

func seedCache(t *testing.T, dir string, name string, size int, mtime time.Time) string {
	t.Helper()
	d := filepath.Join(dir, "native")
	if err := os.MkdirAll(d, 0o700); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(d, name)
	if err := os.WriteFile(p, make([]byte, size), 0o500); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	return p
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

func TestBinStoreEvictsLeastRecentlyUsedFirst(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().Add(-time.Hour)
	a := seedCache(t, dir, hexName('a'), 100, base)
	b := seedCache(t, dir, hexName('b'), 100, base.Add(time.Minute))
	c := seedCache(t, dir, hexName('c'), 100, base.Add(2*time.Minute))
	var evicted []string
	s := newBinStore(dir, 200, func(p string) { evicted = append(evicted, p) })
	if n := s.evict(); n != 1 {
		t.Fatalf("evicted %d, want 1", n)
	}
	if exists(a) || !exists(b) || !exists(c) {
		t.Fatalf("a=%v b=%v c=%v; want only the oldest removed", exists(a), exists(b), exists(c))
	}
	if len(evicted) != 1 || evicted[0] != a {
		t.Fatalf("onEvict = %v", evicted)
	}

	// A pin refreshes recency: b becomes newest, so c is next.
	s.pin(hexName('b'))()
	s.max = 100
	s.evict()
	if exists(c) || !exists(b) {
		t.Fatalf("after pin(b): b=%v c=%v; want c evicted", exists(b), exists(c))
	}
}

func TestBinStoreNeverEvictsPinned(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().Add(-time.Hour)
	a := seedCache(t, dir, hexName('a'), 100, base)
	b := seedCache(t, dir, hexName('b'), 100, base.Add(time.Minute))
	s := newBinStore(dir, 50, nil)

	releaseA := s.pin(hexName('a'))
	if s.refCount(hexName('a')) != 1 {
		t.Fatal("refcount not 1")
	}
	s.evict()
	if !exists(a) {
		t.Fatal("pinned file was evicted")
	}
	if exists(b) {
		t.Fatal("unpinned file should have been evicted (cap is exceeded)")
	}

	// Nested pin: stays protected until the last release.
	releaseA2 := s.pin(hexName('a'))
	releaseA()
	releaseA() // idempotent
	s.evict()
	if !exists(a) {
		t.Fatal("file evicted while a second pin was held")
	}
	releaseA2()
	if s.refCount(hexName('a')) != 0 {
		t.Fatal("refcount not released")
	}
	s.evict()
	if exists(a) {
		t.Fatal("unpinned file above the cap should now be evicted")
	}
}

func TestBinStoreIgnoresTempFilesAndDisabled(t *testing.T) {
	dir := t.TempDir()
	tmp := seedCache(t, dir, ".tmp-deadbeef-1", 1000, time.Now().Add(-time.Hour))
	a := seedCache(t, dir, hexName('a'), 100, time.Now())
	s := newBinStore(dir, 100, nil)
	if n := s.evict(); n != 0 || !exists(tmp) || !exists(a) {
		t.Fatalf("temp files must not count or be removed (n=%d)", n)
	}
	s.max = 0
	if n := s.evict(); n != 0 {
		t.Fatalf("max=0 must disable eviction, evicted %d", n)
	}
}

// Two different binaries, cap smaller than either: the binary used by a running
// guest survives the eviction pass of a second invocation.
func TestExecuteDoesNotEvictBinaryInUse(t *testing.T) {
	binA := staticAMD64()
	binB := append(append([]byte{}, binA...), 0x00) // different digest, still valid ELF
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fake := &fakeSandbox{fn: func(ctx context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
		if strings.HasSuffix(spec.BinaryPath, mustHex(t, binA)) {
			once.Do(func() { close(started) })
			<-release
		}
		frame, _ := encodeFrame(map[string]any{"type": "result", "id": "1", "data": map[string]any{}})
		_, _ = spec.Stdout.Write(frame)
		return sandbox.Result{}, nil
	}}
	dir := t.TempDir()
	node := newHandler(Options{Sandbox: fake, CacheDir: dir, CacheMaxBytes: 1})
	node.goarch = "amd64"

	mk := func(bin []byte) *types.Input {
		in := (&harness{bin: bin}).input(nil)
		return in
	}
	done := make(chan error, 1)
	go func() { _, err := node.Execute(context.Background(), mk(binA)); done <- err }()
	<-started

	if _, err := node.Execute(context.Background(), mk(binB)); err != nil {
		t.Fatal(err)
	}
	pa := filepath.Join(dir, "native", mustHex(t, binA))
	pb := filepath.Join(dir, "native", mustHex(t, binB))
	if !exists(pa) {
		t.Fatal("binary of the running guest was evicted")
	}
	if exists(pb) {
		t.Fatal("finished invocation's binary should have been evicted under a 1 byte cap")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if exists(pa) {
		t.Fatal("after the guest finished, the binary is unpinned and over the cap, so it should be evicted")
	}
	if node.store.refCount(mustHex(t, binA)) != 0 {
		t.Fatal("pin leaked")
	}
}

func mustHex(t *testing.T, bin []byte) string {
	t.Helper()
	h, ok := parseDigest(digestOf(bin))
	if !ok {
		t.Fatal("digest")
	}
	return h
}

type obsRec struct {
	mode, outcome string
	dur, cpu      time.Duration
	peak          int64
	oom           bool
}
type recObserver struct {
	mu   sync.Mutex
	recs []obsRec
}

func (r *recObserver) OnNativeInvocation(_ context.Context, mode, outcome string, d, cpu time.Duration, peak int64, oom bool) {
	r.mu.Lock()
	r.recs = append(r.recs, obsRec{mode, outcome, d, cpu, peak, oom})
	r.mu.Unlock()
}

func TestObserverReceivesInvocations(t *testing.T) {
	obs := &recObserver{}
	h := newHarness(t, staticAMD64(), Ceilings{}, nil)
	h.node.opts.Observer = obs

	// ok, with sandbox usage
	frame, _ := encodeFrame(map[string]any{"type": "result", "id": "1", "data": map[string]any{}})
	h.fake.fn = func(_ context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
		_, _ = spec.Stdout.Write(frame)
		return sandbox.Result{CPUUsage: 2 * time.Second, MemoryPeak: 1234}, nil
	}
	if _, err := h.node.Execute(context.Background(), h.input(nil)); err != nil {
		t.Fatal(err)
	}
	// oom
	h.fake.fn = func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error) {
		return sandbox.Result{OOMKilled: true, MemoryPeak: 99, ExitCode: -1}, nil
	}
	_, _ = h.node.Execute(context.Background(), h.input(nil))
	// invalid params: no guest ran
	_, _ = h.node.Execute(context.Background(), h.input(map[string]any{"bogus": 1}))

	if len(obs.recs) != 3 {
		t.Fatalf("got %d records", len(obs.recs))
	}
	if r := obs.recs[0]; r.mode != "command" || r.outcome != "ok" || r.cpu != 2*time.Second || r.peak != 1234 || r.oom {
		t.Fatalf("ok record = %+v", r)
	}
	if r := obs.recs[1]; r.outcome != "oom" || !r.oom || r.peak != 99 {
		t.Fatalf("oom record = %+v", r)
	}
	if r := obs.recs[2]; r.outcome != "invalid" || r.mode != "unknown" || r.cpu != 0 || r.peak != 0 {
		t.Fatalf("invalid record = %+v", r)
	}
}
