package storetest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"github.com/xbcio/xflow/store"
)

// hashSink hashes what it is given and keeps nothing.
type hashSink struct {
	h interface {
		io.Writer
		Sum([]byte) []byte
	}
	n int64
}

func (s *hashSink) Write(p []byte) (int, error) { s.n += int64(len(p)); return s.h.Write(p) }

// ArtifactLargeRoundTrip streams size bytes through PutStream and Fetch,
// verifying the digest independently, and fails if the peak Go heap rose by
// more than maxHeapGrowth above its starting level during either phase. The
// payload is generated and discarded on the fly, so any growth is the store's.
// It returns the observed peak growth in bytes.
func ArtifactLargeRoundTrip(t *testing.T, s *store.ArtifactStore, ns string, size int64, maxHeapGrowth uint64) uint64 {
	t.Helper()
	ctx := context.Background()
	seed := RandomSeed(t)

	// Pin the collector so the measurement does not depend on GC timing: with
	// GOGC=10 uncollected garbage is bounded by ~10% of the live heap, so peak
	// HeapAlloc tracks what the store really holds, not how late the GC ran.
	oldGC := debug.SetGCPercent(10)
	defer debug.SetGCPercent(oldGC)
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	var (
		mu   sync.Mutex
		peak uint64
		stop = make(chan struct{})
		done = make(chan struct{})
	)
	go func() {
		defer close(done)
		var ms runtime.MemStats
		for {
			runtime.ReadMemStats(&ms)
			mu.Lock()
			if ms.HeapAlloc > peak {
				peak = ms.HeapAlloc
			}
			mu.Unlock()
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()

	want := sha256.New()
	_, _ = io.Copy(want, NewGenReader(seed, size))
	wantDigest := "sha256:" + hex.EncodeToString(want.Sum(nil))

	start := time.Now()
	ref, err := s.PutStream(ctx, NewGenReader(seed, size), size, store.ArtifactMeta{Filename: "large.bin", Namespace: ns})
	putDur := time.Since(start)
	if err != nil {
		close(stop)
		<-done
		t.Fatalf("PutStream(%d bytes): %v", size, err)
	}
	if ref.Digest != wantDigest || ref.Size != size {
		t.Errorf("PutStream ref = %+v, want %s / %d", ref, wantDigest, size)
	}
	hs := &hashSink{h: sha256.New()}
	start = time.Now()
	_, err = s.Fetch(ctx, ref.Digest, hs)
	fetchDur := time.Since(start)
	close(stop)
	<-done
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if hs.n != size || "sha256:"+hex.EncodeToString(hs.h.Sum(nil)) != wantDigest {
		t.Errorf("Fetch delivered %d bytes with a different digest", hs.n)
	}
	var growth uint64
	if peak > base.HeapAlloc {
		growth = peak - base.HeapAlloc
	}
	t.Logf("%d MiB: PutStream %s, Fetch %s, peak heap growth %.1f MiB", size>>20, putDur.Round(time.Millisecond), fetchDur.Round(time.Millisecond), float64(growth)/(1<<20))
	if growth > maxHeapGrowth {
		t.Errorf("peak heap grew %d MiB, limit %d MiB for a %d MiB object", growth>>20, maxHeapGrowth>>20, size>>20)
	}
	return growth
}
