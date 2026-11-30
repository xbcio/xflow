package native

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// binStore is the size-capped, reference-counted view of CacheDir/native. It is
// independent of the runner's artifact FSStore budget: only files under
// CacheDir/native/<hex> count against max.
//
// Eviction is least recently used. "Used" is the last time an invocation pinned
// the digest, tracked in memory; a file this process has not touched since start
// falls back to its modification time (install time), because the file system
// access time is unreliable under relatime and noatime mounts.
//
// A digest pinned by an in-flight invocation is never removed, so a running
// guest cannot lose its binary and a freshly installed binary cannot be evicted
// before it runs. The cap is therefore soft while many digests are pinned at
// once: eviction frees only what is unpinned.
type binStore struct {
	dir string // CacheDir/native
	max int64  // <= 0 disables eviction

	// onEvict is called with the final path of each evicted file.
	onEvict func(path string)

	mu      sync.Mutex
	refs    map[string]int
	lastUse map[string]time.Time
	now     func() time.Time
}

func newBinStore(cacheDir string, max int64, onEvict func(string)) *binStore {
	return &binStore{
		dir:     filepath.Join(cacheDir, "native"),
		max:     max,
		onEvict: onEvict,
		refs:    map[string]int{},
		lastUse: map[string]time.Time{},
		now:     time.Now,
	}
}

// pin marks hexDigest in use and returns the matching release. Call it before
// installing the artifact so eviction cannot remove the file between install and
// execution.
func (s *binStore) pin(hexDigest string) (release func()) {
	s.mu.Lock()
	s.refs[hexDigest]++
	s.lastUse[hexDigest] = s.now()
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			s.lastUse[hexDigest] = s.now()
			if s.refs[hexDigest]--; s.refs[hexDigest] <= 0 {
				delete(s.refs, hexDigest)
			}
			s.mu.Unlock()
		})
	}
}

// refCount reports the current pin count of hexDigest.
func (s *binStore) refCount(hexDigest string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refs[hexDigest]
}

type cacheEntry struct {
	hex  string
	path string
	size int64
	used time.Time
}

// evict removes unpinned files, least recently used first, until the total size
// of the cache is within max. It returns the number of files removed.
func (s *binStore) evict() int {
	if s == nil || s.max <= 0 {
		return 0
	}
	dirEntries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0
	}

	s.mu.Lock()
	var total int64
	entries := make([]cacheEntry, 0, len(dirEntries))
	for _, de := range dirEntries {
		name := de.Name()
		if de.IsDir() || strings.HasPrefix(name, ".") {
			continue // temp files of in-flight installs, foreign entries
		}
		info, err := de.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		used, ok := s.lastUse[name]
		if !ok {
			used = info.ModTime()
		}
		total += info.Size()
		entries = append(entries, cacheEntry{hex: name, path: filepath.Join(s.dir, name), size: info.Size(), used: used})
	}
	if total <= s.max {
		s.mu.Unlock()
		return 0
	}
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].used.Equal(entries[j].used) {
			return entries[i].used.Before(entries[j].used)
		}
		return entries[i].hex < entries[j].hex
	})
	// Remove under the lock: a concurrent pin must either see the file gone (and
	// reinstall it) or have already made it ineligible.
	removed := 0
	for _, e := range entries {
		if total <= s.max {
			break
		}
		if s.refs[e.hex] > 0 {
			continue
		}
		if err := os.Remove(e.path); err != nil && !os.IsNotExist(err) {
			continue
		}
		total -= e.size
		delete(s.lastUse, e.hex)
		removed++
		if s.onEvict != nil {
			s.onEvict(e.path)
		}
	}
	s.mu.Unlock()
	return removed
}
