// Package nativeartifact holds the end-to-end test of the large native
// artifact path: POST /v1/artifacts through a real apiserver handler into a
// real artifact store, then GET through objectstore.HTTPStore + ReadThrough,
// the stream resolver and ext/native's streaming install into the native cache.
//
// It lives outside the packages it spans because no single one of them may
// import all the others (store and ext/native sit below service/apiserver).
package nativeartifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xbcio/xflow/ext/native"
	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/service/apiserver"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
	"github.com/xbcio/xflow/store/sqlstore/sqlitestore"
	"github.com/xbcio/xflow/store/storetest"
	"github.com/xbcio/xflow/types"

	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/xbcio/xflow/store/sqlstore"
)

const (
	testNS    = "e2e-native"
	testToken = "e2e-token"
)

// elfHeader returns a 64-byte ELF64 little-endian ET_EXEC header for the host
// architecture with no program or section headers. It passes both the upload
// check (ValidateELFHeader) and the runner's full check (ValidateELFAt).
func elfHeader() []byte {
	h := make([]byte, 64)
	copy(h, "\x7fELF")
	h[4], h[5], h[6] = 2, 1, 1 // 64-bit, little-endian, version 1
	le := binary.LittleEndian
	le.PutUint16(h[16:], 2) // ET_EXEC
	machine := uint16(62)   // EM_X86_64
	if runtime.GOARCH == "arm64" {
		machine = 183 // EM_AARCH64
	}
	le.PutUint16(h[18:], machine)
	le.PutUint32(h[20:], 1)
	le.PutUint16(h[52:], 64) // e_ehsize
	le.PutUint16(h[54:], 56) // e_phentsize
	le.PutUint16(h[58:], 64) // e_shentsize
	return h
}

// payload returns a reader of an ELF header followed by size-64 deterministic
// pseudo-random bytes, holding none of them in memory.
func payload(seed uint64, size int64) io.Reader {
	return io.MultiReader(bytes.NewReader(elfHeader()), storetest.NewGenReader(seed, size-64))
}

func payloadDigest(seed uint64, size int64) string {
	h := sha256.New()
	_, _ = io.Copy(h, payload(seed, size))
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

// newServer starts a real apiserver over as and returns its URL.
func newServer(t *testing.T, as *store.ArtifactStore, scopes []string, tamper bool) string {
	t.Helper()
	srv, err := apiserver.New(apiserver.Config{
		Artifacts: as,
		PrincipalAuth: apiserver.NewBearerPrincipalAuthMulti([]apiserver.TokenPrincipalMapping{{
			Token: testToken, Subject: "e2e", Namespace: testNS, Scopes: scopes,
		}}),
		Authorizer:         apiserver.NamespaceAwareAuthorizer{},
		AuditSink:          apiserver.NewInMemoryAuditSink(),
		ArtifactValidators: map[string]apiserver.ArtifactValidator{apiserver.ArtifactKindNative: native.ValidateELFHeader},
	})
	if err != nil {
		t.Fatalf("apiserver.New: %v", err)
	}
	var h http.Handler = srv.Handler()
	if tamper {
		h = flipDownloadByte(h)
	}
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts.URL
}

// flipDownloadByte corrupts one byte in the middle of every GET body while
// leaving the headers, including Content-Length, intact.
func flipDownloadByte(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(&flipWriter{ResponseWriter: w}, r)
	})
}

type flipWriter struct {
	http.ResponseWriter
	n       int64
	flipped bool
}

func (f *flipWriter) Write(p []byte) (int, error) {
	if !f.flipped && f.n+int64(len(p)) > 1<<20 {
		q := append([]byte(nil), p...)
		q[int(1<<20-f.n)%len(q)] ^= 0xff
		f.flipped = true
		p = q
	}
	f.n += int64(len(p))
	return f.ResponseWriter.Write(p)
}

func upload(t *testing.T, baseURL, version string, body io.Reader, size int64) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/artifacts?filename=big.bin&kind=native&version="+version, body)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	defer resp.Body.Close()
	var env struct {
		Code string         `json:"code"`
		Data map[string]any `json:"data"`
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = json.Unmarshal(raw, &env)
	if env.Data == nil {
		env.Data = map[string]any{"_raw": string(raw)}
	}
	return resp.StatusCode, env.Data
}

// recordingSandbox hashes the binary it is asked to run, at the moment it is
// asked, and then fails the run cleanly so Execute needs no result frame.
type recordingSandbox struct {
	digest string
	size   int64
	mode   os.FileMode
	err    error
}

func (s *recordingSandbox) Run(_ context.Context, spec sandbox.Spec) (sandbox.Result, error) {
	f, err := os.Open(spec.BinaryPath)
	if err != nil {
		s.err = err
		return sandbox.Result{}, err
	}
	defer f.Close()
	info, _ := f.Stat()
	s.mode, s.size = info.Mode().Perm(), info.Size()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		s.err = err
		return sandbox.Result{}, err
	}
	s.digest = "sha256:" + hex.EncodeToString(h.Sum(nil))
	return sandbox.Result{}, nil
}

// runner is the runner-side half: HTTPStore -> ReadThrough (namespace
// partitioned FS cache, digest verified) -> ArtifactStore.Fetch -> native node.
type runner struct {
	node     types.ActionHandler
	sb       *recordingSandbox
	cacheDir string
	rtDir    string
	fetch    func(ctx context.Context, digest string, w io.Writer) error
}

func newRunner(t *testing.T, baseURL string) *runner {
	t.Helper()
	rtDir := t.TempDir()
	origin := &objectstore.HTTPStore{BaseURL: baseURL, Token: testToken, Client: &http.Client{}}
	cache := objectstore.NewFSStore(rtDir)
	cache.PartitionByNamespace = true
	rt := objectstore.NewReadThrough(cache, origin, objectstore.WithDigestVerification())
	as := store.NewArtifactStore(rt, nil)
	r := &runner{sb: &recordingSandbox{}, cacheDir: t.TempDir(), rtDir: rtDir}
	native.RegisterInto(func(h types.ActionHandler) { r.node = h }, native.Options{Sandbox: r.sb, CacheDir: r.cacheDir})
	r.fetch = func(ctx context.Context, digest string, w io.Writer) error {
		_, err := as.Fetch(ctx, digest, w)
		return err
	}
	return r
}

// execute runs the native node against digest. The recording sandbox returns no
// result frame, so Execute ends in a protocol error AFTER the artifact was
// installed and handed to the sandbox, which is the part under test.
func (r *runner) execute(ctx context.Context, digest string) (*types.Output, error) {
	in := &types.Input{
		Params:   map[string]any{"artifact_digest": digest, "mode": "command"},
		NodeName: "n1",
	}
	in.SetArtifactStreamResolver(r.fetch)
	ctx = namespace.WithNamespace(ctx, testNS)
	return r.node.(types.ActionHandler).Execute(ctx, in)
}

func dirFileCount(dir string) int {
	n := 0
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			n++
		}
		return nil
	})
	return n
}

// heapPeak samples HeapAlloc every few ms until stop is called, with the
// collector pinned to GOGC=10 so garbage does not mask or inflate the reading.
func heapPeak() (stop func() (growth uint64)) {
	old := debug.SetGCPercent(10)
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	var (
		mu   sync.Mutex
		peak uint64
		quit = make(chan struct{})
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
			case <-quit:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	return func() uint64 {
		close(quit)
		<-done
		debug.SetGCPercent(old)
		if peak > base.HeapAlloc {
			return peak - base.HeapAlloc
		}
		return 0
	}
}

// runE2E uploads size bytes through POST /v1/artifacts, then installs them on a
// runner through the stream resolver, asserting the digest at every hop and that
// the heap of this process (server and runner together) stays bounded.
func runE2E(t *testing.T, as *store.ArtifactStore, size int64, heapBound uint64) {
	t.Helper()
	base := newServer(t, as, []string{"artifact.native.write", "artifact.read"}, false)
	seed := storetest.RandomSeed(t)
	want := payloadDigest(seed, size)
	r := newRunner(t, base)

	stop := heapPeak()
	start := time.Now()
	code, data := upload(t, base, fmt.Sprintf("v%d", seed), payload(seed, size), size)
	upDur := time.Since(start)
	if code != http.StatusCreated {
		stop()
		t.Fatalf("upload = %d: %v", code, data)
	}
	if data["digest"] != want || int64(data["size"].(float64)) != size || data["kind"] != "native" || data["filename"] != "big.bin" || data["version"] != fmt.Sprintf("v%d", seed) {
		stop()
		t.Fatalf("upload response %v, want digest %s size %d", data, want, size)
	}

	start = time.Now()
	_, err := r.execute(context.Background(), want)
	dlDur := time.Since(start)
	growth := stop()

	// The only expected failure is the missing result frame from the fake sandbox.
	if err == nil || !strings.Contains(err.Error(), "native.protocol") && !strings.Contains(fmt.Sprint(err), "protocol") {
		t.Fatalf("Execute err = %v, want a protocol error from the frameless fake sandbox", err)
	}
	if r.sb.err != nil {
		t.Fatalf("sandbox could not open the installed binary: %v", r.sb.err)
	}
	if r.sb.digest != want || r.sb.size != size {
		t.Fatalf("sandbox saw %s (%d bytes), want %s (%d)", r.sb.digest, r.sb.size, want, size)
	}
	if r.sb.mode != 0o500 {
		t.Fatalf("installed binary mode = %v, want 0500", r.sb.mode)
	}
	hexd := strings.TrimPrefix(want, "sha256:")
	if _, err := os.Stat(filepath.Join(r.cacheDir, "native", hexd)); err != nil {
		t.Fatalf("native cache entry: %v", err)
	}

	// A second run is served from the caches: the digest is not recomputed from
	// a fresh download, and no temp file is left behind.
	if _, err := r.execute(context.Background(), want); err == nil || r.sb.digest != want {
		t.Fatalf("second Execute: err=%v digest=%s", err, r.sb.digest)
	}
	if n := dirFileCount(filepath.Join(r.cacheDir, "native")); n != 1 {
		t.Fatalf("native cache holds %d files, want 1", n)
	}

	t.Logf("%d MiB: upload %s, fetch+install %s, peak heap growth %.1f MiB (bound %d MiB)",
		size>>20, upDur.Round(time.Millisecond), dlDur.Round(time.Millisecond), float64(growth)/(1<<20), heapBound>>20)
	if growth > heapBound {
		t.Errorf("peak heap grew %d MiB, bound %d MiB for a %d MiB artifact", growth>>20, heapBound>>20, size>>20)
	}
}

// heapBound is under the smallest (64 MiB) test object and over what the path
// legitimately holds at once: a few 4 MiB chunks with their base64 text and
// driver buffers on the server, plus HTTP buffers on both ends and the spool
// copy loops. Measured peaks are 40 to 45 MiB at 64 MiB; the same bound must
// hold at 192 MiB and at 512 MiB, which is what shows it is not a fraction of
// the object. Whole-object buffering anywhere on the path fails it.
const heapBound = 56 << 20

func TestUploadFetchInstallSQLite64MiB(t *testing.T) {
	p, err := sqlitestore.New(filepath.Join(t.TempDir(), "xflow.db"), sqlitestore.WithAutoMigrate())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db, err := p.DB().DB(); err == nil {
			_ = db.Close()
		}
	})
	as := store.NewArtifactStore(p.ArtifactObjects(), p.ArtifactIndex())
	for _, mb := range []int64{64, 192} {
		t.Run(strconv.FormatInt(mb, 10)+"MiB", func(t *testing.T) {
			runE2E(t, as, mb<<20, heapBound)
		})
	}
}

// TestUploadFetchInstallMySQL runs the same path against the real MySQL test
// environment. XFLOW_TEST_NATIVE_E2E_MB sets the size (default 64; 512 is the
// product limit). Skipped when MySQL is unreachable.
func TestUploadFetchInstallMySQL(t *testing.T) {
	mb := int64(64)
	if v := os.Getenv("XFLOW_TEST_NATIVE_E2E_MB"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 || n > 512 {
			t.Fatalf("XFLOW_TEST_NATIVE_E2E_MB=%q", v)
		}
		mb = n
	}
	dsn := os.Getenv("XFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		pw, port, name := envOr("MYSQL_ROOT_PASSWORD", "xflow"), envOr("MYSQL_PORT", "3306"), envOr("MYSQL_DATABASE", "xflow")
		dsn = fmt.Sprintf("root:%s@tcp(127.0.0.1:%s)/%s?parseTime=true&multiStatements=true", pw, port, name)
	}
	db, err := gorm.Open(gormmysql.Open(dsn), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	if err == nil {
		var sqlDB interface{ Ping() error }
		if d, derr := db.DB(); derr == nil {
			sqlDB = d
			err = sqlDB.Ping()
		} else {
			err = derr
		}
	}
	if err != nil {
		if os.Getenv("XFLOW_REQUIRE_MYSQL_INTEGRATION") == "1" {
			t.Fatalf("mysql unavailable: %v", err)
		}
		t.Skip("mysql unavailable (run `make env-up`)")
	}
	if err := sqlstore.AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	p := sqlstore.New(db)
	// The test leaves hundreds of MiB of chunks in a shared database otherwise.
	t.Cleanup(func() {
		for _, q := range []string{
			"DELETE FROM xflow_artifact_chunks WHERE content_hash IN (SELECT content_hash FROM xflow_artifacts WHERE namespace = ?)",
			"DELETE FROM xflow_artifact_blobs WHERE content_hash IN (SELECT content_hash FROM xflow_artifacts WHERE namespace = ?)",
			"DELETE FROM xflow_artifacts WHERE namespace = ?",
		} {
			if err := db.Exec(q, testNS).Error; err != nil {
				t.Logf("cleanup: %v", err)
			}
		}
	})
	as := store.NewArtifactStore(p.ArtifactObjects(), p.ArtifactIndex())
	runE2E(t, as, mb<<20, heapBound)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// A server (or anything on the path) that changes bytes must leave nothing
// installed, in the native cache or the read-through cache.
func TestCorruptedDownloadInstallsNothing(t *testing.T) {
	p, err := sqlitestore.New(filepath.Join(t.TempDir(), "xflow.db"), sqlitestore.WithAutoMigrate())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db, err := p.DB().DB(); err == nil {
			_ = db.Close()
		}
	})
	as := store.NewArtifactStore(p.ArtifactObjects(), p.ArtifactIndex())
	base := newServer(t, as, []string{"artifact.native.write", "artifact.read"}, true)

	const size = 3 << 20
	seed := storetest.RandomSeed(t)
	want := payloadDigest(seed, size)
	if code, data := upload(t, base, fmt.Sprintf("v%d", seed), payload(seed, size), size); code != http.StatusCreated {
		t.Fatalf("upload = %d: %v", code, data)
	}
	r := newRunner(t, base)
	_, err = r.execute(context.Background(), want)
	if err == nil {
		t.Fatal("a corrupted download was accepted")
	}
	if r.sb.digest != "" {
		t.Fatalf("the sandbox was handed a binary (%s) after a corrupted download", r.sb.digest)
	}
	if n := dirFileCount(r.cacheDir); n != 0 {
		t.Fatalf("native cache holds %d files after a corrupted download", n)
	}
	if n := dirFileCount(r.rtDir); n != 0 {
		t.Fatalf("read-through cache holds %d files after a corrupted download", n)
	}
}

// The upload side of the same path: a non-ELF body is refused before storage,
// a principal without artifact.native.write is refused, and neither leaves bytes.
func TestUploadRefusals(t *testing.T) {
	p, err := sqlitestore.New(filepath.Join(t.TempDir(), "xflow.db"), sqlitestore.WithAutoMigrate())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db, err := p.DB().DB(); err == nil {
			_ = db.Close()
		}
	})
	as := store.NewArtifactStore(p.ArtifactObjects(), p.ArtifactIndex())

	base := newServer(t, as, []string{"artifact.native.write"}, false)
	script := []byte("#!/bin/sh\necho pwned\n")
	code, data := upload(t, base, "v1", bytes.NewReader(script), int64(len(script)))
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("non-ELF upload = %d: %v", code, data)
	}
	if _, err := as.Stat(context.Background(), store.ContentHash(script)); err == nil {
		t.Fatal("a non-ELF upload was stored")
	}

	base = newServer(t, as, []string{"artifact.write", "artifact.read"}, false)
	elf := payload(1, 4096)
	code, _ = upload(t, base, "v1", elf, 4096)
	if code != http.StatusForbidden {
		t.Fatalf("native upload without artifact.native.write = %d, want 403", code)
	}
}
