package apiserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
)

// fakeELFValidator stands in for ext/native's header check (apiserver must not
// import it): accept only bodies that start with the ELF magic.
func fakeELFValidator(head []byte) error {
	if !bytes.HasPrefix(head, []byte("\x7fELF")) {
		return errors.New("not an ELF binary")
	}
	return nil
}

func elfLike(n int) []byte {
	b := make([]byte, n)
	copy(b, "\x7fELF")
	for i := 4; i < n; i++ {
		b[i] = byte(i * 7)
	}
	if n >= 20 {
		b[18], b[19] = 62, 0 // e_machine EM_X86_64: the upload records the arch
	}
	return b
}

type uploadServer struct {
	mux   *http.ServeMux
	as    *store.ArtifactStore
	index *memArtifactIndex
}

func newUploadServer(t *testing.T, scopes []string, ns string, validators map[string]ArtifactValidator) *uploadServer {
	t.Helper()
	index := &memArtifactIndex{}
	as := store.NewArtifactStore(objectstore.NewFSStore(t.TempDir()), index)
	m := newArtifactModule(as)
	m.principalAuth = staticPrincipalAuth{principal: Principal{Subject: "uploader", Namespace: ns, Scopes: scopes}}
	m.authorizer = ScopeAuthorizer{}
	m.audit = NewInMemoryAuditSink()
	m.validators = validators
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)
	return &uploadServer{mux: mux, as: as, index: index}
}

func (u *uploadServer) post(query string, body io.Reader, contentLength int64, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/artifacts?"+query, body)
	req.ContentLength = contentLength
	req.Header.Set("Content-Type", "application/octet-stream")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	u.mux.ServeHTTP(rec, req)
	return rec
}

func (u *uploadServer) postBytes(query string, b []byte) *httptest.ResponseRecorder {
	return u.post(query, bytes.NewReader(b), int64(len(b)), nil)
}

type uploadEnvelope struct {
	Success bool                   `json:"success"`
	Code    string                 `json:"code"`
	Message string                 `json:"message"`
	Data    artifactUploadResponse `json:"data"`
}

func decodeUpload(t *testing.T, rec *httptest.ResponseRecorder) uploadEnvelope {
	t.Helper()
	var env uploadEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("response is not JSON: %v: %s", err, rec.Body)
	}
	return env
}

func digestOf(b []byte) string {
	s := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(s[:])
}

func TestArtifactUploadScript(t *testing.T) {
	u := newUploadServer(t, []string{"artifact.write"}, "ns1", nil)
	body := []byte("(module)")
	rec := u.postBytes("filename=m.wasm&version=v1&kind=script", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	env := decodeUpload(t, rec)
	want := artifactUploadResponse{Digest: digestOf(body), Size: int64(len(body)), Filename: "m.wasm", Version: "v1", Kind: "script"}
	if env.Data != want {
		t.Fatalf("data = %+v, want %+v", env.Data, want)
	}
	if ok, _ := u.as.HasReference(context.Background(), "ns1", want.Digest); !ok {
		t.Fatal("artifact is not bound to the principal's namespace")
	}

	// kind defaults to script; version defaults to the digest-derived one.
	rec = u.postBytes("filename=other.wasm", []byte("(module 2)"))
	if rec.Code != http.StatusCreated {
		t.Fatalf("default-kind upload = %d: %s", rec.Code, rec.Body)
	}
	if got := decodeUpload(t, rec).Data; got.Kind != "script" || got.Version != store.DefaultVersion(got.Digest) {
		t.Fatalf("defaults wrong: %+v", got)
	}

	// Re-uploading identical bytes under the same name is a success; different
	// bytes under the same version is a conflict.
	if rec := u.postBytes("filename=m.wasm&version=v1", body); rec.Code != http.StatusCreated {
		t.Fatalf("identical re-upload = %d", rec.Code)
	}
	rec = u.postBytes("filename=m.wasm&version=v1", []byte("(module changed)"))
	if rec.Code != http.StatusConflict || decodeUpload(t, rec).Code != "version_conflict" {
		t.Fatalf("conflicting version = %d: %s", rec.Code, rec.Body)
	}
}

func TestArtifactUploadNativeNeedsItsOwnScope(t *testing.T) {
	validators := map[string]ArtifactValidator{ArtifactKindNative: fakeELFValidator}
	bin := elfLike(4096)

	// artifact.write alone does not grant native.
	u := newUploadServer(t, []string{"artifact.write", "artifact.read", "runner.resource"}, "ns1", validators)
	if rec := u.postBytes("filename=tool&kind=native", bin); rec.Code != http.StatusForbidden {
		t.Fatalf("native upload with artifact.write only = %d, want 403: %s", rec.Code, rec.Body)
	}
	// ... and nothing was stored.
	if ok, _ := u.as.HasReference(context.Background(), "ns1", digestOf(bin)); ok {
		t.Fatal("a refused native upload left an artifact behind")
	}

	// artifact.native.write grants native, and only native.
	u = newUploadServer(t, []string{"artifact.native.write"}, "ns1", validators)
	rec := u.postBytes("filename=tool&kind=native", bin)
	if rec.Code != http.StatusCreated {
		t.Fatalf("native upload with artifact.native.write = %d: %s", rec.Code, rec.Body)
	}
	if got := decodeUpload(t, rec).Data; got.Kind != "native" || got.Digest != digestOf(bin) || got.Size != int64(len(bin)) {
		t.Fatalf("data = %+v", got)
	}
	if rec := u.postBytes("filename=m.wasm&kind=script", []byte("(module)")); rec.Code != http.StatusForbidden {
		t.Fatalf("script upload with native scope only = %d, want 403", rec.Code)
	}

	// Both operations are mapped (an unmapped one is denied even when held).
	if scopeForOperation(OpArtifactWrite) != "artifact.write" || scopeForOperation(OpArtifactNativeWrite) != "artifact.native.write" {
		t.Fatal("upload operations are not mapped in scopeForOperation")
	}
}

func TestArtifactUploadRequiresAuthentication(t *testing.T) {
	index := &memArtifactIndex{}
	as := store.NewArtifactStore(objectstore.NewFSStore(t.TempDir()), index)
	m := newArtifactModule(as)
	m.principalAuth = staticPrincipalAuth{err: ErrWorkflowUnauthenticated}
	m.authorizer = ScopeAuthorizer{}
	m.audit = NewInMemoryAuditSink()
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)
	req := httptest.NewRequest(http.MethodPost, "/v1/artifacts?filename=a", strings.NewReader("x"))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated upload = %d, want 401", rec.Code)
	}
	if len(index.rows) != 0 {
		t.Fatal("an unauthenticated upload was stored")
	}

	// A read-only runner credential cannot publish.
	u := newUploadServer(t, []string{"runner.resource", "artifact.read"}, "ns1", nil)
	if rec := u.postBytes("filename=a", []byte("x")); rec.Code != http.StatusForbidden {
		t.Fatalf("read-only principal upload = %d, want 403", rec.Code)
	}

	// Other verbs on the route are not routes at all.
	u = newUploadServer(t, []string{"artifact.write"}, "ns1", nil)
	rec = httptest.NewRecorder()
	u.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/v1/artifacts?filename=a", strings.NewReader("x")))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("PUT /v1/artifacts = %d, want 404", rec.Code)
	}
}

func TestArtifactUploadNamespaceComesOnlyFromThePrincipal(t *testing.T) {
	u := newUploadServer(t, []string{"artifact.write"}, "ns1", nil)
	body := []byte("(module ns)")
	rec := u.post("filename=m.wasm&namespace=victim&ns=victim", bytes.NewReader(body), int64(len(body)), map[string]string{
		"X-Xflow-Namespace": "victim",
		"X-Namespace":       "victim",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	d := digestOf(body)
	if ok, _ := u.as.HasReference(context.Background(), "ns1", d); !ok {
		t.Fatal("not bound to the principal namespace")
	}
	for _, other := range []string{"victim", ""} {
		if ok, _ := u.as.HasReference(context.Background(), other, d); ok {
			t.Fatalf("artifact was bound to client-chosen namespace %q", other)
		}
	}

	// A principal with no namespace resolves to the default namespace, exactly
	// as the read path does, rather than binding an unreadable "" namespace.
	empty := newUploadServer(t, []string{"artifact.write"}, "", nil)
	if rec := empty.postBytes("filename=m.wasm", body); rec.Code != http.StatusCreated {
		t.Fatalf("empty-namespace principal = %d", rec.Code)
	}
	if ok, _ := empty.as.HasReference(context.Background(), "default", d); !ok {
		t.Fatal("not bound to the default namespace")
	}
}

// neverRead fails the test if the handler touches the body.
type neverRead struct{ t *testing.T }

func (n neverRead) Read([]byte) (int, error) {
	n.t.Error("the body was read although Content-Length already exceeded the limit")
	return 0, io.EOF
}

func TestArtifactUploadRejectsOversizeByContentLengthWithoutReading(t *testing.T) {
	validators := map[string]ArtifactValidator{ArtifactKindNative: fakeELFValidator}
	u := newUploadServer(t, []string{"artifact.write", "artifact.native.write"}, "ns1", validators)

	rec := u.post("filename=m.wasm", neverRead{t}, store.MaxArtifactBytes+1, nil)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("script over 16 MiB = %d: %s", rec.Code, rec.Body)
	}
	rec = u.post("filename=tool&kind=native", neverRead{t}, store.MaxLargeArtifactBytes+1, nil)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("native over 512 MiB = %d: %s", rec.Code, rec.Body)
	}
	// A native binary above the script limit is fine for native: 17 MiB passes
	// the length check (it is then stored).
	big := elfLike(17 << 20)
	if rec := u.postBytes("filename=big&kind=native", big); rec.Code != http.StatusCreated {
		t.Fatalf("17 MiB native = %d: %s", rec.Code, rec.Body)
	}
	// ... while the same size as a script is refused.
	if rec := u.postBytes("filename=big.wasm&kind=script", big); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("17 MiB script = %d", rec.Code)
	}
}

// zeroReader yields n bytes after prefix without ever holding them.
type zeroReader struct {
	prefix []byte
	n      int64
}

func (z *zeroReader) Read(p []byte) (int, error) {
	if z.n <= 0 {
		return 0, io.EOF
	}
	if len(z.prefix) > 0 {
		c := copy(p, z.prefix)
		z.prefix = z.prefix[c:]
		z.n -= int64(c)
		return c, nil
	}
	if int64(len(p)) > z.n {
		p = p[:z.n]
	}
	for i := range p {
		p[i] = 0
	}
	z.n -= int64(len(p))
	return len(p), nil
}

// Without a Content-Length (chunked), or with one that understates the body, the
// MaxBytesReader bound is what stops the upload.
func TestArtifactUploadRejectsOversizeWithoutContentLength(t *testing.T) {
	validators := map[string]ArtifactValidator{ArtifactKindNative: fakeELFValidator}
	u := newUploadServer(t, []string{"artifact.write", "artifact.native.write"}, "ns1", validators)

	rec := u.post("filename=m.wasm", &zeroReader{n: store.MaxArtifactBytes + 1024}, -1, nil)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked script over 16 MiB = %d: %s", rec.Code, rec.Body)
	}
	// Understated Content-Length: the declared 10 bytes are a lie.
	rec = u.post("filename=m.wasm", &zeroReader{n: store.MaxArtifactBytes + 1024}, 10, nil)
	if rec.Code == http.StatusCreated {
		t.Fatalf("an understated Content-Length let a 16 MiB+ script through")
	}

	if testing.Short() {
		t.Skip("streams 512 MiB through the spool file")
	}
	rec = u.post("filename=tool&kind=native", &zeroReader{prefix: elfLike(20), n: store.MaxLargeArtifactBytes + 1024}, -1, nil)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked native over 512 MiB = %d: %s", rec.Code, rec.Body)
	}
	if len(u.index.rows) != 0 {
		t.Fatal("an oversize upload was bound")
	}
}

func TestArtifactUploadValidatorRejectsNonELFNative(t *testing.T) {
	validators := map[string]ArtifactValidator{ArtifactKindNative: fakeELFValidator}
	u := newUploadServer(t, []string{"artifact.native.write"}, "ns1", validators)

	script := []byte("#!/bin/sh\nrm -rf /\n" + strings.Repeat("x", 1<<20))
	rec := u.postBytes("filename=evil.sh&kind=native", script)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("non-ELF native = %d: %s", rec.Code, rec.Body)
	}
	if env := decodeUpload(t, rec); env.Code != "artifact_invalid" || !strings.Contains(env.Message, "ELF") {
		t.Fatalf("error = %+v", env)
	}
	if len(u.index.rows) != 0 {
		t.Fatal("a rejected upload was bound")
	}
	if _, err := u.as.Stat(context.Background(), digestOf(script)); err == nil {
		t.Fatal("a rejected upload's bytes were stored")
	}

	// Empty and tiny bodies.
	if rec := u.postBytes("filename=e&kind=native", []byte{}); rec.Code != http.StatusBadRequest {
		t.Fatalf("empty body = %d", rec.Code)
	}
	if rec := u.postBytes("filename=e&kind=native", []byte("\x7fE")); rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("2-byte body = %d", rec.Code)
	}
	// The validator sees at most 64 KiB.
	var seen int
	spy := map[string]ArtifactValidator{ArtifactKindNative: func(head []byte) error { seen = len(head); return nil }}
	u2 := newUploadServer(t, []string{"artifact.native.write"}, "ns1", spy)
	if rec := u2.postBytes("filename=big&kind=native", elfLike(1<<20)); rec.Code != http.StatusCreated {
		t.Fatalf("spy upload = %d: %s", rec.Code, rec.Body)
	}
	if seen != artifactValidatorHeadBytes {
		t.Fatalf("validator saw %d bytes, want %d", seen, artifactValidatorHeadBytes)
	}
	// And the stored bytes are the whole body, not the remainder after the head.
	var buf bytes.Buffer
	if _, err := u2.as.Fetch(context.Background(), digestOf(elfLike(1<<20)), &buf); err != nil || buf.Len() != 1<<20 {
		t.Fatalf("stored body: len=%d err=%v", buf.Len(), err)
	}
}

// Without a validator a native upload is refused rather than stored unchecked.
func TestArtifactUploadNativeFailsClosedWithoutValidator(t *testing.T) {
	u := newUploadServer(t, []string{"artifact.native.write"}, "ns1", nil)
	rec := u.postBytes("filename=tool&kind=native", elfLike(100))
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("native with no validator = %d: %s", rec.Code, rec.Body)
	}
}

func TestArtifactUploadParameterAndErrorShapes(t *testing.T) {
	u := newUploadServer(t, []string{"artifact.write"}, "ns1", nil)
	cases := []struct {
		name  string
		query string
		ct    string
		want  int
		code  string
	}{
		{"bad kind", "filename=a&kind=elf", "", http.StatusBadRequest, "invalid_artifact_kind"},
		{"missing filename", "kind=script", "", http.StatusBadRequest, "invalid_filename"},
		{"path in filename", "filename=../../etc/passwd", "", http.StatusBadRequest, "invalid_filename"},
		{"reserved version", "filename=a&version=sha256-abc", "", http.StatusBadRequest, "invalid_version"},
		{"wrong content type", "filename=a", "application/json", http.StatusUnsupportedMediaType, "unsupported_media_type"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, "/v1/artifacts?"+tc.query, strings.NewReader("x"))
		if tc.ct != "" {
			req.Header.Set("Content-Type", tc.ct)
		}
		rec := httptest.NewRecorder()
		u.mux.ServeHTTP(rec, req)
		if rec.Code != tc.want || decodeUpload(t, rec).Code != tc.code {
			t.Errorf("%s: %d %s, want %d %s", tc.name, rec.Code, rec.Body, tc.want, tc.code)
		}
		// Errors never echo server paths.
		if strings.Contains(rec.Body.String(), "/tmp") || strings.Contains(rec.Body.String(), "/var/") {
			t.Errorf("%s: error body leaks a path: %s", tc.name, rec.Body)
		}
	}
}

// A store failure is a generic 500: the driver text and paths stay in the log.
func TestArtifactUploadStoreFailureIsGeneric(t *testing.T) {
	m := newArtifactModule(store.NewArtifactStore(failingObjects{}, &memArtifactIndex{}))
	m.principalAuth = staticPrincipalAuth{principal: Principal{Subject: "u", Namespace: "ns1", Scopes: []string{"artifact.write"}}}
	m.authorizer = ScopeAuthorizer{}
	m.audit = NewInMemoryAuditSink()
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)
	req := httptest.NewRequest(http.MethodPost, "/v1/artifacts?filename=a.wasm", strings.NewReader("x"))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "SECRET-DSN") {
		t.Fatalf("backend error text reached the client: %s", rec.Body)
	}
}

type failingObjects struct{ objectstore.Store }

func (failingObjects) PutObject(context.Context, string, io.Reader, int64, objectstore.PutOptions) (*objectstore.Object, error) {
	return nil, errors.New("dial tcp user:SECRET-DSN@db:3306 /var/lib/x: refused")
}

// The large GET path: a native binary above 16 MiB is served by streaming.
func TestArtifactGetServesLargeNativeBinary(t *testing.T) {
	validators := map[string]ArtifactValidator{ArtifactKindNative: fakeELFValidator}
	u := newUploadServer(t, []string{"artifact.native.write", "artifact.read"}, "ns1", validators)
	big := elfLike(20 << 20)
	if rec := u.postBytes("filename=big&kind=native", big); rec.Code != http.StatusCreated {
		t.Fatalf("upload = %d: %s", rec.Code, rec.Body)
	}
	rec := httptest.NewRecorder()
	u.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/artifacts/"+digestOf(big), nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), big) {
		t.Fatalf("GET large = %d, %d bytes", rec.Code, rec.Body.Len())
	}
	if got := rec.Header().Get("Content-Length"); got != "20971520" {
		t.Fatalf("Content-Length = %q", got)
	}
}
