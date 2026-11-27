package apiserver

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/xbcio/xflow/service/crypto/supplyenc"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/memstore"
)

// newEncryptedSupplyTestServer mirrors newSupplyTestServer
// (supply_endpoint_test.go:16) and additionally installs an encryptor, which
// that helper's signature does not expose.
func newEncryptedSupplyTestServer(t *testing.T, key *supplyenc.Key) (*http.ServeMux, *memstore.Store) {
	t.Helper()
	st := memstore.New()
	m := newSupplyModule(st)
	m.principalAuth = staticPrincipalAuth{principal: Principal{
		Subject: "test-user", Namespace: "ns1", Scopes: []string{"supply.write", "supply.read"},
	}}
	m.authorizer = ScopeAuthorizer{}
	m.audit = NewInMemoryAuditSink()
	m.encryptor = fixedEncryptor{key: key}
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)
	return mux, st
}

type fixedEncryptor struct{ key *supplyenc.Key }

func (f fixedEncryptor) Encrypt(plaintext []byte) ([]byte, error) {
	return supplyenc.Encrypt(f.key, plaintext)
}

// putSupplyForTest seeds content directly through the store — the HTTP write
// verb (PUT /v1/supplies/{name}) is sealed (Z.5), so tests seed the same way
// the SDK's sole write path (sdk/xflow.Server.UpdateSupply) would.
func putSupplyForTest(t *testing.T, supplies *memstore.Store, content []byte) {
	t.Helper()
	if _, err := supplies.PutSupply(context.Background(), &store.SupplyResource{
		Namespace: "ns1", Name: "rules", Content: content, ContentType: "application/json",
	}, nil); err != nil {
		t.Fatalf("seed PutSupply: %v", err)
	}
}

// runner 带 Accept: application/x-xflow-encrypted 时，响应体必须是密文，
// 且必须能用注册时下发的那把 key 解开。这是「传输加密真的发生了」的直接
// 证据 —— round trip 成功不足以证明，明文直通也会 round trip 成功。
func TestSupplyGETReturnsCiphertextWhenRequested(t *testing.T) {
	key, err := supplyenc.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	mux, supplies := newEncryptedSupplyTestServer(t, key)
	plain := []byte(`{"rules":[{"field":"authorization","action":"redact"}]}`)
	putSupplyForTest(t, supplies, plain)

	req := httptest.NewRequest(http.MethodGet, "/v1/supplies/rules", nil)
	req.Header.Set("Accept", AcceptEncrypted)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET = %d", rec.Code)
	}
	body := rec.Body.Bytes()
	if bytes.Contains(body, []byte("authorization")) {
		t.Fatal("the response body contains plaintext; nothing was encrypted")
	}
	got, err := supplyenc.NewKeyring(key).Decrypt(body)
	if err != nil {
		t.Fatalf("decrypt response with the delivered key: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Errorf("decrypted body = %q, want %q", got, plain)
	}
}

// RequireEncryptedAccept is the operator's no-plaintext guarantee: a request
// that does not ask for ciphertext is refused before content is read, rather
// than silently served in the clear.
func TestSupplyGETRequiresEncryptedAcceptWhenConfigured(t *testing.T) {
	key, err := supplyenc.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	st := memstore.New()
	m := newSupplyModule(st)
	m.principalAuth = staticPrincipalAuth{principal: Principal{
		Subject: "test-user", Namespace: "ns1", Scopes: []string{"supply.read"},
	}}
	m.authorizer = ScopeAuthorizer{}
	m.audit = NewInMemoryAuditSink()
	m.encryptor = fixedEncryptor{key: key}
	m.RequireEncryptedAccept = true
	mux := http.NewServeMux()
	m.RegisterHTTP(mux)

	plain := []byte(`{"secret":"must-not-leak"}`)
	if _, err := st.PutSupply(context.Background(), &store.SupplyResource{
		Namespace: "ns1", Name: "rules", Content: plain, ContentType: "application/json",
	}, nil); err != nil {
		t.Fatalf("seed: %v", err)
	}

	without := httptest.NewRecorder()
	mux.ServeHTTP(without, httptest.NewRequest(http.MethodGet, "/v1/supplies/rules", nil))
	if without.Code != http.StatusNotAcceptable {
		t.Fatalf("GET without Accept = %d, want 406", without.Code)
	}
	if bytes.Contains(without.Body.Bytes(), plain) {
		t.Fatal("refused request still returned plaintext")
	}

	with := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/supplies/rules", nil)
	req.Header.Set("Accept", AcceptEncrypted)
	mux.ServeHTTP(with, req)
	if with.Code != http.StatusOK {
		t.Fatalf("GET with Accept = %d, want 200", with.Code)
	}
	if bytes.Contains(with.Body.Bytes(), plain) {
		t.Fatal("encrypted response carried plaintext")
	}
}

// 不带 Accept 的调用方必须继续拿到明文，否则老 runner 在升级瞬间全部失效。
func TestSupplyGETStaysPlaintextWithoutAcceptHeader(t *testing.T) {
	key, err := supplyenc.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	mux, supplies := newEncryptedSupplyTestServer(t, key)
	plain := []byte(`{"rules":[1]}`)
	putSupplyForTest(t, supplies, plain)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/supplies/rules", nil))

	if !bytes.Equal(rec.Body.Bytes(), plain) {
		t.Errorf("a client that did not ask for encryption received %q, want the plaintext %q",
			rec.Body.Bytes(), plain)
	}
}
