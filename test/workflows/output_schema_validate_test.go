package workflows_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestValidateDetectsBuiltinOutputFieldTypo proves the descriptor output-schema
// fallback reaches the validate endpoint: a reference to xflow.http's real
// status key written as statusCode is rejected even though the definition
// declares no output_schema of its own.
func TestValidateDetectsBuiltinOutputFieldTypo(t *testing.T) {
	mux := newEnforceAPIServer(t).Handler()

	validate := func(condition string) validateCorpusResponse {
		t.Helper()
		body := `{"name":"typo","nodes":[
			{"name":"fetch","type":"xflow.http","parameters":{"url":"https://example.com"}},
			{"name":"use","type":"xflow.if","parameters":{"condition":` + strconvQuote(condition) + `}}
		],"connections":{"fetch":{"main":{"targets":[{"node":"use"}]}}}}`
		req := httptest.NewRequest(http.MethodPost, "/v1/workflows/validate", strings.NewReader(body))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
		}
		var env struct {
			Data validateCorpusResponse `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatal(err)
		}
		return env.Data
	}

	bad := validate("$nodes['fetch'].statusCode == 200")
	if bad.Valid {
		t.Fatal("statusCode typo was accepted")
	}
	found := false
	for _, e := range bad.CompileErrors {
		if strings.Contains(e.Message, "statusCode") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no diagnostic names statusCode: %+v", bad.CompileErrors)
	}

	good := validate("$nodes['fetch'].status == 200")
	if !good.Valid {
		t.Fatalf("accurate status key was rejected: %+v", good.CompileErrors)
	}
}

func strconvQuote(s string) string {
	raw, _ := json.Marshal(s)
	return string(raw)
}
