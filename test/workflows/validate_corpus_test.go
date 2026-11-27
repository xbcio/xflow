package workflows_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// validateCorpusResponse mirrors the fields this test needs from the private
// apiserver DTO. Only errors matter: a warning does not invalidate a sample.
type validateCorpusResponse struct {
	Valid         bool `json:"valid"`
	CompileErrors []struct {
		Code    string `json:"code"`
		Node    string `json:"node"`
		Message string `json:"message"`
	} `json:"compile_errors"`
	ParamIssues []struct {
		Node    string `json:"node"`
		Path    string `json:"path"`
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"param_issues"`
}

// TestDSLSamplesPassValidateEndpoint is the strict counterpart to
// TestDSLSamplesRegisterUnderEnforce: every shipped sample must be valid under
// the same checks an agent gets from POST /v1/workflows/validate, including
// closed-object unknown_field checks and the AST expression names.
func TestDSLSamplesPassValidateEndpoint(t *testing.T) {
	srv := newEnforceAPIServer(t)
	mux := srv.Handler()

	paths, err := filepath.Glob(filepath.Join("..", "..", "docs", "dsl-samples", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("no DSL samples found")
	}
	for _, path := range paths {
		name := filepath.Base(path)
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/workflows/validate", strings.NewReader(string(raw)))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
			}
			var env struct {
				Data validateCorpusResponse `json:"data"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !env.Data.Valid {
				t.Fatalf("sample invalid: compile_errors=%+v param_issues=%+v", env.Data.CompileErrors, env.Data.ParamIssues)
			}
		})
	}
}
