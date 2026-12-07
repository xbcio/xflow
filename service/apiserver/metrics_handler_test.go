package apiserver

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xbcio/xflow/observability/metrics"
)

func scrapeMetricsHandler(t *testing.T, srv *APIServer) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, err := io.ReadAll(rec.Result().Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return rec.Code, string(body)
}

// With the runner proxy on, the handler must serve the server's own series AND
// the inbox's, and must reach the same inbox the report endpoint writes to.
// The inbox's receive counter is written to the server's registry inside
// Accept, so it is visible on the very first scrape; a handler wired to a
// different inbox, or to the server registry alone, would not show it.
func TestMetricsHandlerMergesRunnerInboxWhenProxyEnabled(t *testing.T) {
	m := metrics.New()
	m.Inc("host_own_series_total", nil)

	srv, err := New(Config{Concurrency: 1, Metrics: m, EnableRunnerMetricsProxy: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	inbox := srv.cp.MetricsInbox()
	if inbox == nil {
		t.Fatal("MetricsInbox() = nil with EnableRunnerMetricsProxy set")
	}
	if err := inbox.Accept(t.Context(), "runner-a", []byte("opaque")); err != nil {
		t.Fatalf("Accept: %v", err)
	}

	code, body := scrapeMetricsHandler(t, srv)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", code, body)
	}
	if !strings.Contains(body, "host_own_series_total") {
		t.Errorf("server's own series missing from merged output:\n%s", body)
	}
	if !strings.Contains(body, `xflow_runner_metrics_received_total{runner_id="runner-a"}`) {
		t.Errorf("runner report not reflected in merged output:\n%s", body)
	}
}

// Without the proxy there is no inbox, so the handler serves the server's own
// registry alone and must not invent runner series.
func TestMetricsHandlerServesOwnMetricsOnlyWhenProxyDisabled(t *testing.T) {
	m := metrics.New()
	m.Inc("host_own_series_total", nil)

	srv, err := New(Config{Concurrency: 1, Metrics: m})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if srv.cp.MetricsInbox() != nil {
		t.Fatal("MetricsInbox() must be nil unless the proxy is enabled")
	}

	code, body := scrapeMetricsHandler(t, srv)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", code, body)
	}
	if !strings.Contains(body, "host_own_series_total") {
		t.Errorf("server's own series missing:\n%s", body)
	}
	if strings.Contains(body, "xflow_runner_metrics_") {
		t.Errorf("runner proxy series present with the proxy disabled:\n%s", body)
	}
}

// RunnerMetricsHandler must exclude the server's own series, and must say the
// proxy is off (503) rather than serve an empty 200 when it is.
func TestRunnerMetricsHandler(t *testing.T) {
	scrape := func(srv *APIServer) (int, string) {
		rec := httptest.NewRecorder()
		srv.RunnerMetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics/runners", nil))
		b, _ := io.ReadAll(rec.Result().Body)
		return rec.Code, string(b)
	}

	t.Run("proxy enabled serves runner series only", func(t *testing.T) {
		m := metrics.New()
		m.Inc("host_own_series_total", nil)
		srv, err := New(Config{Concurrency: 1, Metrics: m, EnableRunnerMetricsProxy: true})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := srv.cp.MetricsInbox().Accept(t.Context(), "runner-a", []byte("opaque")); err != nil {
			t.Fatalf("Accept: %v", err)
		}
		code, body := scrape(srv)
		if code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body: %s", code, body)
		}
		if strings.Contains(body, "host_own_series_total") {
			t.Errorf("server's own series leaked into the runner-only output:\n%s", body)
		}
	})

	t.Run("proxy disabled answers 503", func(t *testing.T) {
		srv, err := New(Config{Concurrency: 1, Metrics: metrics.New()})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		code, body := scrape(srv)
		if code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503; body: %s", code, body)
		}
	})
}
