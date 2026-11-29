package main

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func fastWaitBackoff(t *testing.T) {
	t.Helper()
	oldInitial, oldMax := waitRetryInitial, waitRetryMax
	waitRetryInitial, waitRetryMax = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { waitRetryInitial, waitRetryMax = oldInitial, oldMax })
}

func TestWaitForRunRetriesTransientError(t *testing.T) {
	testEnv(t)
	fastWaitBackoff(t)
	var calls atomic.Int32
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			writeErrorEnvelope(w, http.StatusServiceUnavailable, "unavailable", "try later")
			return
		}
		writeEnvelope(w, 200, map[string]any{"execution_id": "run-1", "status": "success"})
	})
	code, stdout, stderr := runCmd(t, "", "run", "wait", "run-1", "--api", srv.URL, "--timeout", "10s")
	if code != exitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if calls.Load() != 2 || !strings.Contains(stdout, "success") {
		t.Fatalf("calls=%d stdout=%s", calls.Load(), stdout)
	}
}

func TestWaitForRunDoesNotRetryPermanentError(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   int
	}{{http.StatusBadRequest, exitUsage}, {http.StatusNotFound, exitNotFound}} {
		testEnv(t)
		fastWaitBackoff(t)
		var calls atomic.Int32
		srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			writeErrorEnvelope(w, tc.status, "bad", "nope")
		})
		code, _, stderr := runCmd(t, "", "run", "wait", "run-1", "--api", srv.URL, "--timeout", "10s")
		if code != tc.code || calls.Load() != 1 {
			t.Fatalf("status %d: code=%d calls=%d stderr=%s", tc.status, code, calls.Load(), stderr)
		}
	}
}

func TestWaitForRunTimesOutWhileRetrying(t *testing.T) {
	testEnv(t)
	fastWaitBackoff(t)
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		writeErrorEnvelope(w, http.StatusServiceUnavailable, "unavailable", "down")
	})
	code, stdout, _ := runCmd(t, "", "run", "wait", "run-1", "--api", srv.URL, "--timeout", "100ms")
	if code != exitWaitTimeout || !strings.Contains(stdout, "timed_out") {
		t.Fatalf("code=%d stdout=%s", code, stdout)
	}
}

func waitServerURL(t *testing.T, status string) string {
	t.Helper()
	srv := serverWithToken(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/execute"):
			writeEnvelope(w, 201, map[string]any{"execution_id": "run-1", "status": "queued"})
		case strings.HasSuffix(r.URL.Path, "/wait"):
			writeEnvelope(w, 200, map[string]any{"execution_id": "run-1", "status": status})
		default:
			writeErrorEnvelope(w, 404, "not_found", "missing")
		}
	})
	return srv.URL
}

func TestRunWaitExitStatus(t *testing.T) {
	cases := []struct {
		name   string
		status string
		args   []string
		want   int
	}{
		{"failed", "failed", nil, exitRunFailed},
		{"canceled", "canceled", nil, exitRunFailed},
		{"timeout", "timeout", nil, exitRunFailed},
		{"success", "success", nil, exitOK},
		{"suspended is not a failure", "running", []string{"--until", "suspended"}, exitOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			testEnv(t)
			u := waitServerURL(t, tc.status)
			args := append([]string{"run", "wait", "run-1", "--api", u, "--exit-status"}, tc.args...)
			code, stdout, stderr := runCmd(t, "", args...)
			if code != tc.want {
				t.Fatalf("code=%d want %d stderr=%s", code, tc.want, stderr)
			}
			if !strings.Contains(stdout, tc.status) {
				t.Fatalf("stdout=%s", stdout)
			}
			if tc.want == exitRunFailed && !strings.Contains(stderr, "execution_not_successful") {
				t.Fatalf("stderr=%s", stderr)
			}
		})
	}
}

func TestWorkflowRunExitStatus(t *testing.T) {
	testEnv(t)
	u := waitServerURL(t, "failed")
	code, _, stderr := runCmd(t, "", "workflow", "run", "wf1", "--api", u, "--exit-status")
	if code != exitUsage || !strings.Contains(stderr, "--wait") {
		t.Fatalf("without --wait: code=%d stderr=%s", code, stderr)
	}
	code, stdout, stderr := runCmd(t, "", "workflow", "run", "wf1", "--api", u, "--wait", "5s", "--exit-status")
	if code != exitRunFailed || !strings.Contains(stdout, "failed") {
		t.Fatalf("failed: code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	u = waitServerURL(t, "success")
	if code, _, stderr := runCmd(t, "", "workflow", "run", "wf1", "--api", u, "--wait", "5s", "--exit-status"); code != exitOK {
		t.Fatalf("success: code=%d stderr=%s", code, stderr)
	}
}
