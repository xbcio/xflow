package apiserver

import (
	"net/http"
	"testing"
	"time"
)

// deadlineWriter is a ResponseWriter carrying the optional SetWriteDeadline
// capability. http.ResponseController reaches it only through Unwrap.
type deadlineWriter struct {
	header   http.Header
	deadline time.Time
	set      bool
}

func (w *deadlineWriter) Header() http.Header { return w.header }

func (w *deadlineWriter) Write(b []byte) (int, error) { return len(b), nil }

func (w *deadlineWriter) WriteHeader(int) {}

func (w *deadlineWriter) SetWriteDeadline(t time.Time) error {
	w.deadline = t
	w.set = true
	return nil
}

// TestStatusRecorderUnwrapsForResponseController proves that a mutating route's
// response writer stays reachable by http.ResponseController, which is what
// lets a ?wait= handler clear the server's default write deadline.
func TestStatusRecorderUnwrapsForResponseController(t *testing.T) {
	underlying := &deadlineWriter{header: make(http.Header)}
	rec := &statusRecorder{ResponseWriter: underlying}

	want := time.Now().Add(time.Minute)
	if err := http.NewResponseController(rec).SetWriteDeadline(want); err != nil {
		t.Fatalf("SetWriteDeadline through statusRecorder: %v", err)
	}
	if !underlying.set {
		t.Fatal("underlying writer's SetWriteDeadline was not called")
	}
	if !underlying.deadline.Equal(want) {
		t.Fatalf("deadline = %v, want %v", underlying.deadline, want)
	}

	// Clearing the deadline (the ?wait= path) must also reach the writer.
	if err := http.NewResponseController(rec).SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("clear write deadline through statusRecorder: %v", err)
	}
	if !underlying.deadline.IsZero() {
		t.Fatalf("deadline = %v, want zero", underlying.deadline)
	}
}
