package sandbox

import (
	"os"
	"testing"
)

// setupIntegration is set by the native_sandbox integration tests to build the
// guest programs; it returns a cleanup func.
var setupIntegration func() func()

// TestMain must call Init: the sandbox re-executes the test binary as its
// bootstrap child.
func TestMain(m *testing.M) {
	Init()
	cleanup := func() {}
	if setupIntegration != nil {
		cleanup = setupIntegration()
	}
	code := m.Run()
	cleanup()
	os.Exit(code)
}
