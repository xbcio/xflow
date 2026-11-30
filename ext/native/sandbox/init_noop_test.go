package sandbox

import (
	"os"
	"testing"
)

// In a normal process Init must return at once and leave the process as it was:
// it only takes over the re-executed bootstrap child.
func TestInitIsNoOpInNormalProcess(t *testing.T) {
	// TestMain already called Init without the process exiting; call it again to
	// prove repeated calls are harmless too.
	before := os.Environ()
	Init()
	Init()
	after := os.Environ()
	if len(before) != len(after) {
		t.Fatalf("Init changed the environment: %d -> %d entries", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("Init changed environment entry %d", i)
		}
	}
	if os.Getpid() <= 0 {
		t.Fatal("unreachable")
	}
}
