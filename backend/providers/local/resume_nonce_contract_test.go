package local

import (
	"testing"

	"github.com/xbcio/xflow/backend/internal/statestoretest"
)

func TestMemoryResumeNonceContract(t *testing.T) {
	statestoretest.RunResumeNonceContract(t, memoryCapabilityManifest(), New().State())
}
