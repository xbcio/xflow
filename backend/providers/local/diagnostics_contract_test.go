package local

import (
	"testing"

	"github.com/xbcio/xflow/backend/internal/statestoretest"
)

func TestMemoryDiagnosticSnapshotContract(t *testing.T) {
	statestoretest.RunDiagnosticSnapshotContract(t, memoryCapabilityManifest(), New().State())
}

func TestMemoryChildExecutionContract(t *testing.T) {
	statestoretest.RunChildExecutionContract(t, memoryCapabilityManifest(), New().State())
}
