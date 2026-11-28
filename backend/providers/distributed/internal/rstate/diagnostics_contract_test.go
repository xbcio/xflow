package rstate

import (
	"testing"

	"github.com/xbcio/xflow/backend/internal/statestoretest"
)

func TestRstateDiagnosticSnapshotContract(t *testing.T) {
	_, _, store := newMiniredisStore(t)
	statestoretest.RunDiagnosticSnapshotContract(t, rstateCapabilityManifest(), store)
}

func TestRstateChildExecutionContract(t *testing.T) {
	_, _, store := newMiniredisStore(t)
	statestoretest.RunChildExecutionContract(t, rstateCapabilityManifest(), store)
}
