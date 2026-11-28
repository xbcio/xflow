package memstore_test

import (
	"testing"
	"time"

	"github.com/xbcio/xflow/store/memstore"
	"github.com/xbcio/xflow/store/storetest"
)

func TestWorkflowDraftContract(t *testing.T) {
	storetest.WorkflowDraftContract(t, memstore.New(), "memdraft"+time.Now().Format("150405"))
}
