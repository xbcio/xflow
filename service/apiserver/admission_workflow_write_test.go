package apiserver

import "testing"

// TestAdmissionWorkflowWriteClass pins the dedicated class for definition
// writes, including the legacy bare-wrapper operation labels, without changing
// the existing execute/execution classes.
func TestAdmissionWorkflowWriteClass(t *testing.T) {
	for _, op := range []string{
		OpWorkflowRegister, OpWorkflowDefinitionUpdate,
		// Validation is read-only but deliberately charged here: a compile is
		// expensive and must not be a free oracle.
		OpWorkflowValidate,
		"register_workflow", "replace_workflow", "deregister_workflow", "rollback_workflow",
	} {
		class, covered := admissionRouteClass(op)
		if !covered || class != routeClassWorkflowWrite {
			t.Errorf("admissionRouteClass(%q) = (%q, %v), want (%q, true)", op, class, covered, routeClassWorkflowWrite)
		}
	}
	for _, op := range []string{OpWorkflowCreate, OpWorkflowInvoke} {
		class, covered := admissionRouteClass(op)
		if !covered || class != routeClassExecute {
			t.Errorf("admissionRouteClass(%q) = (%q, %v), want (%q, true)", op, class, covered, routeClassExecute)
		}
	}
	if class, covered := admissionRouteClass(OpExecutionCancel); !covered || class != routeClassExecution {
		t.Errorf("cancel class = (%q, %v), want (%q, true)", class, covered, routeClassExecution)
	}
	if _, covered := admissionRouteClass(OpWorkflowRead); covered {
		t.Error("a read operation was admitted as a covered mutation")
	}
}
