package storage

import "testing"

func TestOperationStatusTransitionsProtectTerminalRecords(t *testing.T) {
	allowed := [][2]OperationStatus{
		{OperationRequested, OperationRunning},
		{OperationRunning, OperationSubmitted},
		{OperationSubmitted, OperationSucceeded},
		{OperationOutcomeUnknown, OperationReconciled},
	}
	for _, transition := range allowed {
		if !validOperationTransition(transition[0], transition[1]) {
			t.Fatalf("expected transition %s -> %s", transition[0], transition[1])
		}
	}
	for _, transition := range [][2]OperationStatus{
		{OperationSucceeded, OperationRunning},
		{OperationFailed, OperationSucceeded},
		{OperationOutcomeUnknown, OperationRunning},
		{OperationSubmitted, OperationReconciled},
	} {
		if validOperationTransition(transition[0], transition[1]) {
			t.Fatalf("unexpected transition %s -> %s", transition[0], transition[1])
		}
	}
}

func TestValidateNewOperationRequiresDurableIdentity(t *testing.T) {
	operation := OperationRecord{ID: "op-1", PrincipalSource: "local-root", PrincipalID: "root", ClusterID: "local", Operation: "partition_reassignment.alter"}
	if err := validateNewOperation(operation); err != nil {
		t.Fatalf("validate operation: %v", err)
	}
	operation.Status = OperationRunning
	if err := validateNewOperation(operation); err == nil {
		t.Fatal("expected non-requested initial state rejection")
	}
}
