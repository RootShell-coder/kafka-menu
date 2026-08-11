package kafka

import (
	"strings"
	"testing"
)

func TestBuildPartitionReassignmentPlanComputesReplicaChanges(t *testing.T) {
	plan, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{
		Topic: " orders ",
		Changes: []PartitionReassignmentChange{
			{Partition: 1, CurrentReplicas: []int32{1, 2}, TargetReplicas: []int32{2, 3}},
			{Partition: 0, CurrentReplicas: []int32{1, 2}, TargetReplicas: []int32{2, 1}},
		},
	}, []int32{1, 2, 3})
	if err != nil {
		t.Fatalf("build partition reassignment plan: %v", err)
	}
	if plan.Topic != "orders" {
		t.Fatalf("unexpected topic: %q", plan.Topic)
	}
	if len(plan.Changes) != 2 {
		t.Fatalf("unexpected changes: %#v", plan.Changes)
	}
	if plan.Changes[0].Partition != 0 || len(plan.Changes[0].AddingReplicas) != 0 || len(plan.Changes[0].RemovingReplicas) != 0 {
		t.Fatalf("expected partition 0 replica order change without add/remove: %#v", plan.Changes[0])
	}
	if plan.Changes[1].Partition != 1 {
		t.Fatalf("expected partition 1 second after sorting: %#v", plan.Changes)
	}
	assertInt32Slice(t, plan.Changes[1].AddingReplicas, []int32{3})
	assertInt32Slice(t, plan.Changes[1].RemovingReplicas, []int32{1})
}

func TestBuildPartitionReassignmentPlanRejectsDuplicateTargetBroker(t *testing.T) {
	_, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{
		Topic: "orders",
		Changes: []PartitionReassignmentChange{
			{Partition: 0, CurrentReplicas: []int32{1, 2}, TargetReplicas: []int32{2, 2}},
		},
	}, []int32{1, 2, 3})
	if err == nil || !strings.Contains(err.Error(), "duplicate broker id 2") {
		t.Fatalf("expected duplicate broker error, got %v", err)
	}
}

func TestBuildPartitionReassignmentPlanRejectsUnknownBroker(t *testing.T) {
	_, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{
		Topic: "orders",
		Changes: []PartitionReassignmentChange{
			{Partition: 0, CurrentReplicas: []int32{1, 2}, TargetReplicas: []int32{2, 9}},
		},
	}, []int32{1, 2, 3})
	if err == nil || !strings.Contains(err.Error(), "unknown broker id 9") {
		t.Fatalf("expected unknown broker error, got %v", err)
	}
}

func TestBuildPartitionReassignmentPlanRejectsDuplicatePartition(t *testing.T) {
	_, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{
		Topic: "orders",
		Changes: []PartitionReassignmentChange{
			{Partition: 0, CurrentReplicas: []int32{1}, TargetReplicas: []int32{2}},
			{Partition: 0, CurrentReplicas: []int32{1}, TargetReplicas: []int32{3}},
		},
	}, []int32{1, 2, 3})
	if err == nil || !strings.Contains(err.Error(), "partition 0 is listed more than once") {
		t.Fatalf("expected duplicate partition error, got %v", err)
	}
}

func TestBuildPartitionReassignmentPlanRejectsUnchangedAssignment(t *testing.T) {
	_, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{
		Topic: "orders",
		Changes: []PartitionReassignmentChange{
			{Partition: 0, CurrentReplicas: []int32{1, 2}, TargetReplicas: []int32{1, 2}},
		},
	}, []int32{1, 2})
	if err == nil || !strings.Contains(err.Error(), "target replicas match current replicas") {
		t.Fatalf("expected unchanged assignment error, got %v", err)
	}
}

func TestDensePartitionAssignmentFillsUnchangedPartitions(t *testing.T) {
	assignment, err := DensePartitionAssignment(PartitionReassignmentPlan{
		Topic: "orders",
		Changes: []PartitionReassignmentPlanChange{{
			Partition:      2,
			TargetReplicas: []int32{3, 2},
		}},
	}, map[int32][]int32{
		0: {1, 2},
		1: {2, 1},
		2: {2, 3},
	})
	if err != nil {
		t.Fatalf("dense partition assignment: %v", err)
	}
	if len(assignment) != 3 {
		t.Fatalf("unexpected assignment: %#v", assignment)
	}
	assertInt32Slice(t, assignment[0], []int32{1, 2})
	assertInt32Slice(t, assignment[1], []int32{2, 1})
	assertInt32Slice(t, assignment[2], []int32{3, 2})
}

func TestDensePartitionAssignmentRejectsMissingCurrentPartition(t *testing.T) {
	_, err := DensePartitionAssignment(PartitionReassignmentPlan{
		Topic: "orders",
		Changes: []PartitionReassignmentPlanChange{{
			Partition:      2,
			TargetReplicas: []int32{3, 2},
		}},
	}, map[int32][]int32{
		0: {1, 2},
		2: {2, 3},
	})
	if err == nil || !strings.Contains(err.Error(), "current replicas are missing for partition 1") {
		t.Fatalf("expected missing current partition error, got %v", err)
	}
}

func TestDenseCancelPartitionAssignmentSetsSelectedPartitionsToNil(t *testing.T) {
	assignment, err := DenseCancelPartitionAssignment(CancelPartitionReassignmentsRequest{
		Topic:      "orders",
		Partitions: []int32{1, 3},
	}, map[int32][]int32{
		0: {1, 2},
		1: {2, 3},
		2: {3, 1},
		3: {1, 3},
	})
	if err != nil {
		t.Fatalf("dense cancel partition assignment: %v", err)
	}
	if len(assignment) != 4 {
		t.Fatalf("unexpected assignment: %#v", assignment)
	}
	assertInt32Slice(t, assignment[0], []int32{1, 2})
	if assignment[1] != nil {
		t.Fatalf("partition 1 should be nil cancel marker: %#v", assignment)
	}
	assertInt32Slice(t, assignment[2], []int32{3, 1})
	if assignment[3] != nil {
		t.Fatalf("partition 3 should be nil cancel marker: %#v", assignment)
	}
}

func TestDenseCancelPartitionAssignmentRejectsDuplicatePartition(t *testing.T) {
	_, err := DenseCancelPartitionAssignment(CancelPartitionReassignmentsRequest{
		Topic:      "orders",
		Partitions: []int32{1, 1},
	}, map[int32][]int32{0: {1}, 1: {2}})
	if err == nil || !strings.Contains(err.Error(), "partition 1 is listed more than once") {
		t.Fatalf("expected duplicate partition error, got %v", err)
	}
}

func TestValidateCancelPartitionReassignmentsRequestDoesNotRequireCurrentMetadata(t *testing.T) {
	err := ValidateCancelPartitionReassignmentsRequest(CancelPartitionReassignmentsRequest{
		Topic:      "orders",
		Partitions: []int32{2},
	})
	if err != nil {
		t.Fatalf("validate cancel reassignment request: %v", err)
	}
}

func assertInt32Slice(t *testing.T, got, want []int32) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("unexpected slice length: got %#v want %#v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("unexpected slice: got %#v want %#v", got, want)
		}
	}
}
