package kafka

import (
	"math"
	"testing"
)

func TestEstimateReassignmentProgress(t *testing.T) {
	items := []PartitionReassignment{{Topic: "orders", Partition: 0, AddingReplicas: []int32{3, 4}, RemovingReplicas: []int32{1, 2}}}
	replicas := []BrokerLogDirectoryReplica{
		{BrokerID: 1, Topic: "orders", Partition: 0, SizeBytes: 1000},
		{BrokerID: 2, Topic: "orders", Partition: 0, SizeBytes: 900},
		{BrokerID: 3, Topic: "orders", Partition: 0, SizeBytes: 400},
		{BrokerID: 4, Topic: "orders", Partition: 0, SizeBytes: 600},
	}
	result := estimateReassignmentProgress(items, replicas)[0]
	if !result.ProgressAvailable || result.ProgressPercent != 50 || result.CopiedBytes != 1000 || result.EstimatedBytes != 2000 {
		t.Fatalf("progress = %#v", result)
	}
}

func TestEstimateReassignmentProgressRequiresEveryTargetAndClampsActiveProgress(t *testing.T) {
	base := PartitionReassignment{Topic: "orders", Partition: 0, AddingReplicas: []int32{3}, RemovingReplicas: []int32{1}}
	missing := estimateReassignmentProgress([]PartitionReassignment{base}, []BrokerLogDirectoryReplica{{BrokerID: 1, Topic: "orders", Partition: 0, SizeBytes: 100}})[0]
	if missing.ProgressAvailable {
		t.Fatalf("missing target progress = %#v", missing)
	}
	clamped := estimateReassignmentProgress([]PartitionReassignment{base}, []BrokerLogDirectoryReplica{
		{BrokerID: 1, Topic: "orders", Partition: 0, SizeBytes: 100},
		{BrokerID: 3, Topic: "orders", Partition: 0, SizeBytes: 120},
	})[0]
	if !clamped.ProgressAvailable || clamped.ProgressPercent != 99 {
		t.Fatalf("clamped progress = %#v", clamped)
	}
}

func TestEstimateReassignmentProgressRejectsZeroAndOverflowingSnapshots(t *testing.T) {
	base := PartitionReassignment{Topic: "orders", Partition: 0, AddingReplicas: []int32{3}, RemovingReplicas: []int32{1}}
	zero := estimateReassignmentProgress([]PartitionReassignment{base}, []BrokerLogDirectoryReplica{
		{BrokerID: 1, Topic: "orders", Partition: 0, SizeBytes: 100},
		{BrokerID: 3, Topic: "orders", Partition: 0, SizeBytes: 0},
	})[0]
	if zero.ProgressAvailable {
		t.Fatalf("zero target progress = %#v", zero)
	}

	overflowBase := base
	overflowBase.AddingReplicas = []int32{3, 4}
	overflow := estimateReassignmentProgress([]PartitionReassignment{overflowBase}, []BrokerLogDirectoryReplica{
		{BrokerID: 1, Topic: "orders", Partition: 0, SizeBytes: math.MaxInt64},
		{BrokerID: 3, Topic: "orders", Partition: 0, SizeBytes: 1},
		{BrokerID: 4, Topic: "orders", Partition: 0, SizeBytes: 1},
	})[0]
	if overflow.ProgressAvailable {
		t.Fatalf("overflowing estimate = %#v", overflow)
	}
}

func TestEstimateReassignmentProgressKeepsUnavailableRowsIndependent(t *testing.T) {
	rows := estimateReassignmentProgress([]PartitionReassignment{
		{Topic: "orders", Partition: 0, AddingReplicas: []int32{2}, RemovingReplicas: []int32{1}},
		{Topic: "orders", Partition: 1, AddingReplicas: []int32{3}, RemovingReplicas: []int32{1}},
	}, []BrokerLogDirectoryReplica{
		{BrokerID: 1, Topic: "orders", Partition: 0, SizeBytes: 100},
		{BrokerID: 2, Topic: "orders", Partition: 0, SizeBytes: 50},
		{BrokerID: 1, Topic: "orders", Partition: 1, SizeBytes: 100},
	})
	if !rows[0].ProgressAvailable || rows[0].ProgressPercent != 50 {
		t.Fatalf("available row = %#v", rows[0])
	}
	if rows[1].ProgressAvailable {
		t.Fatalf("missing-target row = %#v", rows[1])
	}
}

func TestReassignmentProgressBrokerIDsAreUniqueAndSorted(t *testing.T) {
	ids := reassignmentProgressBrokerIDs([]PartitionReassignment{
		{AddingReplicas: []int32{3, 2}, RemovingReplicas: []int32{1}},
		{AddingReplicas: []int32{2}, RemovingReplicas: []int32{4, 1}},
	})
	want := []int32{1, 2, 3, 4}
	if len(ids) != len(want) {
		t.Fatalf("ids = %#v", ids)
	}
	for index := range want {
		if ids[index] != want[index] {
			t.Fatalf("ids = %#v", ids)
		}
	}
}
