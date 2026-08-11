package kafka

import (
	"fmt"
	"sort"
	"strings"
)

func BuildPartitionReassignmentPlan(req PartitionReassignmentRequest, brokerIDs []int32) (PartitionReassignmentPlan, error) {
	topic := strings.TrimSpace(req.Topic)
	if topic == "" {
		return PartitionReassignmentPlan{}, fmt.Errorf("partition reassignment topic is required")
	}
	if len(req.Changes) == 0 {
		return PartitionReassignmentPlan{}, fmt.Errorf("partition reassignment requires at least one partition change")
	}

	var knownBrokers map[int32]struct{}
	if brokerIDs != nil {
		knownBrokers = make(map[int32]struct{}, len(brokerIDs))
		for _, brokerID := range brokerIDs {
			if brokerID < 0 {
				return PartitionReassignmentPlan{}, fmt.Errorf("known broker id must be zero or greater: %d", brokerID)
			}
			knownBrokers[brokerID] = struct{}{}
		}
	}

	seenPartitions := make(map[int32]struct{}, len(req.Changes))
	changes := make([]PartitionReassignmentPlanChange, 0, len(req.Changes))
	for _, change := range req.Changes {
		if change.Partition < 0 {
			return PartitionReassignmentPlan{}, fmt.Errorf("partition id must be zero or greater: %d", change.Partition)
		}
		if _, ok := seenPartitions[change.Partition]; ok {
			return PartitionReassignmentPlan{}, fmt.Errorf("partition %d is listed more than once", change.Partition)
		}
		seenPartitions[change.Partition] = struct{}{}

		if len(change.TargetReplicas) == 0 {
			return PartitionReassignmentPlan{}, fmt.Errorf("partition %d target replicas are required", change.Partition)
		}
		if err := validateReassignmentReplicas(change.Partition, change.TargetReplicas, knownBrokers); err != nil {
			return PartitionReassignmentPlan{}, err
		}
		if int32SlicesEqual(change.CurrentReplicas, change.TargetReplicas) {
			return PartitionReassignmentPlan{}, fmt.Errorf("partition %d target replicas match current replicas", change.Partition)
		}

		changes = append(changes, PartitionReassignmentPlanChange{
			Partition:        change.Partition,
			CurrentReplicas:  cloneInt32s(change.CurrentReplicas),
			TargetReplicas:   cloneInt32s(change.TargetReplicas),
			AddingReplicas:   addingReplicas(change.CurrentReplicas, change.TargetReplicas),
			RemovingReplicas: removingReplicas(change.CurrentReplicas, change.TargetReplicas),
		})
	}

	sort.Slice(changes, func(i, j int) bool {
		return changes[i].Partition < changes[j].Partition
	})

	return PartitionReassignmentPlan{
		Topic:   topic,
		Changes: changes,
	}, nil
}

func DensePartitionAssignment(plan PartitionReassignmentPlan, currentByPartition map[int32][]int32) ([][]int32, error) {
	topic := strings.TrimSpace(plan.Topic)
	if topic == "" {
		return nil, fmt.Errorf("partition reassignment topic is required")
	}
	if len(plan.Changes) == 0 {
		return nil, fmt.Errorf("partition reassignment requires at least one partition change")
	}

	targetByPartition := make(map[int32][]int32, len(plan.Changes))
	maxPartition := int32(-1)
	for _, change := range plan.Changes {
		if change.Partition < 0 {
			return nil, fmt.Errorf("partition id must be zero or greater: %d", change.Partition)
		}
		if _, ok := targetByPartition[change.Partition]; ok {
			return nil, fmt.Errorf("partition %d is listed more than once", change.Partition)
		}
		if len(change.TargetReplicas) == 0 {
			return nil, fmt.Errorf("partition %d target replicas are required", change.Partition)
		}
		targetByPartition[change.Partition] = cloneInt32s(change.TargetReplicas)
		if change.Partition > maxPartition {
			maxPartition = change.Partition
		}
	}
	for partition := range currentByPartition {
		if partition > maxPartition {
			maxPartition = partition
		}
	}
	if maxPartition < 0 {
		return nil, fmt.Errorf("current topic partition metadata is required")
	}

	assignment := make([][]int32, maxPartition+1)
	for partition := int32(0); partition <= maxPartition; partition++ {
		current, ok := currentByPartition[partition]
		if !ok {
			return nil, fmt.Errorf("current replicas are missing for partition %d", partition)
		}
		assignment[partition] = cloneInt32s(current)
	}
	for partition, target := range targetByPartition {
		assignment[partition] = cloneInt32s(target)
	}
	return assignment, nil
}

func DenseCancelPartitionAssignment(request CancelPartitionReassignmentsRequest, currentByPartition map[int32][]int32) ([][]int32, error) {
	selected, maxPartition, err := validateCancelPartitionReassignmentsRequest(request)
	if err != nil {
		return nil, err
	}
	for partition := range currentByPartition {
		if partition > maxPartition {
			maxPartition = partition
		}
	}
	if maxPartition < 0 {
		return nil, fmt.Errorf("current topic partition metadata is required")
	}

	assignment := make([][]int32, maxPartition+1)
	for partition := int32(0); partition <= maxPartition; partition++ {
		if _, cancel := selected[partition]; cancel {
			assignment[partition] = nil
			continue
		}
		current, ok := currentByPartition[partition]
		if !ok {
			return nil, fmt.Errorf("current replicas are missing for partition %d", partition)
		}
		assignment[partition] = cloneInt32s(current)
	}
	return assignment, nil
}

func validateCancelPartitionReassignmentsRequest(request CancelPartitionReassignmentsRequest) (map[int32]struct{}, int32, error) {
	topic := strings.TrimSpace(request.Topic)
	if topic == "" {
		return nil, 0, fmt.Errorf("partition reassignment topic is required")
	}
	if len(request.Partitions) == 0 {
		return nil, 0, fmt.Errorf("partition reassignment cancel requires at least one partition")
	}

	selected := make(map[int32]struct{}, len(request.Partitions))
	maxPartition := int32(-1)
	for _, partition := range request.Partitions {
		if partition < 0 {
			return nil, 0, fmt.Errorf("partition id must be zero or greater: %d", partition)
		}
		if _, ok := selected[partition]; ok {
			return nil, 0, fmt.Errorf("partition %d is listed more than once", partition)
		}
		selected[partition] = struct{}{}
		if partition > maxPartition {
			maxPartition = partition
		}
	}
	return selected, maxPartition, nil
}

func ValidateCancelPartitionReassignmentsRequest(request CancelPartitionReassignmentsRequest) error {
	_, _, err := validateCancelPartitionReassignmentsRequest(request)
	return err
}

func validateReassignmentReplicas(partition int32, replicas []int32, knownBrokers map[int32]struct{}) error {
	seen := make(map[int32]struct{}, len(replicas))
	for _, brokerID := range replicas {
		if brokerID < 0 {
			return fmt.Errorf("partition %d target broker id must be zero or greater: %d", partition, brokerID)
		}
		if _, ok := seen[brokerID]; ok {
			return fmt.Errorf("partition %d target replicas contain duplicate broker id %d", partition, brokerID)
		}
		seen[brokerID] = struct{}{}
		if knownBrokers != nil {
			if _, ok := knownBrokers[brokerID]; !ok {
				return fmt.Errorf("partition %d target replicas contain unknown broker id %d", partition, brokerID)
			}
		}
	}
	return nil
}

func addingReplicas(current, target []int32) []int32 {
	currentSet := make(map[int32]struct{}, len(current))
	for _, brokerID := range current {
		currentSet[brokerID] = struct{}{}
	}
	var added []int32
	for _, brokerID := range target {
		if _, ok := currentSet[brokerID]; !ok {
			added = append(added, brokerID)
		}
	}
	return added
}

func removingReplicas(current, target []int32) []int32 {
	targetSet := make(map[int32]struct{}, len(target))
	for _, brokerID := range target {
		targetSet[brokerID] = struct{}{}
	}
	var removed []int32
	for _, brokerID := range current {
		if _, ok := targetSet[brokerID]; !ok {
			removed = append(removed, brokerID)
		}
	}
	return removed
}

func int32SlicesEqual(left, right []int32) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func cloneInt32s(values []int32) []int32 {
	if len(values) == 0 {
		return nil
	}
	cloned := make([]int32, len(values))
	copy(cloned, values)
	return cloned
}
