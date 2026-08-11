package operations

import (
	"encoding/json"
	"sort"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func activeReassignmentTargets(active []kafka.PartitionReassignment, target reassignmentTarget) []kafka.PartitionReassignment {
	selected := map[int32]struct{}{}
	for _, change := range target.Changes {
		selected[change.Partition] = struct{}{}
	}
	for _, partition := range target.Partitions {
		selected[partition] = struct{}{}
	}
	var result []kafka.PartitionReassignment
	for _, item := range active {
		if item.Topic == target.Topic {
			if _, ok := selected[item.Partition]; ok {
				result = append(result, item)
			}
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Partition < result[j].Partition })
	return result
}

func reassignmentReachedTarget(topic kafka.TopicDetail, changes []kafka.PartitionReassignmentPlanChange) bool {
	current := map[int32][]int32{}
	for _, partition := range topic.Partitions {
		current[partition.ID] = partition.Replicas
	}
	for _, change := range changes {
		if !equalInt32(current[change.Partition], change.TargetReplicas) {
			return false
		}
	}
	return len(changes) > 0
}

func equalInt32(left, right []int32) bool {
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

func equalReassignmentPlans(left, right kafka.PartitionReassignmentPlan) bool {
	if left.Topic != right.Topic || len(left.Changes) != len(right.Changes) {
		return false
	}
	for i := range left.Changes {
		if left.Changes[i].Partition != right.Changes[i].Partition || !equalInt32(left.Changes[i].CurrentReplicas, right.Changes[i].CurrentReplicas) || !equalInt32(left.Changes[i].TargetReplicas, right.Changes[i].TargetReplicas) {
			return false
		}
	}
	return true
}

func operationSummary(result kafka.OperationResult) any {
	type target struct {
		Type           string `json:"type"`
		Name           string `json:"name,omitempty"`
		Topic          string `json:"topic,omitempty"`
		Partition      *int32 `json:"partition,omitempty"`
		Status         string `json:"status"`
		ErrorCode      string `json:"error_code,omitempty"`
		Retriable      bool   `json:"retriable,omitempty"`
		OutcomeUnknown bool   `json:"outcome_unknown,omitempty"`
	}
	summary := struct {
		Operation string   `json:"operation"`
		Status    string   `json:"status"`
		Targets   []target `json:"targets"`
	}{Operation: result.Operation, Status: string(result.Status)}
	for _, item := range result.Targets {
		mapped := target{Type: item.Target.Type, Name: item.Target.Name, Topic: item.Target.Topic, Status: string(item.Status)}
		if item.Target.HasPartition {
			value := item.Target.Partition
			mapped.Partition = &value
		}
		if item.Error != nil {
			mapped.ErrorCode = string(item.Error.Code)
			mapped.Retriable = item.Error.Retriable
			mapped.OutcomeUnknown = item.Error.OutcomeUnknown
		}
		summary.Targets = append(summary.Targets, mapped)
	}
	return summary
}

func operationResultFromSummary(raw string) kafka.OperationResult {
	type target struct {
		Type           string `json:"type"`
		Name           string `json:"name"`
		Topic          string `json:"topic"`
		Status         string `json:"status"`
		ErrorCode      string `json:"error_code"`
		Partition      *int32 `json:"partition"`
		Retriable      bool   `json:"retriable"`
		OutcomeUnknown bool   `json:"outcome_unknown"`
	}
	var summary struct {
		Operation string   `json:"operation"`
		Status    string   `json:"status"`
		Targets   []target `json:"targets"`
	}
	if json.Unmarshal([]byte(raw), &summary) != nil {
		return kafka.OperationResult{}
	}
	result := kafka.OperationResult{Operation: summary.Operation, Status: kafka.OperationStatus(summary.Status)}
	for _, item := range summary.Targets {
		mapped := kafka.TargetResult{Target: kafka.OperationTarget{Type: item.Type, Name: item.Name, Topic: item.Topic}, Status: kafka.OperationStatus(item.Status)}
		if item.Partition != nil {
			mapped.Target.Partition, mapped.Target.HasPartition = *item.Partition, true
		}
		if item.ErrorCode != "" {
			mapped.Error = &kafka.OperationError{Code: kafka.ErrorCode(item.ErrorCode), Operation: summary.Operation, Target: mapped.Target, Retriable: item.Retriable, OutcomeUnknown: item.OutcomeUnknown}
		}
		result.Targets = append(result.Targets, mapped)
	}
	return result
}

func resultErrorCode(result kafka.OperationResult) kafka.ErrorCode {
	for _, item := range result.Targets {
		if item.Error != nil && item.Error.Code != "" {
			return item.Error.Code
		}
	}
	return kafka.ErrorCodeInternal
}
