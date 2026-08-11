package operations

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (m *ReassignmentManager) run() {
	defer m.wg.Done()
	m.reconcile(m.ctx)
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.reconcile(m.ctx)
		}
	}
}

func (m *ReassignmentManager) reconcile(ctx context.Context) {
	records, err := m.operations.ListRecoverableOperations(ctx, 500)
	if err != nil {
		return
	}
	for _, record := range records {
		if !managedOperation(record.Operation) {
			continue
		}
		m.reconcileOne(ctx, record)
	}
}

func managedOperation(operation string) bool {
	switch operation {
	case OperationReassignmentAlter, OperationReassignmentCancel,
		OperationPreferredLeader, OperationUncleanLeader, OperationClusterFeatures,
		OperationConsumerOffsetReset, OperationConsumerOffsetDelete,
		OperationConsumerGroupDelete, OperationConsumerRemoveMembers,
		OperationBrokerConfig, OperationTopicCreate, OperationTopicDelete,
		OperationTopicPartitions, OperationTopicConfig, OperationQuotaAlter,
		OperationACLCreate, OperationACLDelete, OperationSCRAMUpsert,
		OperationSCRAMDelete, OperationDeleteRecords, OperationMessageProduce,
		OperationMessageProduceBatch:
		return true
	default:
		return false
	}
}

func (m *ReassignmentManager) reconcileOne(ctx context.Context, record storage.OperationRecord) {
	if record.Operation == OperationQuotaAlter {
		m.reconcileQuota(ctx, record)
		return
	}
	if record.Operation == OperationACLCreate || record.Operation == OperationACLDelete {
		m.reconcileACL(ctx, record)
		return
	}
	if record.Operation == OperationSCRAMUpsert || record.Operation == OperationSCRAMDelete {
		m.reconcileSCRAM(ctx, record)
		return
	}
	if record.Operation == OperationDeleteRecords {
		m.reconcileDeleteRecords(ctx, record)
		return
	}
	if nonRepeatableOperation(record.Operation) {
		m.reconcileNonRepeatableMutation(record)
		return
	}
	var target reassignmentTarget
	if err := json.Unmarshal([]byte(record.TargetJSON), &target); err != nil {
		m.transition(record, storage.OperationFailed, "", "invalid durable reassignment target")
		return
	}
	if target.Kind == "preferred_leader" {
		m.reconcileLeaders(ctx, record, target, true)
		return
	}
	if target.Kind == "unclean_leader" {
		m.reconcileLeaders(ctx, record, target, false)
		return
	}
	if target.Kind == "cluster_features" {
		m.reconcileClusterFeatures(ctx, record, target)
		return
	}
	if strings.HasPrefix(target.Kind, "consumer_") {
		m.reconcileConsumerOperation(ctx, record, target)
		return
	}
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	active, err := m.kafka.ListPartitionReassignments(callCtx, cfg)
	cancel()
	if err != nil {
		return
	}
	selectedActive := activeReassignmentTargets(active, target)
	if len(selectedActive) > 0 {
		if record.Status != storage.OperationSubmitted {
			m.transition(record, storage.OperationSubmitted, marshalJSON(selectedActive), "")
		}
		return
	}
	if target.Kind == "cancel" {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"no selected reassignments remain"}`, "")
		return
	}
	callCtx, cancel = context.WithTimeout(ctx, m.timeout)
	details, err := m.kafka.DescribeTopics(callCtx, cfg, []string{target.Topic})
	cancel()
	if err != nil || len(details) == 0 {
		return
	}
	if reassignmentReachedTarget(details[0], target.Changes) {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"target replicas reached"}`, "")
		return
	}
	if time.Since(record.UpdatedAt) >= 2*m.interval {
		m.transitionAndAudit(record, storage.OperationFailed, "", "reassignment is no longer active and target replicas were not reached")
	}
}

func (m *ReassignmentManager) reconcileDeleteRecords(ctx context.Context, record storage.OperationRecord) {
	var target deleteRecordsTarget
	if json.Unmarshal([]byte(record.TargetJSON), &target) != nil || target.Topic == "" || len(target.Partitions) == 0 {
		m.transitionAndAudit(record, storage.OperationFailed, "", "invalid durable delete-records target")
		return
	}
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	result, err := m.kafka.DeleteRecords(callCtx, cfg, kafka.DeleteRecordsRequest{Topic: target.Topic, Partitions: target.Partitions, PreviewOnly: true})
	cancel()
	if err != nil {
		return
	}
	oldest := make(map[int32]int64, len(result.Partitions))
	for _, partition := range result.Partitions {
		oldest[partition.Partition] = partition.CurrentOldest
	}
	complete := true
	for _, partition := range target.Partitions {
		value, found := oldest[partition.Partition]
		if !found || value < partition.BeforeOffset {
			complete = false
		}
	}
	if complete {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"oldest offsets reached delete boundaries"}`, "")
		return
	}
	if record.Status == storage.OperationRunning {
		m.transitionAndAudit(record, storage.OperationOutcomeUnknown, "", "server restarted while delete-records outcome was unknown")
	}
}

func (m *ReassignmentManager) reconcileSCRAM(ctx context.Context, record storage.OperationRecord) {
	var target scramMutationTarget
	if json.Unmarshal([]byte(record.TargetJSON), &target) != nil || target.User == "" || target.Mechanism == "" {
		m.transitionAndAudit(record, storage.OperationFailed, "", "invalid durable SCRAM target")
		return
	}
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	credentials, err := m.kafka.ListSCRAMCredentials(callCtx, cfg)
	cancel()
	if err != nil {
		return
	}
	found := false
	for _, credential := range credentials {
		if credential.User == target.User && credential.Mechanism == target.Mechanism {
			found = true
			if target.Kind == "scram_upsert" && credential.Iterations == target.Iterations && credential.ErrorMessage == "" {
				m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"SCRAM metadata target reached"}`, "")
				return
			}
		}
	}
	if target.Kind == "scram_delete" && !found {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"SCRAM mechanism absent"}`, "")
		return
	}
	if record.Status == storage.OperationRunning {
		m.transitionAndAudit(record, storage.OperationOutcomeUnknown, "", "server restarted while SCRAM mutation outcome was unknown")
	}
}

func (m *ReassignmentManager) reconcileACL(ctx context.Context, record storage.OperationRecord) {
	var target aclMutationTarget
	if json.Unmarshal([]byte(record.TargetJSON), &target) != nil || len(target.Bindings) == 0 {
		m.transitionAndAudit(record, storage.OperationFailed, "", "invalid durable ACL target")
		return
	}
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	actual, err := m.kafka.ListACLs(callCtx, cfg)
	cancel()
	if err != nil {
		return
	}
	present := make(map[string]struct{}, len(actual))
	for _, binding := range actual {
		present[aclBindingKey(binding)] = struct{}{}
	}
	complete := true
	for _, binding := range target.Bindings {
		_, found := present[aclBindingKey(binding)]
		if target.Kind == "acl_create" && !found || target.Kind == "acl_delete" && found {
			complete = false
		}
	}
	if complete {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"ACL target reached"}`, "")
		return
	}
	if record.Status == storage.OperationRunning {
		m.transitionAndAudit(record, storage.OperationOutcomeUnknown, "", "server restarted while ACL mutation outcome was unknown")
	}
}

func canonicalACLBindings(bindings []kafka.ACLBinding) []kafka.ACLBinding {
	result := append([]kafka.ACLBinding(nil), bindings...)
	sort.Slice(result, func(i, j int) bool { return aclBindingKey(result[i]) < aclBindingKey(result[j]) })
	return result
}

func aclBindingKey(binding kafka.ACLBinding) string {
	return strings.Join([]string{binding.ResourceType, binding.ResourceName, binding.PatternType, binding.Principal, binding.Host, binding.Operation, binding.PermissionType}, "\x00")
}

func (m *ReassignmentManager) reconcileQuota(ctx context.Context, record storage.OperationRecord) {
	var target quotaMutationTarget
	if json.Unmarshal([]byte(record.TargetJSON), &target) != nil {
		m.transitionAndAudit(record, storage.OperationFailed, "", "invalid durable quota target")
		return
	}
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	quotas, err := m.kafka.ListClientQuotas(callCtx, cfg)
	cancel()
	if err != nil {
		return
	}
	found := false
	for _, quota := range quotas {
		if quota.ConfigKey == target.ConfigKey && quotaEntityMatches(quota.Components, target.Entity) {
			found = true
			if !target.Remove && quota.Value == target.Value {
				m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"quota target reached"}`, "")
				return
			}
		}
	}
	if target.Remove && !found {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"quota entry absent"}`, "")
		return
	}
	if record.Status == storage.OperationRunning {
		m.transitionAndAudit(record, storage.OperationOutcomeUnknown, "", "server restarted while quota mutation outcome was unknown")
	}
}

func quotaEntityMatches(actual []kafka.ClientQuotaEntityComponent, expected []quotaEntityTarget) bool {
	if len(actual) != len(expected) {
		return false
	}
	items := append([]kafka.ClientQuotaEntityComponent(nil), actual...)
	sort.Slice(items, func(i, j int) bool {
		if items[i].Type != items[j].Type {
			return items[i].Type < items[j].Type
		}
		if items[i].Match != items[j].Match {
			return items[i].Match < items[j].Match
		}
		return items[i].Name < items[j].Name
	})
	for i := range items {
		if items[i].Type != expected[i].Type || items[i].Match != expected[i].Match || items[i].Name != expected[i].Name {
			return false
		}
	}
	return true
}

func nonRepeatableOperation(operation string) bool {
	switch operation {
	case OperationBrokerConfig, OperationTopicCreate, OperationTopicDelete,
		OperationTopicPartitions, OperationTopicConfig, OperationMessageProduce,
		OperationMessageProduceBatch:
		return true
	default:
		return false
	}
}

func (m *ReassignmentManager) reconcileNonRepeatableMutation(record storage.OperationRecord) {
	switch record.Status {
	case storage.OperationRequested:
		m.transitionAndAudit(record, storage.OperationFailed, "", "operation was not submitted before server restart")
	case storage.OperationRunning:
		m.transitionAndAudit(record, storage.OperationOutcomeUnknown, "", "server restarted while Kafka mutation outcome was unknown; inspect broker state before retrying")
	}
}

func (m *ReassignmentManager) reconcileConsumerOperation(ctx context.Context, record storage.OperationRecord, target reassignmentTarget) {
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	complete := false
	switch target.Kind {
	case "consumer_offset_reset":
		offsets, readErr := m.kafka.ListConsumerGroupOffsets(callCtx, cfg, target.ConsumerGroup)
		if readErr != nil {
			return
		}
		actual := map[string]int64{}
		for _, item := range offsets {
			actual[fmt.Sprintf("%s:%d", item.Topic, item.Partition)] = item.Current
		}
		complete = len(target.ResetOffsets) > 0
		for _, item := range target.ResetOffsets {
			value, found := actual[fmt.Sprintf("%s:%d", item.Topic, item.Partition)]
			if !found || value != item.NewOffset {
				complete = false
			}
		}
	case "consumer_offset_delete":
		offsets, readErr := m.kafka.ListConsumerGroupOffsets(callCtx, cfg, target.ConsumerGroup)
		if readErr != nil {
			return
		}
		complete = true
		for _, item := range offsets {
			if item.Topic == target.ConsumerTopic && len(target.Partitions) > 0 && item.Partition == target.Partitions[0] && item.Current >= 0 {
				complete = false
			}
		}
	case "consumer_group_delete":
		groups, readErr := m.kafka.ListConsumerGroups(callCtx, cfg)
		if readErr != nil {
			return
		}
		complete = true
		for _, item := range groups {
			if item.GroupID == target.ConsumerGroup && strings.ToLower(strings.TrimSpace(item.State)) != "dead" {
				complete = false
			}
		}
	case "consumer_remove_members":
		detail, readErr := m.kafka.DescribeConsumerGroup(callCtx, cfg, target.ConsumerGroup)
		if readErr != nil {
			return
		}
		remaining := map[string]struct{}{}
		for _, member := range detail.Members {
			remaining[member.GroupInstanceID] = struct{}{}
		}
		complete = true
		for _, id := range target.GroupInstances {
			if _, ok := remaining[id]; ok {
				complete = false
			}
		}
	}
	if complete {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"consumer group target state reached"}`, "")
		return
	}
	deadline := 12 * m.interval
	if deadline < 30*time.Second {
		deadline = 30 * time.Second
	}
	if time.Since(record.UpdatedAt) >= deadline {
		m.transitionAndAudit(record, storage.OperationFailed, "", "consumer group operation did not reach the requested state")
	}
}

func (m *ReassignmentManager) reconcileClusterFeatures(ctx context.Context, record storage.OperationRecord, target reassignmentTarget) {
	if target.FeaturePlan == nil {
		m.transition(record, storage.OperationFailed, "", "invalid durable cluster feature target")
		return
	}
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	levels, err := m.kafka.ListClusterFeatureLevels(callCtx, cfg)
	cancel()
	if err != nil {
		return
	}
	byName := map[string]kafka.ClusterFeatureLevel{}
	for _, feature := range levels.Features {
		byName[feature.Name] = feature
	}
	complete := true
	for _, update := range target.FeaturePlan.Updates {
		feature, ok := byName[update.Name]
		if update.TargetLevel == 0 {
			if ok && feature.Finalized && feature.FinalizedMax != 0 {
				complete = false
			}
			continue
		}
		if !ok || !feature.Finalized || feature.FinalizedMax != update.TargetLevel {
			complete = false
		}
	}
	if complete {
		m.transitionAndAudit(record, storage.OperationSucceeded, `{"reconciled":"finalized feature levels reached"}`, "")
		return
	}
	deadline := 12 * m.interval
	if deadline < 30*time.Second {
		deadline = 30 * time.Second
	}
	if time.Since(record.UpdatedAt) >= deadline {
		m.transitionAndAudit(record, storage.OperationFailed, "", "finalized feature levels did not reach the requested state")
	}
}

func (m *ReassignmentManager) reconcileLeaders(ctx context.Context, record storage.OperationRecord, target reassignmentTarget, preferred bool) {
	cfg, ok := m.reconcileClusterConfig(ctx, record)
	if !ok {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, m.timeout)
	details, err := m.kafka.DescribeTopics(callCtx, cfg, []string{target.Topic})
	cancel()
	if err != nil || len(details) == 0 {
		return
	}
	selected := make(map[int32]struct{}, len(target.Partitions))
	for _, partition := range target.Partitions {
		selected[partition] = struct{}{}
	}
	complete := len(selected) > 0
	for _, partition := range details[0].Partitions {
		if _, ok := selected[partition.ID]; !ok {
			continue
		}
		if (preferred && (len(partition.Replicas) == 0 || partition.Leader != partition.Replicas[0])) || (!preferred && partition.Leader < 0) {
			complete = false
		}
		delete(selected, partition.ID)
	}
	if len(selected) > 0 {
		complete = false
	}
	if complete {
		message := `{"reconciled":"unclean election produced partition leaders"}`
		if preferred {
			message = `{"reconciled":"preferred replicas are leaders"}`
		}
		m.transitionAndAudit(record, storage.OperationSucceeded, message, "")
		return
	}
	deadline := 12 * m.interval
	if deadline < 30*time.Second {
		deadline = 30 * time.Second
	}
	if time.Since(record.UpdatedAt) >= deadline {
		message := "unclean leader election did not produce leaders for every requested partition"
		if preferred {
			message = "preferred leader election did not reach the requested state"
		}
		m.transitionAndAudit(record, storage.OperationFailed, "", message)
	}
}
