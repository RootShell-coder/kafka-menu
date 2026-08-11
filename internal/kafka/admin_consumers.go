package kafka

import (
	"fmt"
	"sort"
	"strings"

	"github.com/IBM/sarama"
)

func (a saramaAdmin) DeleteConsumerGroupOffset(request DeleteConsumerGroupOffsetRequest) error {
	return a.admin.DeleteConsumerGroupOffset(
		strings.TrimSpace(request.GroupID),
		strings.TrimSpace(request.Topic),
		request.Partition,
	)
}

func (a saramaAdmin) DeleteConsumerGroup(request DeleteConsumerGroupRequest) error {
	return a.admin.DeleteConsumerGroup(request.GroupID)
}

func (a saramaAdmin) RemoveConsumerGroupMembers(request RemoveConsumerGroupMembersRequest) error {
	response, err := a.admin.RemoveMemberFromConsumerGroup(request.GroupID, request.GroupInstanceIDs)
	if err != nil {
		return err
	}
	if response == nil {
		return fmt.Errorf("remove consumer group members returned no response")
	}
	if response.Err != sarama.ErrNoError {
		return response.Err
	}
	for _, member := range response.Members {
		if member.Err != sarama.ErrNoError {
			return member.Err
		}
	}
	return nil
}

func (a saramaAdmin) ListConsumerGroups() ([]ConsumerGroupSummary, error) {
	groups, err := a.admin.ListConsumerGroups()
	if err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return nil, nil
	}

	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}

	descriptions, err := a.admin.DescribeConsumerGroups(ids)
	if err != nil {
		return nil, err
	}

	result := make([]ConsumerGroupSummary, 0, len(descriptions))
	for index, description := range descriptions {
		if description == nil {
			continue
		}
		groupID := strings.TrimSpace(description.GroupId)
		if groupID == "" && index < len(ids) {
			groupID = ids[index]
		}
		state := description.State
		if description.Err != sarama.ErrNoError && state == "" {
			state = "Unavailable"
		}
		result = append(result, ConsumerGroupSummary{
			GroupID:      groupID,
			State:        state,
			ProtocolType: description.ProtocolType,
			Protocol:     description.Protocol,
			Members:      len(description.Members),
		})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].GroupID < result[j].GroupID
	})
	return result, nil
}

func (a saramaAdmin) DescribeConsumerGroup(group string) (ConsumerGroupDetail, error) {
	group = strings.TrimSpace(group)
	descriptions, err := a.admin.DescribeConsumerGroups([]string{group})
	if err != nil {
		return ConsumerGroupDetail{}, err
	}
	if len(descriptions) != 1 || descriptions[0] == nil {
		return ConsumerGroupDetail{}, fmt.Errorf("consumer group %q was not returned", group)
	}
	description := descriptions[0]
	if description.Err != sarama.ErrNoError {
		return ConsumerGroupDetail{}, description.Err
	}
	detail := ConsumerGroupDetail{ConsumerGroupSummary: ConsumerGroupSummary{
		GroupID: description.GroupId, State: description.State, ProtocolType: description.ProtocolType,
		Protocol: description.Protocol, Members: len(description.Members),
	}}
	coordinator, err := a.client.Coordinator(group)
	if err != nil {
		return ConsumerGroupDetail{}, fmt.Errorf("resolve consumer group coordinator: %w", err)
	}
	if coordinator != nil {
		detail.CoordinatorID = coordinator.ID()
		detail.CoordinatorAddress = coordinator.Addr()
	}
	detail.Members, detail.MembersTruncated, err = consumerGroupMembers(description)
	if err != nil {
		return ConsumerGroupDetail{}, err
	}
	return detail, nil
}

func consumerGroupMembers(description *sarama.GroupDescription) ([]ConsumerGroupMember, bool, error) {
	membersTruncated := false
	memberIDs := make([]string, 0, len(description.Members))
	for memberID := range description.Members {
		memberIDs = append(memberIDs, memberID)
	}
	sort.Strings(memberIDs)
	if len(memberIDs) > 1000 {
		memberIDs = memberIDs[:1000]
		membersTruncated = true
	}
	members := make([]ConsumerGroupMember, 0, len(memberIDs))
	for _, memberID := range memberIDs {
		member := description.Members[memberID]
		row := ConsumerGroupMember{MemberID: member.MemberId, ClientID: member.ClientId, ClientHost: member.ClientHost}
		if member.GroupInstanceId != nil {
			row.GroupInstanceID = *member.GroupInstanceId
		}
		// Connect, Streams internals and other protocols own their member
		// assignment encoding. Sarama's consumer decoder is valid only for the
		// standard consumer protocol and must not reject those groups.
		if strings.EqualFold(description.ProtocolType, "consumer") {
			assignment, err := member.GetMemberAssignment()
			if err != nil {
				return nil, false, fmt.Errorf("decode assignment for member %q: %w", memberID, err)
			}
			if assignment != nil {
				topics := make([]string, 0, len(assignment.Topics))
				for topic := range assignment.Topics {
					topics = append(topics, topic)
				}
				sort.Strings(topics)
				for _, topic := range topics {
					partitions := append([]int32(nil), assignment.Topics[topic]...)
					sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
					row.Assignments = append(row.Assignments, ConsumerGroupAssignment{Topic: topic, Partitions: partitions})
				}
			}
		}
		members = append(members, row)
	}
	return members, membersTruncated, nil
}

func (a saramaAdmin) ListConsumerGroupOffsets(group string) ([]GroupOffsetSummary, error) {
	offsets, err := a.admin.ListConsumerGroupOffsets(group, nil)
	if err != nil {
		return nil, err
	}
	if offsets == nil || len(offsets.Blocks) == 0 {
		return nil, nil
	}

	return a.groupOffsetsFromBlocks(group, offsets.Blocks)
}

func (a saramaAdmin) ListConsumerGroupOffsetsBatch(groups []string) (map[string][]GroupOffsetSummary, error) {
	request := make(map[string]map[string][]int32, len(groups))
	for _, group := range groups {
		request[group] = nil
	}
	responses, err := a.admin.ListConsumerGroupOffsetsBatch(request)
	if err != nil {
		return nil, err
	}
	result := make(map[string][]GroupOffsetSummary, len(groups))
	for _, group := range groups {
		response := responses[group]
		if response == nil {
			result[group] = nil
			continue
		}
		if response.Err != sarama.ErrNoError {
			return nil, response.Err
		}
		offsets, err := a.groupOffsetsFromBlocks(group, response.Blocks)
		if err != nil {
			return nil, err
		}
		result[group] = offsets
	}
	return result, nil
}

func (a saramaAdmin) groupOffsetsFromBlocks(group string, blocks map[string]map[int32]*sarama.OffsetFetchResponseBlock) ([]GroupOffsetSummary, error) {
	result := make([]GroupOffsetSummary, 0)
	for topic, partitions := range blocks {
		for partitionID, block := range partitions {
			logEnd, err := a.client.GetOffset(topic, partitionID, sarama.OffsetNewest)
			errorMessage := ""
			if err != nil {
				errorMessage = err.Error()
			}
			lag := int64(-1)
			if block.Offset >= 0 && logEnd >= 0 {
				lag = logEnd - block.Offset
				if lag < 0 {
					lag = 0
				}
			}
			if block.Err != sarama.ErrNoError {
				errorMessage = block.Err.Error()
			}
			result = append(result, GroupOffsetSummary{
				GroupID:      group,
				Topic:        topic,
				Partition:    partitionID,
				Current:      block.Offset,
				LogEnd:       logEnd,
				Lag:          lag,
				Metadata:     block.Metadata,
				ErrorMessage: errorMessage,
			})
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Topic == result[j].Topic {
			return result[i].Partition < result[j].Partition
		}
		return result[i].Topic < result[j].Topic
	})
	return result, nil
}

func (a saramaAdmin) ListOffsets(partitions map[string]map[int32]int64) (map[string]map[int32]OffsetLookupResult, error) {
	offsets, err := a.admin.ListOffsets(partitions, nil)
	if err != nil {
		return nil, err
	}

	result := make(map[string]map[int32]OffsetLookupResult, len(offsets))
	for topic, topicOffsets := range offsets {
		result[topic] = make(map[int32]OffsetLookupResult, len(topicOffsets))
		for partition, offset := range topicOffsets {
			if offset.Err != nil && offset.Err != sarama.ErrNoError {
				return nil, fmt.Errorf("list offset for topic %q partition %d: %w", topic, partition, offset.Err)
			}
			result[topic][partition] = OffsetLookupResult{
				Offset:      offset.Offset,
				Timestamp:   offset.Timestamp,
				LeaderEpoch: offset.LeaderEpoch,
			}
		}
	}
	return result, nil
}

func (a saramaAdmin) AlterConsumerGroupOffsets(group string, offsets []ConsumerGroupOffsetReset) error {
	commits := make(map[string]map[int32]sarama.OffsetAndMetadata)
	for _, offset := range offsets {
		if commits[offset.Topic] == nil {
			commits[offset.Topic] = make(map[int32]sarama.OffsetAndMetadata)
		}
		commits[offset.Topic][offset.Partition] = sarama.OffsetAndMetadata{
			Offset:      offset.NewOffset,
			Metadata:    "kafkamenu reset",
			LeaderEpoch: offset.LeaderEpoch,
		}
	}

	response, err := a.admin.AlterConsumerGroupOffsets(group, commits, nil)
	if err != nil {
		return err
	}
	if response == nil {
		return nil
	}
	for topic, partitions := range response.Errors {
		for partition, commitErr := range partitions {
			if commitErr != sarama.ErrNoError {
				return fmt.Errorf("commit offset for group %q topic %q partition %d: %w", group, topic, partition, commitErr)
			}
		}
	}
	return nil
}
