package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestConsumerGroupMembersDoesNotDecodeConnectAssignmentsAsConsumerProtocol(t *testing.T) {
	description := &sarama.GroupDescription{
		ProtocolType: "connect",
		Members: map[string]*sarama.GroupMemberDescription{
			"worker": {MemberId: "worker", ClientId: "connect", MemberAssignment: []byte{1, 2, 3}},
		},
	}
	members, truncated, err := consumerGroupMembers(description)
	if err != nil {
		t.Fatalf("Connect assignment must stay opaque: %v", err)
	}
	if truncated || len(members) != 1 || members[0].MemberID != "worker" || len(members[0].Assignments) != 0 {
		t.Fatalf("unexpected Connect members: %#v truncated=%v", members, truncated)
	}
}

func TestConsumerGroupMembersStillValidatesConsumerAssignments(t *testing.T) {
	description := &sarama.GroupDescription{
		ProtocolType: "consumer",
		Members: map[string]*sarama.GroupMemberDescription{
			"consumer": {MemberId: "consumer", MemberAssignment: []byte{1, 2, 3}},
		},
	}
	if _, _, err := consumerGroupMembers(description); err == nil {
		t.Fatal("invalid standard consumer assignment was accepted")
	}
}
