package kafka

import (
	"context"
	"testing"
	"time"
)

func TestServiceResetConsumerGroupOffsetsPreview(t *testing.T) {
	admin := &fakeAdmin{
		offsets: []GroupOffsetSummary{{
			GroupID: "orders-ui", Topic: "orders", Partition: 0, Current: 10, LogEnd: 42,
		}},
		offsetLookupResults: map[string]map[int32]OffsetLookupResult{
			"orders": {0: {Offset: 0, LeaderEpoch: -1}},
		},
	}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.ResetConsumerGroupOffsets(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ResetConsumerGroupOffsetsRequest{
		GroupID:     "orders-ui",
		Topic:       "orders",
		Mode:        OffsetResetEarliest,
		PreviewOnly: true,
	})
	if err != nil {
		t.Fatalf("reset offsets preview: %v", err)
	}
	if len(result.Offsets) != 1 || result.Offsets[0].NewOffset != 0 || result.Offsets[0].Current != 10 {
		t.Fatalf("unexpected reset preview: %#v", result)
	}
	if result.Operation.Status != OperationStatusPreviewed || len(result.Operation.Targets) != 1 {
		t.Fatalf("unexpected reset preview operation: %#v", result.Operation)
	}
	if admin.alterConsumerGroupOffsetsCalled {
		t.Fatal("preview should not commit offsets")
	}
}

func TestServiceResetConsumerGroupOffsetsApplySpecificOffset(t *testing.T) {
	admin := &fakeAdmin{
		groups: []ConsumerGroupSummary{{GroupID: "orders-ui", State: "Empty"}},
		offsets: []GroupOffsetSummary{{
			GroupID: "orders-ui", Topic: "orders", Partition: 0, Current: 10, LogEnd: 42,
		}},
	}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.ResetConsumerGroupOffsets(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ResetConsumerGroupOffsetsRequest{
		GroupID:     "orders-ui",
		Topic:       "orders",
		Partitions:  []int32{0},
		Mode:        OffsetResetSpecific,
		Offset:      7,
		PreviewOnly: false,
	})
	if err != nil {
		t.Fatalf("reset offsets apply: %v", err)
	}
	if len(result.Offsets) != 1 || result.Offsets[0].NewOffset != 7 {
		t.Fatalf("unexpected reset result: %#v", result)
	}
	if result.Operation.Status != OperationStatusSucceeded || result.Operation.Targets[0].Target.Partition != 0 {
		t.Fatalf("unexpected reset operation: %#v", result.Operation)
	}
	if !admin.alterConsumerGroupOffsetsCalled {
		t.Fatal("expected offsets to be committed")
	}
	if len(admin.alterConsumerGroupOffsets) != 1 || admin.alterConsumerGroupOffsets[0].NewOffset != 7 {
		t.Fatalf("unexpected committed offsets: %#v", admin.alterConsumerGroupOffsets)
	}
}

func TestServiceResetConsumerGroupOffsetsRejectsActiveGroupApply(t *testing.T) {
	admin := &fakeAdmin{
		groups: []ConsumerGroupSummary{{GroupID: "orders-ui", State: "Stable"}},
		offsets: []GroupOffsetSummary{{
			GroupID: "orders-ui", Topic: "orders", Partition: 0, Current: 10, LogEnd: 42,
		}},
	}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.ResetConsumerGroupOffsets(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ResetConsumerGroupOffsetsRequest{
		GroupID:     "orders-ui",
		Topic:       "orders",
		Mode:        OffsetResetSpecific,
		Offset:      7,
		PreviewOnly: false,
	})
	if err == nil {
		t.Fatal("expected active consumer group reset error")
	}
	assertOperationError(t, result.Operation, err, ErrorCodeInternal, OperationStatusFailed)
	if admin.alterConsumerGroupOffsetsCalled {
		t.Fatal("active group should not commit offsets")
	}
}

func TestServiceResetConsumerGroupOffsetsRejectsInvalidRequest(t *testing.T) {
	service := NewService(fakeFactory{})

	result, err := service.ResetConsumerGroupOffsets(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ResetConsumerGroupOffsetsRequest{
		GroupID: "orders-ui",
		Mode:    OffsetResetSpecific,
		Offset:  -1,
	})
	if err == nil {
		t.Fatal("expected invalid reset offsets request error")
	}
	assertOperationError(t, result.Operation, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceResetConsumerGroupOffsetsRejectsTimestampWithoutOffset(t *testing.T) {
	admin := &fakeAdmin{
		offsets: []GroupOffsetSummary{{
			GroupID: "orders-ui", Topic: "orders", Partition: 0, Current: 10, LogEnd: 42,
		}},
		offsetLookupResults: map[string]map[int32]OffsetLookupResult{
			"orders": {0: {Offset: -1, LeaderEpoch: -1}},
		},
	}
	service := NewService(fakeFactory{admin: admin})

	_, err := service.ResetConsumerGroupOffsets(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ResetConsumerGroupOffsetsRequest{
		GroupID:     "orders-ui",
		Topic:       "orders",
		Mode:        OffsetResetTimestamp,
		Timestamp:   time.Date(2026, 7, 8, 4, 30, 0, 0, time.UTC),
		PreviewOnly: true,
	})
	if err == nil {
		t.Fatal("expected missing timestamp offset error")
	}
}
