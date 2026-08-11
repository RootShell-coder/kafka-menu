package kafka

import "testing"

func TestBuildClusterFeatureSnapshotRequiresEveryBroker(t *testing.T) {
	versions := []APIVersion{
		{BrokerID: 1, APIKey: 19, APIName: "CreateTopics", MinVersion: 0, MaxVersion: 6},
		{BrokerID: 2, APIKey: 19, APIName: "CreateTopics", MinVersion: 0, MaxVersion: 5},
		{BrokerID: 1, APIKey: 13, APIName: "LeaveGroup", MinVersion: 0, MaxVersion: 5},
		{BrokerID: 2, APIKey: 13, APIName: "LeaveGroup", MinVersion: 0, MaxVersion: 2},
	}

	snapshot := BuildClusterFeatureSnapshot(versions)
	if snapshot.BrokerCount != 2 {
		t.Fatalf("broker count = %d", snapshot.BrokerCount)
	}
	create, ok := snapshot.Feature(FeatureTopicCreate)
	if !ok || !create.Supported || create.SupportedBrokers != 2 {
		t.Fatalf("topic create feature = %#v, found=%v", create, ok)
	}
	remove, ok := snapshot.Feature(FeatureConsumerGroupRemove)
	if !ok || remove.Supported || remove.SupportedBrokers != 1 || remove.Reason == "" {
		t.Fatalf("remove member feature = %#v, found=%v", remove, ok)
	}
}

func TestBuildClusterFeatureSnapshotWithoutVersionsIsUnsupported(t *testing.T) {
	snapshot := BuildClusterFeatureSnapshot(nil)
	feature, ok := snapshot.Feature(FeatureTopicCreate)
	if !ok || feature.Supported || feature.Reason != "Kafka API versions are unavailable" {
		t.Fatalf("topic create feature = %#v, found=%v", feature, ok)
	}
}

func TestClusterFeatureSnapshotRejectsMissingAPIOnOneBroker(t *testing.T) {
	snapshot := BuildClusterFeatureSnapshot([]APIVersion{
		{BrokerID: 1, APIKey: 49, APIName: "AlterClientQuotas", MaxVersion: 1},
		{BrokerID: 2, APIKey: 19, APIName: "CreateTopics", MaxVersion: 6},
	})
	feature, _ := snapshot.Feature(FeatureQuotaAlter)
	if feature.Supported || feature.SupportedBrokers != 1 || feature.TotalBrokers != 2 {
		t.Fatalf("quota feature = %#v", feature)
	}
}

func TestClusterFeatureSnapshotRequireReturnsTypedUnsupportedError(t *testing.T) {
	snapshot := BuildClusterFeatureSnapshot([]APIVersion{{BrokerID: 1, APIKey: 19, MaxVersion: 6}})
	target := OperationTarget{Type: "client_quota", Name: "user:app"}
	err := snapshot.Require(FeatureQuotaAlter, "quota.alter", target)
	details, ok := ErrorDetails(err)
	if !ok || details.Code != ErrorCodeUnsupportedByCluster || details.Target.Name != target.Name {
		t.Fatalf("Require() error = %#v, typed=%v", details, ok)
	}
	if err := snapshot.Require(FeatureTopicCreate, "topic.create", OperationTarget{}); err != nil {
		t.Fatalf("supported feature rejected: %v", err)
	}
}

func TestBuildClusterFeatureSnapshotAppliesExplicitCompatibilityCeiling(t *testing.T) {
	versions := []APIVersion{
		{BrokerID: 1, APIKey: 19, MaxVersion: 6},
		{BrokerID: 1, APIKey: 47, MaxVersion: 0},
	}
	snapshot := BuildClusterFeatureSnapshotWithCeiling(versions, "2.3.0")
	create, _ := snapshot.Feature(FeatureTopicCreate)
	if !create.Supported {
		t.Fatalf("old feature rejected by ceiling: %#v", create)
	}
	deleteOffset, _ := snapshot.Feature(FeatureConsumerOffsetDelete)
	if deleteOffset.Supported || deleteOffset.ConfiguredKafkaVersion != "2.3.0" || deleteOffset.MinimumKafkaVersion != "2.4.0" {
		t.Fatalf("offset delete feature = %#v", deleteOffset)
	}
	if deleteOffset.SupportedBrokers != 1 || deleteOffset.Reason == "" {
		t.Fatalf("ceiling must be distinct from broker support: %#v", deleteOffset)
	}
}

func TestBuildClusterFeatureSnapshotDoesNotCapAutomaticPolicy(t *testing.T) {
	versions := []APIVersion{{BrokerID: 1, APIKey: 57, MinVersion: 0, MaxVersion: 1}}
	for _, policy := range []string{"", "auto", "default"} {
		feature, _ := BuildClusterFeatureSnapshotWithCeiling(versions, policy).Feature(FeatureClusterUpdateFeatures)
		if !feature.Supported {
			t.Fatalf("automatic policy %q rejected feature: %#v", policy, feature)
		}
	}
}

func TestBuildClusterFeatureSnapshotRejectsBrokerRangeWithoutClientVersion(t *testing.T) {
	snapshot := BuildClusterFeatureSnapshot([]APIVersion{{BrokerID: 1, APIKey: 57, APIName: "UpdateFeatures", MinVersion: 2, MaxVersion: 2}})
	feature, ok := snapshot.Feature(FeatureClusterUpdateFeatures)
	if !ok || feature.Supported || feature.SupportedBrokers != 0 || feature.Reason == "" {
		t.Fatalf("update features = %#v, found=%v", feature, ok)
	}
}
