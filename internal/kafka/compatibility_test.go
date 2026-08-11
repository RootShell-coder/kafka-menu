package kafka

import (
	"strings"
	"testing"
)

func compatibleProfile(brokerID int32, maxDelta int16) BrokerCapabilityProfile {
	profile := BrokerCapabilityProfile{BrokerID: brokerID}
	for _, requirement := range operatorFeatureRequirements {
		profile.APIs = append(profile.APIs, APIVersion{BrokerID: brokerID, APIKey: requirement.APIKey, APIName: requirement.APIName, MinVersion: 0, MaxVersion: requirement.MinimumAPIVersion + maxDelta})
	}
	return profile
}

func TestBuildClusterCompatibilitySnapshotDetectsMixedProfiles(t *testing.T) {
	first := compatibleProfile(1, 1)
	second := compatibleProfile(2, 1)
	second.APIs[0].MaxVersion++
	snapshot := BuildClusterCompatibilitySnapshot([]BrokerCapabilityProfile{first, second}, "4.0.0")
	if !snapshot.Compatible || !snapshot.Mixed || snapshot.ObservedBrokerCount != 2 || snapshot.SuccessfulBrokerCount != 2 {
		t.Fatalf("unexpected snapshot: %#v", snapshot)
	}
	if len(snapshot.CommonAPIs) == 0 || snapshot.Source != "live" || snapshot.ExpiresAt.Before(snapshot.ProbedAt) {
		t.Fatalf("invalid bounded snapshot metadata: %#v", snapshot)
	}
}

func TestBuildClusterCompatibilitySnapshotRejectsPartialProbe(t *testing.T) {
	snapshot := BuildClusterCompatibilitySnapshot([]BrokerCapabilityProfile{compatibleProfile(1, 1), {BrokerID: 2, Error: "timeout"}}, "4.0.0")
	if snapshot.Compatible || !strings.Contains(snapshot.CompatibilityError, "1 of 2") {
		t.Fatalf("partial probe was not reported: %#v", snapshot)
	}
}

func TestBuildClusterCompatibilitySnapshotRejectsCapabilityMismatch(t *testing.T) {
	profile := compatibleProfile(1, 1)
	profile.APIs = profile.APIs[1:]
	snapshot := BuildClusterCompatibilitySnapshot([]BrokerCapabilityProfile{profile}, "4.0.0")
	if snapshot.Compatible || !strings.Contains(snapshot.CompatibilityError, "not common to every broker") {
		t.Fatalf("capability mismatch was not reported: %#v", snapshot)
	}
}
