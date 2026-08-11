package kafka

import (
	"fmt"
	"sort"
	"time"
)

const DefaultCompatibilitySnapshotTTL = 5 * time.Minute

func BuildClusterCompatibilitySnapshot(profiles []BrokerCapabilityProfile, configuredVersion string) ClusterCompatibilitySnapshot {
	now := time.Now().UTC()
	snapshot := ClusterCompatibilitySnapshot{ConfiguredKafkaVersion: configuredVersion, Profiles: profiles, ObservedBrokerCount: len(profiles), ProbedAt: now, ExpiresAt: now.Add(DefaultCompatibilitySnapshotTTL), Source: "live"}
	var signature string
	common := map[int16]APIVersion{}
	first := true
	for i := range profiles {
		profile := &profiles[i]
		if profile.Error != "" {
			continue
		}
		snapshot.SuccessfulBrokerCount++
		currentSignature := capabilitySignature(profile.APIs)
		if signature == "" {
			signature = currentSignature
		} else if signature != currentSignature {
			snapshot.Mixed = true
		}
		current := make(map[int16]APIVersion, len(profile.APIs))
		for _, api := range profile.APIs {
			current[api.APIKey] = api
		}
		if first {
			for key, api := range current {
				api.BrokerID = 0
				api.BrokerAddr = ""
				common[key] = api
			}
			first = false
			continue
		}
		for key, api := range common {
			other, ok := current[key]
			if !ok {
				delete(common, key)
				continue
			}
			if other.MinVersion > api.MinVersion {
				api.MinVersion = other.MinVersion
			}
			if other.MaxVersion < api.MaxVersion {
				api.MaxVersion = other.MaxVersion
			}
			if api.MinVersion > api.MaxVersion {
				delete(common, key)
			} else {
				common[key] = api
			}
		}
	}
	for _, api := range common {
		snapshot.CommonAPIs = append(snapshot.CommonAPIs, api)
	}
	sort.Slice(snapshot.CommonAPIs, func(i, j int) bool { return snapshot.CommonAPIs[i].APIKey < snapshot.CommonAPIs[j].APIKey })
	applyConfiguredCompatibility(&snapshot, configuredVersion)
	return snapshot
}

func capabilitySignature(apis []APIVersion) string {
	result := ""
	for _, api := range apis {
		result += fmt.Sprintf("%d:%d:%d;", api.APIKey, api.MinVersion, api.MaxVersion)
	}
	return result
}

func applyConfiguredCompatibility(snapshot *ClusterCompatibilitySnapshot, configuredVersion string) {
	snapshot.ConfiguredKafkaVersion = configuredVersion
	snapshot.Compatible = false
	if snapshot.SuccessfulBrokerCount != snapshot.ObservedBrokerCount {
		snapshot.CompatibilityError = fmt.Sprintf("capability probe succeeded for %d of %d brokers", snapshot.SuccessfulBrokerCount, snapshot.ObservedBrokerCount)
		return
	}
	configured, err := ParseRequiredKafkaVersion(configuredVersion)
	if err != nil {
		snapshot.CompatibilityError = err.Error()
		return
	}
	common := make(map[int16]APIVersion, len(snapshot.CommonAPIs))
	for _, api := range snapshot.CommonAPIs {
		common[api.APIKey] = api
	}
	for _, requirement := range operatorFeatureRequirements {
		if !configured.IsAtLeast(requirement.MinimumKafkaVersion) {
			continue
		}
		api, ok := common[requirement.APIKey]
		if !ok || api.MaxVersion < requirement.MinimumAPIVersion {
			snapshot.CompatibilityError = fmt.Sprintf("configured Kafka version %s requires %s API v%d, which is not common to every broker", configuredVersion, requirement.APIName, requirement.MinimumAPIVersion)
			return
		}
	}
	snapshot.Compatible = true
	snapshot.CompatibilityError = ""
}
