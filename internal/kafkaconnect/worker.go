package kafkaconnect

import (
	"context"
	"strconv"
	"strings"
)

type WorkerInfo struct {
	Version        string `json:"version"`
	Commit         string `json:"commit"`
	KafkaClusterID string `json:"kafka_cluster_id"`
}

type CapabilityState string

const (
	CapabilitySupported   CapabilityState = "supported"
	CapabilityUnsupported CapabilityState = "unsupported"
	CapabilityUnknown     CapabilityState = "unknown"
)

type WorkerCapabilities struct {
	ConnectorPlugins CapabilityState `json:"connector_plugins"`
	ConfigValidation CapabilityState `json:"config_validation"`
	ConnectorTopics  CapabilityState `json:"connector_topics"`
	ConnectorOffsets CapabilityState `json:"connector_offsets"`
	StopConnector    CapabilityState `json:"stop_connector"`
	Source           string          `json:"source"`
}

func (s Service) WorkerInfo(ctx context.Context, cfg Config) (WorkerInfo, error) {
	var info WorkerInfo
	if err := s.getJSON(ctx, cfg, "/", &info); err != nil {
		return WorkerInfo{}, err
	}
	return info, nil
}

// CapabilitiesForVersion reports only APIs whose Kafka release boundary is
// known. Vendor-specific or non-semantic worker versions stay unknown.
func CapabilitiesForVersion(version string) WorkerCapabilities {
	result := WorkerCapabilities{
		ConnectorPlugins: CapabilitySupported,
		ConfigValidation: CapabilitySupported,
		ConnectorTopics:  CapabilityUnknown,
		ConnectorOffsets: CapabilityUnknown,
		StopConnector:    CapabilityUnknown,
		Source:           "worker_version",
	}
	major, minor, ok := apacheVersion(version)
	if !ok {
		result.Source = "worker_version_unknown"
		return result
	}
	result.ConnectorTopics = supportedSince(major, minor, 2, 5)
	result.ConnectorOffsets = supportedSince(major, minor, 3, 5)
	result.StopConnector = supportedSince(major, minor, 3, 5)
	return result
}

func apacheVersion(version string) (int, int, bool) {
	base := strings.TrimSpace(strings.SplitN(version, "-", 2)[0])
	parts := strings.Split(base, ".")
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil || major < 1 || major > 4 {
		return 0, 0, false
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil || minor < 0 {
		return 0, 0, false
	}
	return major, minor, true
}

func supportedSince(major, minor, requiredMajor, requiredMinor int) CapabilityState {
	if major > requiredMajor || major == requiredMajor && minor >= requiredMinor {
		return CapabilitySupported
	}
	return CapabilityUnsupported
}
