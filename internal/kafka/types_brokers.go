package kafka

import "time"

type Broker struct {
	ID               int32
	Addr             string
	Host             string
	Port             string
	Rack             string
	Controller       bool
	Connected        bool
	StatusStale      bool
	LatencyAvailable bool
	Latency          time.Duration
	CheckedAt        time.Time
	ConnectionError  string
	ResponseQueue    int
}

type BrokerReplicaMetrics struct {
	BrokerID             int32
	MetricsAvailable     bool
	LogDirectoryCount    int
	ReplicaCount         int
	LaggingReplicaCount  int
	FutureReplicaCount   int
	TotalOffsetLag       int64
	MaxOffsetLag         int64
	ReplicaSizeBytes     int64
	TotalBytes           int64
	UsableBytes          int64
	CheckedAt            time.Time
	LeadershipAvailable  bool
	LeaderCount          int
	PreferredLeaderCount int
	LeadershipCheckedAt  time.Time
}

type BrokerLeadershipMetrics struct {
	BrokerID             int32
	LeaderCount          int
	PreferredLeaderCount int
}

type APIVersion struct {
	BrokerID   int32
	BrokerAddr string
	APIKey     int16
	APIName    string
	MinVersion int16
	MaxVersion int16
}

type BrokerCapabilityProfile struct {
	BrokerID   int32
	BrokerAddr string
	APIs       []APIVersion
	Error      string
}

type ClusterCompatibilitySnapshot struct {
	ConfiguredKafkaVersion string
	Compatible             bool
	CompatibilityError     string
	Mixed                  bool
	ObservedBrokerCount    int
	SuccessfulBrokerCount  int
	Profiles               []BrokerCapabilityProfile
	CommonAPIs             []APIVersion
	ProbedAt               time.Time
	ExpiresAt              time.Time
	Stale                  bool
	Source                 string
}

type ClusterFeatureLevel struct {
	Name         string
	SupportedMin int16
	SupportedMax int16
	FinalizedMin int16
	FinalizedMax int16
	Finalized    bool
	BrokerCount  int
}

type ClusterFeatureLevels struct {
	Epoch    int64
	Features []ClusterFeatureLevel
}

type ClusterFeatureUpdate struct {
	Name            string
	MaxVersionLevel int16
	AllowDowngrade  bool
}

type ClusterFeatureUpdateResult struct {
	Name         string
	Code         ErrorCode
	ErrorMessage string
	Retriable    bool
}

type ClusterFeatureUpdatePlan struct {
	Epoch   int64
	Updates []ClusterFeaturePlannedUpdate
}

type UpdateClusterFeaturesRequest struct{ Plan ClusterFeatureUpdatePlan }

type ClusterFeaturePlannedUpdate struct {
	Name             string
	SupportedMin     int16
	SupportedMax     int16
	CurrentFinalized int16
	TargetLevel      int16
	AllowDowngrade   bool
}
