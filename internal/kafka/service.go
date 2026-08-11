package kafka

import (
	"context"
	"fmt"
)

type Service struct {
	factory                   AdminFactory
	featureCache              *clusterFeatureCache
	reassignmentProgressCache *reassignmentProgressCache
	brokerTopologyCache       *brokerTopologyCache
	scheduler                 *clusterScheduler
}

func NewService(factory AdminFactory) Service {
	service, _ := NewServiceWithOptions(factory, DefaultSchedulerOptions())
	return service
}

func NewServiceWithOptions(factory AdminFactory, schedulerOptions SchedulerOptions) (Service, error) {
	if schedulerOptions == (SchedulerOptions{}) {
		schedulerOptions = DefaultSchedulerOptions()
	}
	if err := schedulerOptions.Validate(); err != nil {
		return Service{}, err
	}
	return Service{
		factory:                   factory,
		featureCache:              newClusterFeatureCache(defaultFeatureCacheTTL),
		reassignmentProgressCache: newReassignmentProgressCache(defaultReassignmentProgressCacheTTL),
		brokerTopologyCache:       newBrokerTopologyCache(),
		scheduler:                 newClusterScheduler(schedulerOptions),
	}, nil
}

func (s Service) Close() {
	if s.scheduler != nil {
		s.scheduler.Close()
	}
}
func (s Service) SchedulerSnapshot(clusterID string) SchedulerSnapshot {
	if s.scheduler == nil {
		return SchedulerSnapshot{}
	}
	return s.scheduler.Snapshot(clusterID)
}

func (s Service) InvalidateClusterFeatures(clusterID string) {
	s.featureCache.invalidateCluster(clusterID)
}

func (s Service) TestConnection(ctx context.Context, cfg ClusterConfig) (ClusterInfo, error) {
	return s.testConnectionWithFactory(ctx, cfg, s.factory.NewAdmin)
}

func (s Service) TestConnectionWithSecret(ctx context.Context, cfg ClusterConfig, secret ClusterSecret) (ClusterInfo, error) {
	factory, ok := s.factory.(CandidateSecretAdminFactory)
	if !ok {
		return ClusterInfo{}, fmt.Errorf("candidate Kafka secret testing is not supported")
	}
	return s.testConnectionWithFactory(ctx, cfg, func(config ClusterConfig) (AdminClient, error) {
		return factory.NewAdminWithSecret(config, secret)
	})
}

func (s Service) testConnectionWithFactory(ctx context.Context, cfg ClusterConfig, open func(ClusterConfig) (AdminClient, error)) (ClusterInfo, error) {
	if err := cfg.Validate(); err != nil {
		return ClusterInfo{}, err
	}
	info, err := executeAdminWithFactory(ctx, s, cfg, open, func(admin AdminClient) (ClusterInfo, error) {
		return testConnectionWithAdminClient(cfg, admin)
	})
	if len(info.Brokers) > 0 {
		for index := range info.Brokers {
			info.Brokers[index].Controller = info.Brokers[index].ID == info.ControllerID
		}
		s.brokerTopologyCache.set(cfg.ID, info.Brokers, info.ControllerID)
	}
	return info, err
}

func testConnectionWithAdmin(cfg ClusterConfig, open func(ClusterConfig) (AdminClient, error)) (ClusterInfo, error) {
	admin, err := open(cfg)
	if err != nil {
		return ClusterInfo{}, fmt.Errorf("create kafka admin client: %w", err)
	}
	defer admin.Close()
	return testConnectionWithAdminClient(cfg, admin)
}

func testConnectionWithAdminClient(cfg ClusterConfig, admin AdminClient) (ClusterInfo, error) {

	brokers, controllerID, err := admin.DescribeCluster()
	if err != nil {
		return ClusterInfo{}, fmt.Errorf("describe kafka cluster: %w", err)
	}

	topics, err := admin.ListTopics()
	if err != nil {
		return ClusterInfo{}, fmt.Errorf("list kafka topics: %w", err)
	}

	groups, err := admin.ListConsumerGroups()
	if err != nil {
		return ClusterInfo{}, fmt.Errorf("list kafka consumer groups: %w", err)
	}

	return ClusterInfo{
		ClusterName:  cfg.Name,
		ControllerID: controllerID,
		Brokers:      brokers,
		Topics:       topics,
		Groups:       groups,
	}, nil
}

func (info ClusterInfo) Overview() Overview {
	partitions := 0
	for _, topic := range info.Topics {
		partitions += topic.PartitionCount
	}

	return Overview{
		ClusterName:    info.ClusterName,
		ControllerID:   info.ControllerID,
		BrokerCount:    len(info.Brokers),
		TopicCount:     len(info.Topics),
		PartitionCount: partitions,
		GroupCount:     len(info.Groups),
	}
}
