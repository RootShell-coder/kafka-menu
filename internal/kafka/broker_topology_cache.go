package kafka

import "sync"

type brokerTopologySnapshot struct {
	brokers      []Broker
	controllerID int32
}

type brokerTopologyCache struct {
	mu       sync.RWMutex
	clusters map[string]brokerTopologySnapshot
}

func newBrokerTopologyCache() *brokerTopologyCache {
	return &brokerTopologyCache{clusters: make(map[string]brokerTopologySnapshot)}
}

func (c *brokerTopologyCache) set(clusterID string, brokers []Broker, controllerID int32) {
	if c == nil || len(brokers) == 0 {
		return
	}
	c.mu.Lock()
	c.clusters[clusterID] = brokerTopologySnapshot{brokers: cloneBrokers(brokers), controllerID: controllerID}
	c.mu.Unlock()
}

func (c *brokerTopologyCache) get(clusterID string) ([]Broker, int32, bool) {
	if c == nil {
		return nil, -1, false
	}
	c.mu.RLock()
	snapshot, ok := c.clusters[clusterID]
	c.mu.RUnlock()
	if !ok {
		return nil, -1, false
	}
	return cloneBrokers(snapshot.brokers), snapshot.controllerID, true
}

func cloneBrokers(brokers []Broker) []Broker {
	return append([]Broker(nil), brokers...)
}
