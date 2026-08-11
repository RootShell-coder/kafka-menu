package kafka

import "github.com/IBM/sarama"

const (
	featureUpgradeTypeSafeUpgrade   int8 = 1
	featureUpgradeTypeSafeDowngrade int8 = 2
)

type clusterFeatureTransport interface {
	Update([]ClusterFeatureUpdate) ([]ClusterFeatureUpdateResult, error)
}

type saramaClusterFeatureTransport struct {
	admin sarama.ClusterAdmin
}

func (t saramaClusterFeatureTransport) Update(updates []ClusterFeatureUpdate) ([]ClusterFeatureUpdateResult, error) {
	request := make([]sarama.FeatureUpdate, 0, len(updates))
	for _, update := range updates {
		upgradeType := featureUpgradeTypeSafeUpgrade
		if update.AllowDowngrade {
			upgradeType = featureUpgradeTypeSafeDowngrade
		}
		request = append(request, sarama.FeatureUpdate{
			Feature:         update.Name,
			MaxVersionLevel: update.MaxVersionLevel,
			UpgradeType:     upgradeType,
		})
	}
	results, err := t.admin.UpdateFeatures(request)
	mapped := make([]ClusterFeatureUpdateResult, 0, len(results))
	for _, result := range results {
		message := ""
		if result.ErrorMessage != nil {
			message = *result.ErrorMessage
		}
		mappedResult := ClusterFeatureUpdateResult{Name: result.Feature, ErrorMessage: message}
		if result.ErrorCode != sarama.ErrNoError {
			mappedResult.Code, mappedResult.Retriable = classifyKafkaError(result.ErrorCode)
		}
		mapped = append(mapped, mappedResult)
	}
	return mapped, err
}
