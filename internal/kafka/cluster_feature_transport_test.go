package kafka

import (
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestClusterFeatureTransportPreservesResultsWithTopLevelError(t *testing.T) {
	broker := sarama.NewMockBroker(t, 1)
	defer broker.Close()
	message := "one feature update was rejected"
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetController(broker.BrokerID()).
			SetBroker(broker.Addr(), broker.BrokerID()),
		"UpdateFeaturesRequest": sarama.NewMockWrapper(&sarama.UpdateFeaturesResponse{
			Version:      1,
			ErrorCode:    sarama.ErrInvalidRequest,
			ErrorMessage: &message,
			Results: []sarama.UpdatableFeatureResult{
				{Feature: "transaction.version"},
				{Feature: "metadata.version", ErrorCode: sarama.ErrInvalidUpdateVersion, ErrorMessage: &message},
			},
		}),
	})
	config := sarama.NewConfig()
	config.Version = sarama.V4_0_0_0
	config.Admin.Retry.Max = 0
	admin, err := sarama.NewClusterAdmin([]string{broker.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()

	results, updateErr := (saramaClusterFeatureTransport{admin: admin}).Update([]ClusterFeatureUpdate{
		{Name: "transaction.version", MaxVersionLevel: 1, AllowDowngrade: true},
		{Name: "metadata.version", MaxVersionLevel: 25, AllowDowngrade: true},
	})
	if updateErr == nil || !strings.Contains(updateErr.Error(), message) {
		t.Fatalf("error=%v, want top-level Kafka error", updateErr)
	}
	if len(results) != 2 || results[0].Name != "transaction.version" || results[0].Code != "" || results[1].Name != "metadata.version" || results[1].Code != ErrorCodeInvalidUpdateVersion {
		t.Fatalf("results=%#v", results)
	}
}

func TestClusterFeatureLostResponseIsOutcomeUnknownWithoutRetry(t *testing.T) {
	broker := sarama.NewMockBroker(t, 1)
	defer broker.Close()
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetController(broker.BrokerID()).
			SetBroker(broker.Addr(), broker.BrokerID()),
		// Deliberately omit UpdateFeaturesResponse. The broker records and accepts
		// the request but writes no response, modelling a lost acknowledgement.
	})
	config := sarama.NewConfig()
	config.Version = sarama.V4_0_0_0
	config.Net.ReadTimeout = 200 * time.Millisecond
	config.Net.WriteTimeout = 200 * time.Millisecond
	config.Admin.Timeout = 200 * time.Millisecond
	config.Admin.Retry.Max = 0
	admin, err := sarama.NewClusterAdmin([]string{broker.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()

	_, transportErr := admin.UpdateFeatures([]sarama.FeatureUpdate{{Feature: "transaction.version", MaxVersionLevel: 1, UpgradeType: featureUpgradeTypeSafeDowngrade}})
	if transportErr == nil {
		t.Fatal("lost UpdateFeatures response unexpectedly succeeded")
	}
	result, operationErr := failedExecutedWrite("cluster.update_features", []OperationTarget{{Type: "cluster_feature", Name: "transaction.version"}}, transportErr)
	if operationErr == nil || result.Status != OperationStatusOutcomeUnknown || result.Targets[0].Error == nil || !result.Targets[0].Error.OutcomeUnknown {
		t.Fatalf("result=%#v error=%v", result, operationErr)
	}
	requests := 0
	for _, exchange := range broker.History() {
		if _, ok := exchange.Request.(*sarama.UpdateFeaturesRequest); ok {
			requests++
		}
	}
	if requests != 1 {
		t.Fatalf("UpdateFeatures requests=%d, want exactly one without blind retry", requests)
	}
}
