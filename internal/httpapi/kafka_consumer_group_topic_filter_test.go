package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestConsumerGroupsEndpointFiltersByCommittedTopic(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeKafkaMetadataReader{
		groups: []kafka.ConsumerGroupSummary{{GroupID: "alpha"}, {GroupID: "beta"}, {GroupID: "empty"}},
		batchOffsets: map[string][]kafka.GroupOffsetSummary{
			"alpha": {{GroupID: "alpha", Topic: "orders", Partition: 0, Lag: 2}},
			"beta":  {{GroupID: "beta", Topic: "payments", Partition: 0, Lag: 4}},
		},
	}
	New(Options{Kafka: reader}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups?topic=orders&page_size=25", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	var body ConsumerGroupsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Total != 1 || len(body.Groups) != 1 || body.Groups[0].GroupID != "alpha" {
		t.Fatalf("topic-filtered groups = %#v", body)
	}
}

func TestConsumerGroupsTopicFilterBindsPageTokenToTopic(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeKafkaMetadataReader{
		groups: []kafka.ConsumerGroupSummary{{GroupID: "alpha"}, {GroupID: "beta"}, {GroupID: "gamma"}},
		batchOffsets: map[string][]kafka.GroupOffsetSummary{
			"alpha": {{GroupID: "alpha", Topic: "orders", Partition: 0}},
			"beta":  {{GroupID: "beta", Topic: "orders", Partition: 0}},
			"gamma": {{GroupID: "gamma", Topic: "payments", Partition: 0}},
		},
	}
	New(Options{Kafka: reader}).Register(mux)
	first := httptest.NewRecorder()
	mux.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups?topic=orders&page_size=1", nil))
	var page ConsumerGroupsResponse
	if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.NextPageToken == "" {
		t.Fatal("expected next page token")
	}

	sameTopic := httptest.NewRecorder()
	mux.ServeHTTP(sameTopic, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups?topic=orders&page_size=1&page_token="+url.QueryEscape(page.NextPageToken), nil))
	if sameTopic.Code != http.StatusOK {
		t.Fatalf("same topic status=%d: %s", sameTopic.Code, sameTopic.Body.String())
	}
	differentTopic := httptest.NewRecorder()
	mux.ServeHTTP(differentTopic, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups?topic=payments&page_size=1&page_token="+url.QueryEscape(page.NextPageToken), nil))
	if differentTopic.Code != http.StatusBadRequest {
		t.Fatalf("different topic status=%d: %s", differentTopic.Code, differentTopic.Body.String())
	}
}
