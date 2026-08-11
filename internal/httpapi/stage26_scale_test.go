package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestStage26HighCardinalityListsStayPagedAndBounded(t *testing.T) {
	kafkaReader := &fakeKafkaMetadataReader{}
	for index := 0; index < 10_000; index++ {
		kafkaReader.topics = append(kafkaReader.topics, kafka.TopicSummary{Name: fmt.Sprintf("topic-%05d", index), PartitionCount: 3, ReplicationFactor: 1})
	}
	for index := 0; index < 5_000; index++ {
		kafkaReader.groups = append(kafkaReader.groups, kafka.ConsumerGroupSummary{GroupID: fmt.Sprintf("group-%05d", index), State: "Stable", Members: 1})
	}
	schemaReader := &fakeSchemaRegistryReader{}
	for index := 0; index < 10_000; index++ {
		schemaReader.subjects = append(schemaReader.subjects, schemaregistry.Subject{Name: fmt.Sprintf("subject-%05d", index)})
	}
	connectReader := &fakeKafkaConnect{}
	for index := 0; index < 1_000; index++ {
		connectReader.connectorSnapshot.Connectors = append(connectReader.connectorSnapshot.Connectors, kafkaconnect.Connector{Name: fmt.Sprintf("connector-%04d", index), Type: "source", State: "RUNNING"})
	}

	mux := http.NewServeMux()
	New(Options{
		Kafka: kafkaReader, SchemaRegistry: schemaReader, SchemaRegistryURL: "http://schema-registry:8081",
		KafkaConnect: connectReader, KafkaConnectURL: "http://kafka-connect:8083",
	}).Register(mux)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()

	assertScalePage[TopicsResponse](t, mux, "/api/v1/topics?page_size=25", 10_000, func(page TopicsResponse) (int, int) { return len(page.Topics), page.Total })
	assertScalePage[ConsumerGroupsResponse](t, mux, "/api/v1/consumer-groups?page_size=25", 5_000, func(page ConsumerGroupsResponse) (int, int) { return len(page.Groups), page.Total })
	assertScalePage[SchemaSubjectsResponse](t, mux, "/api/v1/schema-registry/subjects?page_size=25", 10_000, func(page SchemaSubjectsResponse) (int, int) { return len(page.Subjects), page.Total })
	assertScalePage[kafkaConnectorsResponse](t, mux, "/api/v1/kafka-connect/connectors?page_size=25", 1_000, func(page kafkaConnectorsResponse) (int, int) { return len(page.Connectors), page.Total })

	runtime.ReadMemStats(&after)
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("high-cardinality pages took %s, want <= 5s", elapsed)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 256<<20 {
		t.Fatalf("high-cardinality pages allocated %d bytes, want <= 256 MiB", allocated)
	}
}

func assertScalePage[T any](t *testing.T, mux *http.ServeMux, path string, total int, counts func(T) (int, int)) {
	t.Helper()
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
	if response.Code != http.StatusOK {
		t.Fatalf("%s status=%d body=%s", path, response.Code, response.Body.String())
	}
	var page T
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	rows, actualTotal := counts(page)
	if rows != 25 || actualTotal != total {
		t.Fatalf("%s returned rows=%d total=%d", path, rows, actualTotal)
	}
}
