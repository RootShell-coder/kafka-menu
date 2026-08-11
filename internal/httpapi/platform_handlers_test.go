package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestSchemaRegistryEndpointsReturnSubjectsSchemaAndConfig(t *testing.T) {
	mux := http.NewServeMux()
	fakeSchema := &fakeSchemaRegistryReader{
		subjects:      []schemaregistry.Subject{{Name: "orders-value"}},
		versions:      []int{1, 2},
		schema:        schemaregistry.Schema{Subject: "orders-value", Version: 2, ID: 7, SchemaType: "AVRO", Schema: `{"type":"record"}`},
		globalCompat:  schemaregistry.Compatibility{Level: "BACKWARD"},
		subjectCompat: schemaregistry.Compatibility{Level: "FULL"},
	}
	New(Options{SchemaRegistry: fakeSchema, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)

	subjectsResponse := httptest.NewRecorder()
	mux.ServeHTTP(subjectsResponse, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects", nil))
	if subjectsResponse.Code != http.StatusOK {
		t.Fatalf("subjects status = %d", subjectsResponse.Code)
	}
	var subjects SchemaSubjectsResponse
	if err := json.Unmarshal(subjectsResponse.Body.Bytes(), &subjects); err != nil {
		t.Fatalf("decode subjects: %v", err)
	}
	if subjects.Total != 1 || subjects.Subjects[0].Name != "orders-value" {
		t.Fatalf("unexpected subjects: %#v", subjects)
	}

	versionsResponse := httptest.NewRecorder()
	mux.ServeHTTP(versionsResponse, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects/orders-value/versions", nil))
	var versions SchemaVersionsResponse
	if err := json.Unmarshal(versionsResponse.Body.Bytes(), &versions); err != nil {
		t.Fatalf("decode versions: %v", err)
	}
	if versions.Total != 2 || fakeSchema.lastSubject != "orders-value" {
		t.Fatalf("unexpected versions: %#v subject=%q", versions, fakeSchema.lastSubject)
	}

	schemaResponse := httptest.NewRecorder()
	mux.ServeHTTP(schemaResponse, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects/orders-value/versions/2", nil))
	var schema SchemaResponse
	if err := json.Unmarshal(schemaResponse.Body.Bytes(), &schema); err != nil {
		t.Fatalf("decode schema: %v", err)
	}
	if schema.Schema.ID != 7 || fakeSchema.lastVersion != 2 {
		t.Fatalf("unexpected schema: %#v version=%d", schema, fakeSchema.lastVersion)
	}

	configResponse := httptest.NewRecorder()
	mux.ServeHTTP(configResponse, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects/orders-value/config", nil))
	var config CompatibilityResponse
	if err := json.Unmarshal(configResponse.Body.Bytes(), &config); err != nil {
		t.Fatalf("decode config: %v", err)
	}
	if config.Level != "FULL" || fakeSchema.lastConfigSubj != "orders-value" {
		t.Fatalf("unexpected config: %#v subject=%q", config, fakeSchema.lastConfigSubj)
	}
}

func TestSchemaSubjectSummariesReturnVisibleSubjectMetadata(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{
		versions:      []int{1, 2},
		schema:        schemaregistry.Schema{Subject: "orders-value", Version: 2, ID: 17, SchemaType: "JSON", References: []schemaregistry.SchemaReference{{Name: "common", Subject: "common-value", Version: 1}}},
		subjectCompat: schemaregistry.Compatibility{Level: "FULL"},
	}
	New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subject-summaries?subject=orders-value", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("summary status = %d body=%s", response.Code, response.Body.String())
	}
	var body SchemaSubjectSummariesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode summaries: %v", err)
	}
	if body.EndpointStatus != "online" || len(body.Summaries) != 1 {
		t.Fatalf("unexpected summaries response: %#v", body)
	}
	summary := body.Summaries[0]
	if summary.Name != "orders-value" || summary.VersionCount != 2 || summary.LatestVersion != 2 || summary.LatestID != 17 || summary.SchemaType != "JSON" || summary.Compatibility != "FULL" || summary.ReferenceCount != 1 {
		t.Fatalf("unexpected subject summary: %#v", summary)
	}
}

func TestSchemaSubjectSummariesRequireBoundedSubjects(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{SchemaRegistry: &fakeSchemaRegistryReader{}, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subject-summaries", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("summary status = %d body=%s", response.Code, response.Body.String())
	}
}

func TestSchemaRegistryEndpointReportsMissingURL(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{SchemaRegistry: &fakeSchemaRegistryReader{}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects", nil))

	var body SchemaSubjectsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.ErrorMessage == "" {
		t.Fatal("expected missing URL error message")
	}
}

func TestSchemaSubjectsFiltersSortsAndPaginates(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{subjects: []schemaregistry.Subject{{Name: "payments-value"}, {Name: "orders-z"}, {Name: "orders-a"}}}
	New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	first := httptest.NewRecorder()
	mux.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects?filter=orders&sort=name&order=asc&page_size=1", nil))
	var page SchemaSubjectsResponse
	if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if first.Code != http.StatusOK || page.Total != 2 || len(page.Subjects) != 1 || page.Subjects[0].Name != "orders-a" || page.NextPageToken == "" {
		t.Fatalf("unexpected first page: %#v", page)
	}
	second := httptest.NewRecorder()
	mux.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects?filter=orders&sort=name&order=asc&page_size=1&page_token="+page.NextPageToken, nil))
	page = SchemaSubjectsResponse{}
	if err := json.Unmarshal(second.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Subjects) != 1 || page.Subjects[0].Name != "orders-z" || page.NextPageToken != "" {
		t.Fatalf("unexpected second page: %#v", page)
	}
}

func TestKSQLDBEndpointsReturnInfoObjectsDetailsAndQuery(t *testing.T) {
	mux := http.NewServeMux()
	fakeKSQL := &fakeKSQLDBReader{
		info:    ksqldb.ServerInfo{Version: "8.3.0", KafkaClusterID: "cluster-1", ServiceID: "ksql_", ServerStatus: "RUNNING"},
		objects: []ksqldb.Object{{Kind: "STREAM", Name: "ORDERS_STREAM", Topic: "orders", KeyFormat: "KAFKA", ValueFormat: "JSON"}},
		detail:  ksqldb.Detail{Title: "ORDERS_STREAM", Rows: []ksqldb.Property{{Name: "Type", Value: "STREAM"}}},
		query:   ksqldb.QueryResult{Columns: []string{"ID"}, Rows: [][]any{{"1"}}},
	}
	New(Options{KSQLDB: fakeKSQL, KSQLDBURL: "http://ksqldb:8088"}).Register(mux)

	infoResponse := httptest.NewRecorder()
	mux.ServeHTTP(infoResponse, httptest.NewRequest(http.MethodGet, "/api/v1/ksqldb/info", nil))
	var info KSQLInfoResponse
	if err := json.Unmarshal(infoResponse.Body.Bytes(), &info); err != nil {
		t.Fatalf("decode info: %v", err)
	}
	if info.Info.ServerStatus != "RUNNING" {
		t.Fatalf("unexpected info: %#v", info)
	}

	objectsResponse := httptest.NewRecorder()
	mux.ServeHTTP(objectsResponse, httptest.NewRequest(http.MethodGet, "/api/v1/ksqldb/objects", nil))
	var objects KSQLObjectsResponse
	if err := json.Unmarshal(objectsResponse.Body.Bytes(), &objects); err != nil {
		t.Fatalf("decode objects: %v", err)
	}
	if objects.Total != 1 || objects.Objects[0].Name != "ORDERS_STREAM" {
		t.Fatalf("unexpected objects: %#v", objects)
	}

	sourceResponse := httptest.NewRecorder()
	mux.ServeHTTP(sourceResponse, httptest.NewRequest(http.MethodGet, "/api/v1/ksqldb/sources/ORDERS_STREAM", nil))
	if fakeKSQL.lastSource != "ORDERS_STREAM" {
		t.Fatalf("source = %q, want ORDERS_STREAM", fakeKSQL.lastSource)
	}

	queryResponse := httptest.NewRecorder()
	mux.ServeHTTP(queryResponse, httptest.NewRequest(http.MethodGet, "/api/v1/ksqldb/query?source=ORDERS_STREAM&limit=2", nil))
	var query KSQLQueryResponse
	if err := json.Unmarshal(queryResponse.Body.Bytes(), &query); err != nil {
		t.Fatalf("decode query: %v", err)
	}
	if fakeKSQL.lastLimit != 2 || query.Result.Rows[0][0] != "1" {
		t.Fatalf("unexpected query result: %#v limit=%d", query, fakeKSQL.lastLimit)
	}
}

func TestKSQLObjectsFiltersSortsAndPaginates(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeKSQLDBReader{objects: []ksqldb.Object{{Kind: "TABLE", Name: "ORDERS_TABLE", Topic: "orders-table"}, {Kind: "STREAM", Name: "ORDERS_STREAM", Topic: "orders"}, {Kind: "STREAM", Name: "PAYMENTS", Topic: "payments"}}}
	New(Options{KSQLDB: reader, KSQLDBURL: "http://ksqldb:8088"}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/ksqldb/objects?filter=orders&sort=kind&order=asc&page_size=1", nil))
	var page KSQLObjectsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || page.Total != 2 || len(page.Objects) != 1 || page.Objects[0].Kind != "STREAM" || page.NextPageToken == "" {
		t.Fatalf("unexpected objects page: %#v", page)
	}
}
