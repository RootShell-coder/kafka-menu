package ksqldb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServiceServerInfo(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/info" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"KsqlServerInfo":{"version":"8.3.0","kafkaClusterId":"cluster-1","ksqlServiceId":"kafkamenu_","serverStatus":"RUNNING"}}`))
	}))
	defer server.Close()

	info, err := NewService().ServerInfo(context.Background(), Config{URL: server.URL + "/", Timeout: time.Second})
	if err != nil {
		t.Fatalf("server info: %v", err)
	}
	if info.Version != "8.3.0" || info.KafkaClusterID != "cluster-1" || info.ServiceID != "kafkamenu_" || info.ServerStatus != "RUNNING" {
		t.Fatalf("unexpected info: %#v", info)
	}
}

func TestServiceServerInfoRejectsInvalidURL(t *testing.T) {
	_, err := NewService().ServerInfo(context.Background(), Config{URL: "localhost:8088"})
	if err == nil {
		t.Fatal("expected invalid URL error")
	}
}

func TestServiceListMetadata(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ksql" || r.Method != http.MethodPost {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		var request struct {
			KSQL string `json:"ksql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		switch request.KSQL {
		case "SHOW STREAMS;":
			_, _ = w.Write([]byte(`[{"streams":[{"name":"ORDERS_STREAM","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON"}]}]`))
		case "SHOW TABLES;":
			_, _ = w.Write([]byte(`[{"tables":[{"name":"ORDERS_TABLE","topic":"orders-table","keyFormat":"KAFKA","valueFormat":"AVRO"}]}]`))
		case "SHOW TOPICS;":
			_, _ = w.Write([]byte(`[{"topics":[{"name":"orders","partitions":6,"replicas":3}]}]`))
		case "SHOW QUERIES;":
			_, _ = w.Write([]byte(`[{"queries":[{"id":"CSAS_1","status":"RUNNING","sinkKafkaTopic":"orders-out"}]}]`))
		default:
			t.Fatalf("unexpected statement: %s", request.KSQL)
		}
	}))
	defer server.Close()

	objects, err := NewService().ListMetadata(context.Background(), Config{URL: server.URL, Timeout: time.Second})
	if err != nil {
		t.Fatalf("list metadata: %v", err)
	}
	if len(objects) != 4 {
		t.Fatalf("expected 4 metadata objects, got %#v", objects)
	}
	if objects[0].Kind != "QUERY" || objects[0].Name != "CSAS_1" || objects[0].Status != "RUNNING" {
		t.Fatalf("unexpected query object: %#v", objects[0])
	}
	if objects[3].Kind != "TOPIC" || objects[3].Partitions != "6" || objects[3].Replicas != "3" {
		t.Fatalf("unexpected topic object: %#v", objects[3])
	}
}

func TestServiceDescribeSource(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			KSQL string `json:"ksql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if request.KSQL != "DESCRIBE EXTENDED ORDERS_STREAM;" {
			t.Fatalf("unexpected statement: %s", request.KSQL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"sourceDescription":{"name":"ORDERS_STREAM","type":"STREAM","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON","fields":[{"name":"ID","schema":"STRING"}],"statement":"CREATE STREAM ORDERS_STREAM ..."}}]`))
	}))
	defer server.Close()

	detail, err := NewService().DescribeSource(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "ORDERS_STREAM")
	if err != nil {
		t.Fatalf("describe source: %v", err)
	}
	if detail.Title != "ORDERS_STREAM" || len(detail.Rows) == 0 || !strings.Contains(detail.Text, "ID: STRING") {
		t.Fatalf("unexpected detail: %#v", detail)
	}
}

func TestServiceExplainQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			KSQL string `json:"ksql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if request.KSQL != "EXPLAIN CSAS_1;" {
			t.Fatalf("unexpected statement: %s", request.KSQL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"queryDescription":{"id":"CSAS_1","queryType":"PERSISTENT","state":"RUNNING","sources":["ORDERS_STREAM"],"sinks":["ORDERS_OUT"],"statementText":"CREATE STREAM ORDERS_OUT AS SELECT * FROM ORDERS_STREAM;"}}]`))
	}))
	defer server.Close()

	detail, err := NewService().ExplainQuery(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "CSAS_1")
	if err != nil {
		t.Fatalf("explain query: %v", err)
	}
	if detail.Title != "CSAS_1" || len(detail.Rows) == 0 || !strings.Contains(detail.Text, "CREATE STREAM") {
		t.Fatalf("unexpected detail: %#v", detail)
	}
}

func TestServicePullQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/query" || r.Method != http.MethodPost {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		var request struct {
			KSQL string `json:"ksql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if request.KSQL != "SELECT * FROM ORDERS_TABLE LIMIT 2;" {
			t.Fatalf("unexpected statement: %s", request.KSQL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{"header":{"schema":"` + "`ID` STRING, `TOTAL` DOUBLE" + `"}},
			{"row":{"columns":["o1",10.5]}},
			{"row":{"columns":["o2",20]}}
		]`))
	}))
	defer server.Close()

	result, err := NewService().PullQuery(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "ORDERS_TABLE", 2)
	if err != nil {
		t.Fatalf("pull query: %v", err)
	}
	if len(result.Columns) != 2 || result.Columns[0] != "ID" || len(result.Rows) != 2 || result.Rows[0][0] != "o1" {
		t.Fatalf("unexpected query result: %#v", result)
	}
}

func TestServicePullQueryRejectsUnsafeIdentifier(t *testing.T) {
	_, err := NewService().PullQuery(context.Background(), Config{URL: "http://localhost:8088"}, "ORDERS; DROP STREAM X;", 10)
	if err == nil {
		t.Fatal("expected unsafe identifier error")
	}
}

func TestServicePullQueryRejectsLargeLimit(t *testing.T) {
	_, err := NewService().PullQuery(context.Background(), Config{URL: "http://localhost:8088"}, "ORDERS", 501)
	if err == nil {
		t.Fatal("expected limit validation error")
	}
}

func TestServiceTerminateQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			KSQL string `json:"ksql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if request.KSQL != "TERMINATE CSAS_1;" {
			t.Fatalf("unexpected statement: %s", request.KSQL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"commandStatus":{"status":"SUCCESS"}}]`))
	}))
	defer server.Close()

	if err := NewService().TerminateQuery(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "CSAS_1"); err != nil {
		t.Fatalf("terminate query: %v", err)
	}
}

func TestServiceRejectsUnsafeIdentifier(t *testing.T) {
	_, err := NewService().DescribeSource(context.Background(), Config{URL: "http://localhost:8088"}, "ORDERS; DROP STREAM X;")
	if err == nil {
		t.Fatal("expected unsafe identifier error")
	}
}

func TestDecodeLimitedJSONRejectsOversizedResponse(t *testing.T) {
	var target map[string]string
	err := decodeLimitedJSON(strings.NewReader(`{"value":"large"}`), &target, 8)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized response error = %v", err)
	}
}

func TestServiceRejectsCredentialsInURL(t *testing.T) {
	_, err := NewService().ServerInfo(context.Background(), Config{URL: "https://user:password@example.test"})
	if err == nil || !strings.Contains(err.Error(), "must not contain credentials") {
		t.Fatalf("credential URL error = %v", err)
	}
}

func TestServiceUsesWriteOnlyBasicAuthentication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		if !ok || username != "ksql-user" || password != "secret-value" {
			t.Fatalf("basic credentials were not applied")
		}
		_, _ = w.Write([]byte(`{"KsqlServerInfo":{"version":"1.0"}}`))
	}))
	defer server.Close()

	info, err := NewService().ServerInfo(context.Background(), Config{
		URL: server.URL, AuthType: "basic", Username: "ksql-user", Password: "secret-value",
	})
	if err != nil || info.Version != "1.0" {
		t.Fatalf("authenticated server info=%#v err=%v", info, err)
	}
}

func TestServiceRejectsIncompleteAuthenticationWithoutCallingUpstream(t *testing.T) {
	called := false
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer server.Close()

	_, err := NewService().ServerInfo(context.Background(), Config{URL: server.URL, AuthType: "bearer"})
	if err == nil || called || strings.Contains(err.Error(), "secret") {
		t.Fatalf("invalid auth err=%v called=%t", err, called)
	}
}
