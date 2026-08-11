package ksqldb

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAnalyzeStatementSeparatesKSQLDBOperations(t *testing.T) {
	tests := []struct {
		sql       string
		class     StatementClass
		dangerous bool
		object    string
	}{
		{"SHOW STREAMS;", StatementMetadata, false, ""},
		{"SELECT * FROM ORDERS;", StatementPullQuery, false, "ORDERS"},
		{"SELECT * FROM ORDERS EMIT CHANGES;", StatementPushQuery, false, "ORDERS"},
		{"CREATE STREAM OUTPUT AS SELECT * FROM ORDERS;", StatementDDL, false, "OUTPUT"},
		{"INSERT INTO OUTPUT SELECT * FROM ORDERS;", StatementDML, false, "OUTPUT"},
		{"DELETE FROM OUTPUT WHERE ID = 1;", StatementDML, true, "OUTPUT"},
		{"DROP STREAM OUTPUT;", StatementDDL, true, "OUTPUT"},
		{"TERMINATE CSAS_1;", StatementTerminate, true, "CSAS_1"},
	}
	for _, test := range tests {
		analysis, err := AnalyzeStatement(test.sql)
		if err != nil {
			t.Fatalf("AnalyzeStatement(%q): %v", test.sql, err)
		}
		if analysis.Class != test.class || analysis.Dangerous != test.dangerous {
			t.Errorf("AnalyzeStatement(%q) = %#v", test.sql, analysis)
		}
		if test.object != "" && (len(analysis.Objects) == 0 || analysis.Objects[0] != test.object) {
			t.Errorf("AnalyzeStatement(%q) objects = %v, want first %s", test.sql, analysis.Objects, test.object)
		}
	}
	if _, err := AnalyzeStatement("SELECT * FROM A; DROP STREAM B;"); err == nil {
		t.Fatal("multiple statements were accepted")
	}
}

func TestPullSQLCapsExistingLimitAndReportsBoundedStats(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			KSQL string `json:"ksql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if request.KSQL != "SELECT * FROM ORDERS LIMIT 3;" {
			t.Fatalf("bounded statement = %q", request.KSQL)
		}
		_, _ = w.Write([]byte(`[{"header":{"schema":"ID STRING, ACTIVE BOOLEAN, TOTAL DOUBLE"}},{"row":{"columns":["a",true,10.5]}},{"row":{"columns":["b",false,20]}},{"row":{"columns":["c",true,30]}}]`))
	}))
	defer server.Close()

	result, stats, err := NewService().PullSQL(context.Background(), Config{URL: server.URL}, "SELECT * FROM ORDERS LIMIT 50;", QueryLimits{Rows: 2, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 2 || stats.Rows != 2 || !stats.Truncated || stats.Bytes == 0 || stats.Elapsed <= 0 {
		t.Fatalf("unexpected bounded result=%#v stats=%#v", result, stats)
	}
	if result.Rows[0][1] != true || result.Rows[0][2] != 10.5 || len(result.Raw) == 0 {
		t.Fatalf("typed/raw result was not preserved: %#v", result)
	}
}

func TestStreamQueryIsRowAndByteBoundAndClosesUpstream(t *testing.T) {
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		flusher := w.(http.Flusher)
		for _, payload := range []string{
			`{"queryId":"q1","columnNames":["ID"]}`,
			`{"row":{"columns":[1]}}`,
			`{"row":{"columns":[2]}}`,
		} {
			_, _ = w.Write([]byte(payload + "\n"))
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	items := make([]StreamItem, 0)
	stats, err := NewService().StreamQuery(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "SELECT * FROM ORDERS EMIT CHANGES;", QueryLimits{Rows: 1, Bytes: 4096}, func(item StreamItem) error {
		items = append(items, item)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rows != 1 || !stats.Truncated || len(items) != 2 {
		t.Fatalf("unexpected stream stats=%#v items=%d", stats, len(items))
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("upstream request was not closed after row limit")
	}
}

func TestStreamQueryPropagatesConsumerCancellation(t *testing.T) {
	sentinel := errors.New("browser disconnected")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"row":{"columns":[1]}}`))
	}))
	defer server.Close()

	_, err := NewService().StreamQuery(context.Background(), Config{URL: server.URL}, "SELECT * FROM ORDERS EMIT CHANGES;", QueryLimits{Rows: 10, Bytes: 4096}, func(StreamItem) error {
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("stream cancellation error = %v", err)
	}
}

func TestPullSQLRejectsNonPullAndSmallByteLimit(t *testing.T) {
	service := NewService()
	if _, _, err := service.PullSQL(context.Background(), Config{}, "SELECT * FROM A EMIT CHANGES;", QueryLimits{}); err == nil || !strings.Contains(err.Error(), "without EMIT") {
		t.Fatalf("push query rejection = %v", err)
	}
	if _, _, err := service.PullSQL(context.Background(), Config{}, "SELECT * FROM A;", QueryLimits{Rows: 1, Bytes: 10}); err == nil || !strings.Contains(err.Error(), "byte limit") {
		t.Fatalf("byte limit rejection = %v", err)
	}
}

func TestPullSQLRejectsMalformedRows(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"header":{"schema":"ID STRING"}},{"row":{"columns":"not-an-array"}}]`))
	}))
	defer server.Close()
	_, _, err := NewService().PullSQL(context.Background(), Config{URL: server.URL}, "SELECT * FROM ORDERS;", QueryLimits{Rows: 10, Bytes: 4096})
	if err == nil || !strings.Contains(err.Error(), "columns must be an array") {
		t.Fatalf("malformed row error=%v", err)
	}
}
