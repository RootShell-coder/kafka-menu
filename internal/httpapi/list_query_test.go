package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestListCursorIsBoundToFilterAndSort(t *testing.T) {
	allowed := map[string]struct{}{"name": {}, "updated": {}}
	firstResponse := httptest.NewRecorder()
	first, ok := parseListQuery(firstResponse, httptest.NewRequest(http.MethodGet, "/?page_size=1&filter=orders&sort=name&order=desc", nil), allowed, allowed, "name")
	if !ok {
		t.Fatalf("parse first query: %s", firstResponse.Body.String())
	}
	_, _, token := pageSlice([]string{"a", "b"}, first)
	if token == "" || token == "MQ" {
		t.Fatalf("expected opaque structured cursor, got %q", token)
	}

	secondResponse := httptest.NewRecorder()
	second, ok := parseListQuery(secondResponse, httptest.NewRequest(http.MethodGet, "/?page_size=1&filter=orders&sort=name&order=desc&page_token="+token, nil), allowed, allowed, "name")
	if !ok || second.Offset != 1 {
		t.Fatalf("parse matching cursor: ok=%v query=%#v body=%s", ok, second, secondResponse.Body.String())
	}

	changedResponse := httptest.NewRecorder()
	if _, ok := parseListQuery(changedResponse, httptest.NewRequest(http.MethodGet, "/?filter=payments&sort=name&order=desc&page_token="+token, nil), allowed, allowed, "name"); ok || changedResponse.Code != http.StatusBadRequest {
		t.Fatalf("changed filter accepted: status=%d body=%s", changedResponse.Code, changedResponse.Body.String())
	}
}

func TestListQueryValidatesFieldMaskAndTimeout(t *testing.T) {
	allowed := fieldSet("name", "state")
	response := httptest.NewRecorder()
	query, ok := parseListQuery(response, httptest.NewRequest(http.MethodGet, "/?fields=state,name,name&timeout_ms=250", nil), allowed, allowed, "name")
	if !ok || len(query.Fields) != 2 || query.Fields[0] != "name" || query.Fields[1] != "state" || query.Timeout != 250*time.Millisecond {
		t.Fatalf("unexpected query: ok=%v query=%#v body=%s", ok, query, response.Body.String())
	}
	ctx, cancel := query.context(context.Background())
	defer cancel()
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 300*time.Millisecond {
		t.Fatalf("timeout was not applied: %v %v", deadline, ok)
	}
	for _, target := range []string{"/?fields=secret", "/?timeout_ms=99", "/?timeout_ms=120001"} {
		response := httptest.NewRecorder()
		if _, ok := parseListQuery(response, httptest.NewRequest(http.MethodGet, target, nil), allowed, allowed, "name"); ok || response.Code != http.StatusBadRequest {
			t.Fatalf("invalid query accepted: %s status=%d", target, response.Code)
		}
	}
}

func TestWriteListJSONAppliesFieldMask(t *testing.T) {
	response := httptest.NewRecorder()
	writeListJSON(response, http.StatusOK, struct {
		Rows  []map[string]string `json:"rows"`
		Total int                 `json:"total"`
	}{Rows: []map[string]string{{"name": "orders", "state": "ready"}}, Total: 1}, "rows", listQuery{Fields: []string{"name"}})
	var body struct {
		Rows  []map[string]any `json:"rows"`
		Total int              `json:"total"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Total != 1 || body.Rows[0]["name"] != "orders" {
		t.Fatalf("unexpected body: %#v", body)
	}
	if _, exists := body.Rows[0]["state"]; exists {
		t.Fatalf("masked field remained: %#v", body.Rows[0])
	}
}

func TestListCursorRejectsMalformedAndChangedSortOrder(t *testing.T) {
	allowed := map[string]struct{}{"name": {}}
	for _, target := range []string{
		"/?page_token=not-valid!",
		"/?sort=name&order=asc&page_token=" + encodeListCursor(25, listQuery{Sort: "name", Desc: true}),
	} {
		response := httptest.NewRecorder()
		if _, ok := parseListQuery(response, httptest.NewRequest(http.MethodGet, target, nil), allowed, allowed, "name"); ok || response.Code != http.StatusBadRequest {
			t.Fatalf("invalid cursor %q accepted: status=%d", target, response.Code)
		}
	}
}
