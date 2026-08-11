package schemaregistry

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestServiceRegistersAdvertisedSchemaOptions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/subjects/orders-value/versions" || r.URL.Query().Get("normalize") != "true" {
			t.Fatalf("unexpected registration URL: %s", r.URL.String())
		}
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if len(body["metadata"]) == 0 || len(body["ruleSet"]) == 0 {
			t.Fatalf("advanced schema options missing: %s", body)
		}
		_, _ = w.Write([]byte(`{"id":42}`))
	}))
	defer server.Close()

	result, err := NewService().RegisterSchema(context.Background(), Config{URL: server.URL}, RegisterSchemaRequest{
		Subject: "orders-value", SchemaType: "AVRO", Schema: `{"type":"record","name":"Order","fields":[]}`, Normalize: true,
		Metadata: &SchemaMetadata{Properties: map[string]string{"owner": "payments"}, Sensitive: []string{"token"}},
		RuleSet:  &SchemaRuleSet{DomainRules: []SchemaRule{{Name: "valid-order", Kind: "CONDITION", Mode: "WRITE", Type: "CEL", Expr: "message.id > 0"}}},
	})
	if err != nil || result.ID != 42 {
		t.Fatalf("register advanced schema: result=%#v err=%v", result, err)
	}
}

func TestValidateSchemaOptionsRejectsInvalidRulesAndBounds(t *testing.T) {
	if err := ValidateSchemaOptions(nil, &SchemaRuleSet{DomainRules: []SchemaRule{{Name: "rule", Kind: "UNKNOWN", Mode: "WRITE", Type: "CEL"}}}); err == nil {
		t.Fatal("unsupported rule kind was accepted")
	}
	properties := make(map[string]string, MaxMetadataEntries+1)
	for index := 0; index <= MaxMetadataEntries; index++ {
		properties[string(rune(index+1))] = "value"
	}
	if err := ValidateSchemaOptions(&SchemaMetadata{Properties: properties}, nil); err == nil {
		t.Fatal("oversized metadata was accepted")
	}
}
