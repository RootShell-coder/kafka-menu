package schemaregistry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDiscoverCapabilitiesUsesAdvertisedResponseFields(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/schemas/types":
			_, _ = w.Write([]byte(`["PROTOBUF","AVRO","AVRO","JSON"]`))
		case "/config":
			_, _ = w.Write([]byte(`{"compatibilityLevel":"BACKWARD","normalize":false,"defaultMetadata":{},"defaultRuleSet":{}}`))
		default:
			t.Fatalf("unexpected capability request: %s", r.URL.EscapedPath())
		}
	}))
	defer server.Close()

	capabilities, err := NewService().DiscoverCapabilities(context.Background(), Config{URL: server.URL, Timeout: time.Second})
	if err != nil {
		t.Fatalf("discover capabilities: %v", err)
	}
	if got := capabilities.SchemaTypes; len(got) != 3 || got[0] != "AVRO" || got[1] != "JSON" || got[2] != "PROTOBUF" {
		t.Fatalf("schema types = %#v", got)
	}
	if !capabilities.MetadataAdvertised || !capabilities.RuleSetAdvertised || !capabilities.NormalizeAdvertised {
		t.Fatalf("advertised capabilities = %#v", capabilities)
	}
	if capabilities.RestoreSupported || capabilities.RestoreExplanation == "" {
		t.Fatalf("restore capability must be explicitly unavailable: %#v", capabilities)
	}
}
