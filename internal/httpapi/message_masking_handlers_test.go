package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeMessageMaskingStore struct {
	value string
	found bool
	err   error
	event storage.AuditEvent
}

func (f *fakeMessageMaskingStore) GetSetting(context.Context, string) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	if !f.found {
		return "", storage.ErrNotFound
	}
	return f.value, nil
}

func (f *fakeMessageMaskingStore) SetSettingWithAudit(_ context.Context, _ string, value string, event storage.AuditEvent) error {
	if f.err != nil {
		return f.err
	}
	f.value, f.found, f.event = value, true, event
	return nil
}

func TestMessageMaskingPolicyUpdateRequiresConfirmationAndPersistsAudit(t *testing.T) {
	settings := &fakeMessageMaskingStore{}
	audit := &fakeAuditStore{}
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Settings: settings, SettingMutations: settings, Audit: audit}).Register(mux)

	invalid := httptest.NewRequest(http.MethodPut, "/api/v1/message-masking", strings.NewReader(`{"config":{"mode":"json_show_by_default","rules":[]}}`))
	addCSRF(t, mux, invalid)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, invalid)
	if response.Code != http.StatusBadRequest || settings.found {
		t.Fatalf("missing confirmation status=%d stored=%v body=%s", response.Code, settings.found, response.Body.String())
	}

	request := httptest.NewRequest(http.MethodPut, "/api/v1/message-masking", strings.NewReader(`{"config":{"mode":"json_show_by_default","replacement":"redacted","rules":[{"description":"PII","topic_pattern":"^users$","json_paths":["profile.email"]}]},"confirmation":"UPDATE MESSAGE MASKING"}`))
	addCSRF(t, mux, request)
	response = httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || !settings.found {
		t.Fatalf("status=%d stored=%v body=%s", response.Code, settings.found, response.Body.String())
	}
	if settings.event.Operation != "message.masking.update" || strings.Contains(settings.event.RequestJSON, "profile.email") {
		t.Fatalf("unexpected masking audit: %#v", settings.event)
	}
}

func TestMessagesEndpointMasksBytesAndAuditsExplicitUnmask(t *testing.T) {
	settings := &fakeMessageMaskingStore{found: true, value: `{"mode":"json_show_by_default","replacement":"xxxx","rules":[{"topic_pattern":"^users$","json_paths":["email"]}]}`}
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{{Topic: "users", Partition: 0, Offset: 7, ValuePresent: true, Value: []byte(`{"email":"ada@example.test","state":"active"}`)}}}
	audit := &fakeAuditStore{}
	mux := http.NewServeMux()
	New(Options{Kafka: fakeKafka, Settings: settings, Audit: audit}).Register(mux)

	masked := httptest.NewRecorder()
	mux.ServeHTTP(masked, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=users&limit=1", nil))
	var maskedBody MessagesResponse
	if err := json.Unmarshal(masked.Body.Bytes(), &maskedBody); err != nil || len(maskedBody.Messages) != 1 {
		t.Fatalf("decode masked response: %v body=%s", err, masked.Body.String())
	}
	row := maskedBody.Messages[0]
	if !row.ValueMasked || row.ValueBase64 != "" || strings.Contains(row.ValueText, "ada@example.test") || !strings.Contains(row.ValueText, "xxxx") {
		t.Fatalf("unmasked payload leaked: %#v", row)
	}

	unmasked := httptest.NewRecorder()
	mux.ServeHTTP(unmasked, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=users&limit=1&unmask=true", nil))
	var unmaskedBody MessagesResponse
	if err := json.Unmarshal(unmasked.Body.Bytes(), &unmaskedBody); err != nil || len(unmaskedBody.Messages) != 1 {
		t.Fatalf("decode unmasked response: %v body=%s", err, unmasked.Body.String())
	}
	decoded, err := base64.StdEncoding.DecodeString(unmaskedBody.Messages[0].ValueBase64)
	if err != nil || !strings.Contains(string(decoded), "ada@example.test") {
		t.Fatalf("explicit unmask did not return original bytes: %q err=%v", decoded, err)
	}
	if len(audit.recorded) != 1 || audit.recorded[0].Operation != "message.unmask" || strings.Contains(audit.recorded[0].RequestJSON, "ada@example.test") {
		t.Fatalf("unmask audit is incomplete or contains payload: %#v", audit.recorded)
	}
}

func TestMessagesEndpointFiltersOnlyMaskedRepresentation(t *testing.T) {
	settings := &fakeMessageMaskingStore{found: true, value: `{"mode":"json_show_by_default","rules":[{"topic_pattern":"^users$","json_paths":["email"]}]}`}
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{{Topic: "users", ValuePresent: true, Value: []byte(`{"email":"ada@example.test"}`)}}}
	mux := http.NewServeMux()
	New(Options{Kafka: fakeKafka, Settings: settings}).Register(mux)

	secret := httptest.NewRecorder()
	mux.ServeHTTP(secret, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=users&filter_json_path=email&filter_json_value=ada", nil))
	var secretBody MessagesResponse
	if err := json.Unmarshal(secret.Body.Bytes(), &secretBody); err != nil || len(secretBody.Messages) != 0 {
		t.Fatalf("masked value was exposed as a filter oracle: err=%v body=%s", err, secret.Body.String())
	}

	replacement := httptest.NewRecorder()
	mux.ServeHTTP(replacement, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=users&filter_json_path=email&filter_json_value=xxxx", nil))
	var replacementBody MessagesResponse
	if err := json.Unmarshal(replacement.Body.Bytes(), &replacementBody); err != nil || len(replacementBody.Messages) != 1 {
		t.Fatalf("masked representation was not filterable: err=%v body=%s", err, replacement.Body.String())
	}
}

func TestMessageMaskingConfigRejectsTrailingJSON(t *testing.T) {
	server := Server{settings: &fakeMessageMaskingStore{found: true, value: `{"mode":"none"}{"mode":"none"}`}}
	if _, err := server.readMessageMaskingConfig(context.Background()); err == nil {
		t.Fatal("trailing JSON policy content was accepted")
	}
}

func TestMessagesEndpointFailsClosedWhenMaskingOrAuditUnavailable(t *testing.T) {
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{{Topic: "users", ValuePresent: true, Value: []byte(`{"secret":"value"}`)}}}
	mux := http.NewServeMux()
	New(Options{Kafka: fakeKafka, Settings: &fakeMessageMaskingStore{err: errors.New("database offline")}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=users", nil))
	if strings.Contains(response.Body.String(), "secret") || !strings.Contains(response.Body.String(), "masking policy is unavailable") {
		t.Fatalf("masking load failure did not fail closed: %s", response.Body.String())
	}

	mux = http.NewServeMux()
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{err: errors.New("audit offline")}}).Register(mux)
	response = httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=users&unmask=true", nil))
	if strings.Contains(response.Body.String(), "secret") || !strings.Contains(response.Body.String(), "audit unmasked message access") {
		t.Fatalf("audit failure did not fail closed: %s", response.Body.String())
	}
}
