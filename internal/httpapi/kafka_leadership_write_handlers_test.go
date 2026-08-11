package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestPreferredLeaderElectionRequiresConfirmationAndIdempotency(t *testing.T) {
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	wrong := httptest.NewRequest(http.MethodPost, "/api/v1/leadership/preferred", strings.NewReader(`{"topic":"orders","partitions":[1,0],"confirmation":"orders"}`))
	wrong.Header.Set("Idempotency-Key", "election-1")
	addCSRF(t, mux, wrong)
	wrongResponse := httptest.NewRecorder()
	mux.ServeHTTP(wrongResponse, wrong)
	if wrongResponse.Code != http.StatusBadRequest || manager.electionCalls != 0 {
		t.Fatalf("wrong status=%d calls=%d", wrongResponse.Code, manager.electionCalls)
	}

	valid := httptest.NewRequest(http.MethodPost, "/api/v1/leadership/preferred", strings.NewReader(`{"topic":"orders","partitions":[1,0],"confirmation":"ELECT orders:0,1"}`))
	valid.Header.Set("Idempotency-Key", "election-1")
	addCSRF(t, mux, valid)
	validResponse := httptest.NewRecorder()
	mux.ServeHTTP(validResponse, valid)
	if validResponse.Code != http.StatusOK || manager.electionCalls != 1 || manager.lastElection.Partitions[0] != 0 {
		t.Fatalf("valid status=%d body=%s calls=%d request=%#v", validResponse.Code, validResponse.Body.String(), manager.electionCalls, manager.lastElection)
	}
}

func TestUncleanLeaderElectionIsDefaultDenyAndRequiresDataLossConfirmation(t *testing.T) {
	manager := &fakeReassignmentManager{}
	cluster := kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}

	defaultMux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: cluster}).Register(defaultMux)
	denied := httptest.NewRequest(http.MethodPost, "/api/v1/leadership/unclean", strings.NewReader(`{"topic":"orders","partitions":[0],"confirmation":"I ACCEPT DATA LOSS UNCLEAN ELECT orders:0"}`))
	denied.Header.Set("Idempotency-Key", "unclean-1")
	addCSRF(t, defaultMux, denied)
	deniedResponse := httptest.NewRecorder()
	defaultMux.ServeHTTP(deniedResponse, denied)
	if deniedResponse.Code != http.StatusForbidden || manager.uncleanCalls != 0 {
		t.Fatalf("default status=%d body=%s calls=%d", deniedResponse.Code, deniedResponse.Body.String(), manager.uncleanCalls)
	}

	accessStore := &fakeAccessStore{
		roles:       []storage.AccessRole{{ID: "recovery-role", Name: "Recovery", Kind: "custom", Permissions: []storage.AccessPermission{{Resource: "NODE", Action: "ELECT_UNCLEAN_LEADER"}}}},
		groups:      []storage.AccessGroup{{ID: "recovery", Name: "Recovery", Kind: "custom", RoleBindings: []storage.AccessRoleBinding{{RoleID: "recovery-role", ClusterPatterns: []string{"^local$"}, ResourcePatterns: []string{"^orders$"}}}}},
		assignments: []storage.UserGroupAssignment{{PrincipalSource: "local", PrincipalID: "local-admin", GroupID: "recovery"}},
	}
	allowedMux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, Access: accessStore, ReassignmentOperations: manager, Cluster: cluster}).Register(allowedMux)
	allowed := httptest.NewRequest(http.MethodPost, "/api/v1/leadership/unclean", strings.NewReader(`{"topic":"orders","partitions":[0],"confirmation":"I ACCEPT DATA LOSS UNCLEAN ELECT orders:0"}`))
	allowed.Header.Set("Idempotency-Key", "unclean-2")
	addCSRF(t, allowedMux, allowed)
	allowedResponse := httptest.NewRecorder()
	allowedMux.ServeHTTP(allowedResponse, allowed)
	if allowedResponse.Code != http.StatusOK || manager.uncleanCalls != 1 || manager.lastUnclean.Topic != "orders" {
		t.Fatalf("allowed status=%d body=%s calls=%d request=%#v", allowedResponse.Code, allowedResponse.Body.String(), manager.uncleanCalls, manager.lastUnclean)
	}
}
