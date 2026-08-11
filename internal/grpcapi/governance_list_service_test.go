package grpcapi

import (
	"context"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestGovernanceListServicesPageFilteredResults(t *testing.T) {
	operator := &governanceListOperator{
		acls:   []kafka.ACLBinding{{ResourceType: "Topic", ResourceName: "orders-a"}, {ResourceType: "Topic", ResourceName: "payments"}, {ResourceType: "Topic", ResourceName: "orders-b"}},
		quotas: []kafka.ClientQuota{{Entity: "user=orders", ConfigKey: "request_percentage", Value: 1}, {Entity: "user=payments", ConfigKey: "request_percentage", Value: 5}},
		scram:  []kafka.SCRAMCredential{{User: "orders", Mechanism: "SCRAM-SHA-256", Iterations: 4096}, {User: "payments", Mechanism: "SCRAM-SHA-512", Iterations: 8192}},
	}
	clusters := NewClusterService(ClusterServiceOptions{DefaultCluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}})

	acls, err := NewACLService(ACLServiceOptions{Clusters: clusters, Kafka: operator}).ListACLs(context.Background(), ListACLsRequest{Page: PageRequest{PageSize: 1, Filter: "orders", Sort: "resource desc"}})
	if err != nil || acls.Page.TotalSize != 2 || len(acls.ACLs) != 1 || acls.ACLs[0].ResourceName != "orders-b" || acls.Page.NextPageToken == "" {
		t.Fatalf("ACL page=%#v err=%v", acls, err)
	}
	quotas, err := NewQuotaService(QuotaServiceOptions{Clusters: clusters, Kafka: operator}).ListClientQuotas(context.Background(), ListClientQuotasRequest{Page: PageRequest{PageSize: 1, Sort: "value desc"}})
	if err != nil || quotas.Page.TotalSize != 2 || quotas.Quotas[0].Entity != "user=payments" {
		t.Fatalf("quota page=%#v err=%v", quotas, err)
	}
	scram, err := NewSCRAMService(SCRAMServiceOptions{Clusters: clusters, Kafka: operator}).ListSCRAMCredentials(context.Background(), ListSCRAMCredentialsRequest{Page: PageRequest{PageSize: 1, Sort: "iterations desc"}})
	if err != nil || scram.Page.TotalSize != 2 || scram.Credentials[0].User != "payments" {
		t.Fatalf("SCRAM page=%#v err=%v", scram, err)
	}
}

type governanceListOperator struct {
	acls   []kafka.ACLBinding
	quotas []kafka.ClientQuota
	scram  []kafka.SCRAMCredential
}

func (f *governanceListOperator) ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error) {
	return f.acls, nil
}
func (f *governanceListOperator) CreateACLBatch(context.Context, kafka.ClusterConfig, kafka.CreateACLBatchRequest) (kafka.OperationResult, error) {
	return kafka.OperationResult{}, nil
}
func (f *governanceListOperator) DeleteACL(context.Context, kafka.ClusterConfig, kafka.DeleteACLRequest) (kafka.DeleteACLResult, error) {
	return kafka.DeleteACLResult{}, nil
}
func (f *governanceListOperator) ListClientQuotas(context.Context, kafka.ClusterConfig) ([]kafka.ClientQuota, error) {
	return f.quotas, nil
}
func (f *governanceListOperator) AlterClientQuota(context.Context, kafka.ClusterConfig, kafka.AlterClientQuotaRequest) (kafka.OperationResult, error) {
	return kafka.OperationResult{}, nil
}
func (f *governanceListOperator) ListSCRAMCredentials(context.Context, kafka.ClusterConfig) ([]kafka.SCRAMCredential, error) {
	return f.scram, nil
}
func (f *governanceListOperator) UpsertSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.UpsertSCRAMCredentialRequest) (kafka.OperationResult, error) {
	return kafka.OperationResult{}, nil
}
func (f *governanceListOperator) DeleteSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.DeleteSCRAMCredentialRequest) (kafka.OperationResult, error) {
	return kafka.OperationResult{}, nil
}
