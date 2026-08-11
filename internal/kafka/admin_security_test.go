package kafka

import (
	"context"
	"testing"
	"time"
)

func TestServiceListACLs(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			acls: []ACLBinding{{
				ResourceType:   "Topic",
				ResourceName:   "orders",
				PatternType:    "Literal",
				Principal:      "User:app",
				Host:           "*",
				Operation:      "Read",
				PermissionType: "Allow",
			}},
		},
	})

	acls, err := service.ListACLs(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list ACLs: %v", err)
	}
	if len(acls) != 1 || acls[0].ResourceName != "orders" || acls[0].Principal != "User:app" {
		t.Fatalf("unexpected ACLs: %#v", acls)
	}
}

func TestServiceCreateACL(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})

	request := CreateACLRequest{Binding: ACLBinding{
		ResourceType:   "Topic",
		ResourceName:   "orders",
		PatternType:    "Literal",
		Principal:      "User:app",
		Host:           "*",
		Operation:      "Read",
		PermissionType: "Allow",
	}}
	result, err := service.CreateACL(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, request)
	if err != nil {
		t.Fatalf("create ACL: %v", err)
	}
	if result.Status != OperationStatusSucceeded {
		t.Fatalf("create ACL status = %q", result.Status)
	}
	if !admin.createACLCalled || admin.createACLRequest.Binding.ResourceName != "orders" {
		t.Fatalf("create ACL was not forwarded: called=%v request=%#v", admin.createACLCalled, admin.createACLRequest)
	}
}

func TestServiceDeleteACL(t *testing.T) {
	match := ACLBinding{ResourceType: "Topic", ResourceName: "orders", PatternType: "Literal", Principal: "User:app", Host: "*", Operation: "Read", PermissionType: "Allow"}
	admin := &fakeAdmin{deleteACLResult: DeleteACLResult{Deleted: 1, Matches: []ACLBinding{match}}}
	service := NewService(fakeFactory{admin: admin})

	request := DeleteACLRequest{
		Binding: ACLBinding{
			ResourceType:   "Topic",
			ResourceName:   "orders",
			PatternType:    "Literal",
			Principal:      "User:app",
			Host:           "*",
			Operation:      "Read",
			PermissionType: "Allow",
		},
		ValidateOnly: true,
	}
	result, err := service.DeleteACL(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, request)
	if err != nil {
		t.Fatalf("delete ACL: %v", err)
	}
	if !admin.deleteACLCalled || !admin.deleteACLRequest.ValidateOnly || result.Deleted != 1 || len(result.Matches) != 1 || result.Matches[0].Principal != "User:app" {
		t.Fatalf("delete ACL was not forwarded: called=%v request=%#v result=%#v", admin.deleteACLCalled, admin.deleteACLRequest, result)
	}
	if result.Operation.Status != OperationStatusPreviewed {
		t.Fatalf("delete ACL status = %q", result.Operation.Status)
	}
}

func TestServiceCreateACLBatchIsBoundedAndReturnsEveryTarget(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})
	bindings := []ACLBinding{
		{ResourceType: "Topic", ResourceName: "orders", PatternType: "Literal", Principal: "User:reader", Host: "*", Operation: "Read", PermissionType: "Allow"},
		{ResourceType: "Group", ResourceName: "workers", PatternType: "Literal", Principal: "User:reader", Host: "*", Operation: "Read", PermissionType: "Allow"},
	}
	result, err := service.CreateACLBatch(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, CreateACLBatchRequest{Bindings: bindings})
	if err != nil {
		t.Fatalf("create ACL batch: %v", err)
	}
	if result.Status != OperationStatusSucceeded || len(result.Targets) != 2 || !admin.createACLBatchCalled || len(admin.createACLBatchRequest.Bindings) != 2 {
		t.Fatalf("result=%#v request=%#v", result, admin.createACLBatchRequest)
	}
}

func TestServiceCreateACLBatchRejectsDuplicates(t *testing.T) {
	binding := ACLBinding{ResourceType: "Topic", ResourceName: "orders", PatternType: "Literal", Principal: "User:reader", Host: "*", Operation: "Read", PermissionType: "Allow"}
	service := NewService(fakeFactory{admin: &fakeAdmin{}})
	result, err := service.CreateACLBatch(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, CreateACLBatchRequest{Bindings: []ACLBinding{binding, binding}})
	if err == nil {
		t.Fatal("expected duplicate ACL rejection")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceCreateACLRejectsBroadValues(t *testing.T) {
	service := NewService(fakeFactory{admin: &fakeAdmin{}})
	result, err := service.CreateACL(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, CreateACLRequest{Binding: ACLBinding{
		ResourceType:   "Any",
		ResourceName:   "orders",
		PatternType:    "Literal",
		Principal:      "User:app",
		Host:           "*",
		Operation:      "Read",
		PermissionType: "Allow",
	}})
	if err == nil {
		t.Fatal("expected broad ACL resource type validation error")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceListClientQuotas(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			clientQuotas: []ClientQuota{{
				Entity:    "user=<default>",
				ConfigKey: "producer_byte_rate",
				Value:     1048576,
			}},
		},
	})

	quotas, err := service.ListClientQuotas(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list client quotas: %v", err)
	}
	if len(quotas) != 1 || quotas[0].ConfigKey != "producer_byte_rate" || quotas[0].Value != 1048576 {
		t.Fatalf("unexpected client quotas: %#v", quotas)
	}
}

func TestServiceDeleteConsumerGroupOffset(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})

	request := DeleteConsumerGroupOffsetRequest{GroupID: "app", Topic: "orders", Partition: 0}
	result, err := service.DeleteConsumerGroupOffset(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, request)
	if err != nil {
		t.Fatalf("delete consumer group offset: %v", err)
	}
	if result.Status != OperationStatusSucceeded || len(result.Targets) != 1 || result.Targets[0].Target.Partition != 0 {
		t.Fatalf("unexpected delete offset operation: %#v", result)
	}
	if !admin.deleteConsumerGroupOffsetCalled || admin.deleteConsumerGroupOffsetRequest.GroupID != "app" {
		t.Fatalf("delete consumer group offset was not forwarded: called=%v request=%#v", admin.deleteConsumerGroupOffsetCalled, admin.deleteConsumerGroupOffsetRequest)
	}
}

func TestServiceDeleteConsumerGroupOffsetRejectsInvalidPartition(t *testing.T) {
	service := NewService(fakeFactory{admin: &fakeAdmin{}})
	result, err := service.DeleteConsumerGroupOffset(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, DeleteConsumerGroupOffsetRequest{GroupID: "app", Topic: "orders", Partition: -1})
	if err == nil {
		t.Fatal("expected partition validation error")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceDeleteInactiveConsumerGroupAndRemoveMembers(t *testing.T) {
	admin := &fakeAdmin{groups: []ConsumerGroupSummary{{GroupID: "workers", State: "Empty"}}}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}

	result, err := service.DeleteConsumerGroup(context.Background(), cfg, DeleteConsumerGroupRequest{GroupID: "workers"})
	if err != nil || result.Status != OperationStatusSucceeded || admin.deleteConsumerGroupRequest.GroupID != "workers" {
		t.Fatalf("delete group result=%#v request=%#v error=%v", result, admin.deleteConsumerGroupRequest, err)
	}

	result, err = service.RemoveConsumerGroupMembers(context.Background(), cfg, RemoveConsumerGroupMembersRequest{GroupID: "workers", GroupInstanceIDs: []string{"instance-a", "instance-b"}})
	if err != nil || result.Status != OperationStatusSucceeded || len(result.Targets) != 2 {
		t.Fatalf("remove members result=%#v error=%v", result, err)
	}
}

func TestServiceDeleteConsumerGroupRejectsActiveGroup(t *testing.T) {
	admin := &fakeAdmin{groups: []ConsumerGroupSummary{{GroupID: "workers", State: "Stable"}}}
	service := NewService(fakeFactory{admin: admin})
	result, err := service.DeleteConsumerGroup(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}, DeleteConsumerGroupRequest{GroupID: "workers"})
	if err == nil || result.Status != OperationStatusFailed || admin.deleteConsumerGroupRequest.GroupID != "" {
		t.Fatalf("active group delete result=%#v request=%#v error=%v", result, admin.deleteConsumerGroupRequest, err)
	}
}

func TestServiceAlterClientQuota(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})

	request := AlterClientQuotaRequest{
		Entity:       []ClientQuotaEntityComponent{{Type: "user", Match: "default"}},
		ConfigKey:    "producer_byte_rate",
		Value:        1048576,
		ValidateOnly: true,
	}
	result, err := service.AlterClientQuota(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, request)
	if err != nil {
		t.Fatalf("alter client quota: %v", err)
	}
	if result.Status != OperationStatusPreviewed {
		t.Fatalf("alter client quota status = %q", result.Status)
	}
	if !admin.alterClientQuotaCalled || admin.alterClientQuotaRequest.ConfigKey != "producer_byte_rate" || !admin.alterClientQuotaRequest.ValidateOnly {
		t.Fatalf("alter client quota was not forwarded: called=%v request=%#v", admin.alterClientQuotaCalled, admin.alterClientQuotaRequest)
	}
}

func TestServiceAlterClientQuotaRejectsInvalidValue(t *testing.T) {
	service := NewService(fakeFactory{admin: &fakeAdmin{}})
	result, err := service.AlterClientQuota(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, AlterClientQuotaRequest{
		Entity:    []ClientQuotaEntityComponent{{Type: "user", Match: "exact", Name: "app"}},
		ConfigKey: "producer_byte_rate",
	})
	if err == nil {
		t.Fatal("expected client quota value validation error")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestClientQuotaEntitySupportsIPAndUserClientComposite(t *testing.T) {
	for _, request := range []AlterClientQuotaRequest{
		{Entity: []ClientQuotaEntityComponent{{Type: "ip", Match: "exact", Name: "10.0.0.1"}}, ConfigKey: "connection_creation_rate", Value: 10},
		{Entity: []ClientQuotaEntityComponent{{Type: "user", Match: "default"}, {Type: "client-id", Match: "exact", Name: "producer"}}, ConfigKey: "producer_byte_rate", Value: 1024},
	} {
		if err := validateAlterClientQuotaRequest(request); err != nil {
			t.Fatalf("validate typed quota entity %#v: %v", request.Entity, err)
		}
		components, err := saramaQuotaEntity(request)
		if err != nil || len(components) != len(request.Entity) {
			t.Fatalf("map typed quota entity %#v: components=%#v error=%v", request.Entity, components, err)
		}
	}
}

func TestServiceListSCRAMCredentials(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			scramCredentials: []SCRAMCredential{{
				User:       "app",
				Mechanism:  "SCRAM-SHA-512",
				Iterations: 4096,
			}},
		},
	})

	credentials, err := service.ListSCRAMCredentials(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list SCRAM credentials: %v", err)
	}
	if len(credentials) != 1 || credentials[0].User != "app" || credentials[0].Mechanism != "SCRAM-SHA-512" {
		t.Fatalf("unexpected SCRAM credentials: %#v", credentials)
	}
}

func TestServiceUpsertAndDeleteSCRAMCredential(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	password := []byte("secret-value")

	result, err := service.UpsertSCRAMCredential(context.Background(), cfg, UpsertSCRAMCredentialRequest{
		User: "app", Mechanism: SASLMechanismSCRAMSHA512, Iterations: 4096, Password: password,
	})
	if err != nil || result.Status != OperationStatusSucceeded {
		t.Fatalf("upsert SCRAM result=%#v error=%v", result, err)
	}
	if admin.upsertSCRAMRequest.User != "app" || admin.upsertSCRAMRequest.Mechanism != SASLMechanismSCRAMSHA512 {
		t.Fatalf("upsert request = %#v", admin.upsertSCRAMRequest)
	}
	if string(password) != "secret-value" {
		t.Fatal("service modified caller-owned password bytes")
	}

	result, err = service.DeleteSCRAMCredential(context.Background(), cfg, DeleteSCRAMCredentialRequest{User: "app", Mechanism: SASLMechanismSCRAMSHA512})
	if err != nil || result.Status != OperationStatusSucceeded {
		t.Fatalf("delete SCRAM result=%#v error=%v", result, err)
	}
	if admin.deleteSCRAMRequest.User != "app" {
		t.Fatalf("delete request = %#v", admin.deleteSCRAMRequest)
	}
}

func TestServiceUpsertSCRAMCredentialRejectsWeakIterations(t *testing.T) {
	service := NewService(fakeFactory{admin: &fakeAdmin{}})
	result, err := service.UpsertSCRAMCredential(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}, UpsertSCRAMCredentialRequest{
		User: "app", Mechanism: SASLMechanismSCRAMSHA256, Iterations: 1024, Password: []byte("secret"),
	})
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}
