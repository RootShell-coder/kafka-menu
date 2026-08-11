package grpcapi

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestKerberosMaterialServiceListsMetadataAndMutatesWriteOnly(t *testing.T) {
	store := &grpcKerberosStore{materials: map[string]storage.KerberosMaterial{
		"team-config":  {ID: "team-config", Kind: "config", ReferenceCount: 2, CreatedAt: time.Now(), UpdatedAt: time.Now()},
		"other-keytab": {ID: "other-keytab", Kind: "keytab"},
	}}
	mutator := &grpcKerberosMutator{store: store}
	authorizer := &grpcSecretAuthorizer{}
	service := NewKerberosMaterialService(KerberosMaterialServiceOptions{Store: store, Mutator: mutator, Authorizer: authorizer})

	listed, err := service.ListKerberosMaterials(context.Background(), ListKerberosMaterialsRequest{Page: PageRequest{PageSize: 1, Filter: "team"}})
	if err != nil || len(listed.Materials) != 1 || listed.Materials[0].ID != "team-config" || listed.Materials[0].ReferenceCount != 2 || listed.Page.TotalSize != 1 {
		t.Fatalf("listed=%#v err=%v", listed, err)
	}
	secret := []byte{5, 2, 0, 1}
	added, err := service.AddKerberosMaterial(context.Background(), AddKerberosMaterialRequest{ID: "team-keytab", Kind: "keytab", Material: secret})
	if err != nil || added.ID != "team-keytab" || added.Kind != "keytab" || string(mutator.lastMaterial) != string(secret) {
		t.Fatalf("added=%#v material=%v err=%v", added, mutator.lastMaterial, err)
	}
	if authorizer.calls != 2 {
		t.Fatalf("authorization calls=%d", authorizer.calls)
	}
}

func TestKerberosMaterialServiceRecordsSanitizedFailureAudit(t *testing.T) {
	store := &grpcKerberosStore{materials: map[string]storage.KerberosMaterial{}}
	mutator := &grpcKerberosMutator{store: store, err: errors.New("candidate contained secret detail")}
	audit := &grpcKerberosAudit{}
	service := NewKerberosMaterialService(KerberosMaterialServiceOptions{Store: store, Mutator: mutator, Authorizer: &grpcSecretAuthorizer{}, Audit: audit})
	_, err := service.AddKerberosMaterial(context.Background(), AddKerberosMaterialRequest{ID: "team-config", Kind: "config", Material: []byte("private bytes")})
	if err == nil || len(audit.events) != 1 || audit.events[0].Success || audit.events[0].ErrorMessage != "kerberos material mutation failed" {
		t.Fatalf("err=%v events=%#v", err, audit.events)
	}
	if containsAny(audit.events[0].RequestJSON, "private bytes", "secret detail") {
		t.Fatalf("failure audit leaked material: %#v", audit.events[0])
	}
}

func TestKerberosMaterialServiceDenialStopsMutation(t *testing.T) {
	mutator := &grpcKerberosMutator{store: &grpcKerberosStore{materials: map[string]storage.KerberosMaterial{}}}
	service := NewKerberosMaterialService(KerberosMaterialServiceOptions{Store: mutator.store, Mutator: mutator, Authorizer: &grpcSecretAuthorizer{err: errors.New("forbidden")}})
	if _, err := service.AddKerberosMaterial(context.Background(), AddKerberosMaterialRequest{ID: "team-config", Kind: "config", Material: []byte("data")}); err == nil || mutator.calls != 0 {
		t.Fatalf("denied mutation calls=%d err=%v", mutator.calls, err)
	}
}

type grpcKerberosStore struct {
	materials map[string]storage.KerberosMaterial
}

func (s *grpcKerberosStore) ListKerberosMaterials(context.Context) ([]storage.KerberosMaterial, error) {
	result := make([]storage.KerberosMaterial, 0, len(s.materials))
	for _, material := range s.materials {
		result = append(result, material)
	}
	return result, nil
}
func (s *grpcKerberosStore) GetKerberosMaterial(_ context.Context, id string) (storage.KerberosMaterial, error) {
	material, ok := s.materials[id]
	if !ok {
		return storage.KerberosMaterial{}, storage.ErrNotFound
	}
	return material, nil
}

type grpcKerberosMutator struct {
	store        *grpcKerberosStore
	calls        int
	lastMaterial []byte
	err          error
}

func (m *grpcKerberosMutator) Add(_ context.Context, id, kind string, material []byte, _ storage.AuditEvent) error {
	m.calls++
	m.lastMaterial = append([]byte(nil), material...)
	if m.err != nil {
		return m.err
	}
	m.store.materials[id] = storage.KerberosMaterial{ID: id, Kind: kind}
	return nil
}
func (m *grpcKerberosMutator) Replace(context.Context, string, []byte, storage.AuditEvent) error {
	m.calls++
	return m.err
}
func (m *grpcKerberosMutator) Delete(context.Context, string, storage.AuditEvent) error {
	m.calls++
	return m.err
}

type grpcSecretAuthorizer struct {
	calls int
	err   error
}

func (a *grpcSecretAuthorizer) AuthorizeSecretManagement(context.Context) (storage.AuditEvent, error) {
	a.calls++
	return storage.AuditEvent{PrincipalSource: "local-root", PrincipalID: "root"}, a.err
}

type grpcKerberosAudit struct{ events []storage.AuditEvent }

func (a *grpcKerberosAudit) RecordAuditEvent(_ context.Context, event storage.AuditEvent) (storage.AuditEvent, error) {
	a.events = append(a.events, event)
	return event, nil
}

func containsAny(value string, needles ...string) bool {
	for _, needle := range needles {
		if strings.Contains(value, needle) {
			return true
		}
	}
	return false
}
