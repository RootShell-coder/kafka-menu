package grpcapi

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type KerberosMaterialService struct {
	store      KerberosMaterialStore
	mutator    KerberosMaterialMutator
	authorizer SecretManagementAuthorizer
	audit      KerberosAuditRecorder
}

type KerberosMaterialServiceOptions struct {
	Store      KerberosMaterialStore
	Mutator    KerberosMaterialMutator
	Authorizer SecretManagementAuthorizer
	Audit      KerberosAuditRecorder
}

func NewKerberosMaterialService(options KerberosMaterialServiceOptions) KerberosMaterialService {
	return KerberosMaterialService{store: options.Store, mutator: options.Mutator, authorizer: options.Authorizer, audit: options.Audit}
}

func (s KerberosMaterialService) ListKerberosMaterials(ctx context.Context, request ListKerberosMaterialsRequest) (ListKerberosMaterialsResponse, error) {
	if s.store == nil || s.authorizer == nil {
		return ListKerberosMaterialsResponse{}, fmt.Errorf("kerberos material store and authorizer are required")
	}
	if _, err := s.authorizer.AuthorizeSecretManagement(ctx); err != nil {
		return ListKerberosMaterialsResponse{}, err
	}
	materials, err := s.store.ListKerberosMaterials(ctx)
	if err != nil {
		return ListKerberosMaterialsResponse{}, fmt.Errorf("list kerberos materials: %w", err)
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := materials[:0]
	for _, material := range materials {
		if filter == "" || strings.Contains(strings.ToLower(material.ID), filter) || strings.Contains(strings.ToLower(material.Kind), filter) {
			filtered = append(filtered, material)
		}
	}
	sort.Slice(filtered, func(i, j int) bool { return filtered[i].ID < filtered[j].ID })
	start, end, page, err := pageWindow(request.Page, len(filtered), 100, 500)
	if err != nil {
		return ListKerberosMaterialsResponse{}, err
	}
	response := ListKerberosMaterialsResponse{Materials: make([]KerberosMaterial, 0, end-start), Page: page}
	for _, material := range filtered[start:end] {
		response.Materials = append(response.Materials, kerberosMaterialFromStorage(material))
	}
	return response, nil
}

func (s KerberosMaterialService) AddKerberosMaterial(ctx context.Context, request AddKerberosMaterialRequest) (KerberosMaterial, error) {
	if strings.TrimSpace(request.ID) == "" || strings.TrimSpace(request.Kind) == "" || len(request.Material) == 0 {
		return KerberosMaterial{}, fmt.Errorf("id, kind and material are required")
	}
	if err := s.mutate(ctx, "kerberos.add", request.ID, request.Kind, func(event storage.AuditEvent) error {
		return s.mutator.Add(ctx, request.ID, request.Kind, request.Material, event)
	}); err != nil {
		return KerberosMaterial{}, err
	}
	return s.get(ctx, request.ID)
}

func (s KerberosMaterialService) ReplaceKerberosMaterial(ctx context.Context, request ReplaceKerberosMaterialRequest) (KerberosMaterial, error) {
	if strings.TrimSpace(request.ID) == "" || len(request.Material) == 0 {
		return KerberosMaterial{}, fmt.Errorf("id and material are required")
	}
	if err := s.mutate(ctx, "kerberos.replace", request.ID, "", func(event storage.AuditEvent) error {
		return s.mutator.Replace(ctx, request.ID, request.Material, event)
	}); err != nil {
		return KerberosMaterial{}, err
	}
	return s.get(ctx, request.ID)
}

func (s KerberosMaterialService) DeleteKerberosMaterial(ctx context.Context, request DeleteKerberosMaterialRequest) error {
	if strings.TrimSpace(request.ID) == "" {
		return fmt.Errorf("id is required")
	}
	return s.mutate(ctx, "kerberos.delete", request.ID, "", func(event storage.AuditEvent) error {
		return s.mutator.Delete(ctx, request.ID, event)
	})
}

func (s KerberosMaterialService) mutate(ctx context.Context, operation, id, kind string, apply func(storage.AuditEvent) error) error {
	if s.mutator == nil || s.authorizer == nil {
		return fmt.Errorf("kerberos material mutator and authorizer are required")
	}
	event, err := s.authorizer.AuthorizeSecretManagement(ctx)
	if err != nil {
		return err
	}
	event.Operation, event.TargetType, event.TargetName, event.Success = operation, "kerberos_material", id, true
	event.RequestJSON = fmt.Sprintf(`{"id":%q,"kind":%q}`, id, kind)
	if err := apply(event); err != nil {
		failure := event
		failure.Success = false
		failure.ErrorMessage = "kerberos material mutation failed"
		if s.audit != nil {
			_, _ = s.audit.RecordAuditEvent(ctx, failure)
		}
		return err
	}
	return nil
}

func (s KerberosMaterialService) get(ctx context.Context, id string) (KerberosMaterial, error) {
	material, err := s.store.GetKerberosMaterial(ctx, id)
	if err != nil {
		return KerberosMaterial{}, fmt.Errorf("get kerberos material: %w", err)
	}
	return kerberosMaterialFromStorage(material), nil
}

func kerberosMaterialFromStorage(material storage.KerberosMaterial) KerberosMaterial {
	return KerberosMaterial{ID: material.ID, Kind: material.Kind, ReferenceCount: int32(material.ReferenceCount), CreatedAt: material.CreatedAt, UpdatedAt: material.UpdatedAt}
}
