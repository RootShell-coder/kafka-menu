package kafka

import (
	"github.com/IBM/sarama"
	"sort"
	"strings"
)

func (a saramaAdmin) ListACLs() ([]ACLBinding, error) {
	resourceACLs, err := a.admin.ListAcls(sarama.AclFilter{
		ResourceType:              sarama.AclResourceAny,
		ResourcePatternTypeFilter: sarama.AclPatternAny,
		Operation:                 sarama.AclOperationAny,
		PermissionType:            sarama.AclPermissionAny,
	})
	if err != nil {
		return nil, err
	}

	result := make([]ACLBinding, 0)
	for _, resourceACL := range resourceACLs {
		resourceType := aclResourceTypeName(resourceACL.ResourceType)
		patternType := aclPatternTypeName(resourceACL.ResourcePatternType)
		for _, acl := range resourceACL.Acls {
			if acl == nil {
				continue
			}
			result = append(result, ACLBinding{
				ResourceType:   resourceType,
				ResourceName:   resourceACL.ResourceName,
				PatternType:    patternType,
				Principal:      acl.Principal,
				Host:           acl.Host,
				Operation:      aclOperationName(acl.Operation),
				PermissionType: aclPermissionTypeName(acl.PermissionType),
			})
		}
	}
	sortACLBindings(result)
	return result, nil
}

func (a saramaAdmin) CreateACL(request CreateACLRequest) error {
	return a.CreateACLBatch(CreateACLBatchRequest{Bindings: []ACLBinding{request.Binding}})
}

func (a saramaAdmin) CreateACLBatch(request CreateACLBatchRequest) error {
	resources := make([]*sarama.ResourceAcls, 0, len(request.Bindings))
	for _, binding := range request.Bindings {
		resource, acl, err := saramaACLBinding(binding)
		if err != nil {
			return err
		}
		resources = append(resources, &sarama.ResourceAcls{Resource: resource, Acls: []*sarama.Acl{&acl}})
	}
	return a.admin.CreateACLs(resources)
}

func (a saramaAdmin) DeleteACL(request DeleteACLRequest) (DeleteACLResult, error) {
	filter, err := saramaACLFilter(request.Binding)
	if err != nil {
		return DeleteACLResult{}, err
	}
	matches, err := a.admin.DeleteACL(filter, request.ValidateOnly)
	if err != nil {
		return DeleteACLResult{}, err
	}
	result := DeleteACLResult{Deleted: len(matches), Matches: make([]ACLBinding, 0, len(matches))}
	for _, match := range matches {
		result.Matches = append(result.Matches, ACLBinding{
			ResourceType: aclResourceTypeName(match.ResourceType), ResourceName: match.ResourceName,
			PatternType: aclPatternTypeName(match.ResourcePatternType), Principal: match.Principal,
			Host: match.Host, Operation: aclOperationName(match.Operation), PermissionType: aclPermissionTypeName(match.PermissionType),
		})
	}
	sortACLBindings(result.Matches)
	return result, nil
}

func sortACLBindings(bindings []ACLBinding) {
	sort.Slice(bindings, func(i, j int) bool {
		left, right := bindings[i], bindings[j]
		if left.ResourceType != right.ResourceType {
			return left.ResourceType < right.ResourceType
		}
		if left.ResourceName != right.ResourceName {
			return left.ResourceName < right.ResourceName
		}
		if left.PatternType != right.PatternType {
			return left.PatternType < right.PatternType
		}
		if left.Principal != right.Principal {
			return left.Principal < right.Principal
		}
		if left.Host != right.Host {
			return left.Host < right.Host
		}
		if left.Operation != right.Operation {
			return left.Operation < right.Operation
		}
		return left.PermissionType < right.PermissionType
	})
}

func aclResourceTypeName(value sarama.AclResourceType) string {
	return (&value).String()
}

func aclPatternTypeName(value sarama.AclResourcePatternType) string {
	return (&value).String()
}

func aclOperationName(value sarama.AclOperation) string {
	return (&value).String()
}

func aclPermissionTypeName(value sarama.AclPermissionType) string {
	return (&value).String()
}

func saramaACLBinding(binding ACLBinding) (sarama.Resource, sarama.Acl, error) {
	resourceType, err := parseSaramaACLResourceType(binding.ResourceType)
	if err != nil {
		return sarama.Resource{}, sarama.Acl{}, err
	}
	patternType, err := parseSaramaACLPatternType(binding.PatternType)
	if err != nil {
		return sarama.Resource{}, sarama.Acl{}, err
	}
	operation, err := parseSaramaACLOperation(binding.Operation)
	if err != nil {
		return sarama.Resource{}, sarama.Acl{}, err
	}
	permission, err := parseSaramaACLPermissionType(binding.PermissionType)
	if err != nil {
		return sarama.Resource{}, sarama.Acl{}, err
	}
	resource := sarama.Resource{
		ResourceType:        resourceType,
		ResourceName:        strings.TrimSpace(binding.ResourceName),
		ResourcePatternType: patternType,
	}
	acl := sarama.Acl{
		Principal:      strings.TrimSpace(binding.Principal),
		Host:           strings.TrimSpace(binding.Host),
		Operation:      operation,
		PermissionType: permission,
	}
	return resource, acl, nil
}

func saramaACLFilter(binding ACLBinding) (sarama.AclFilter, error) {
	resource, acl, err := saramaACLBinding(binding)
	if err != nil {
		return sarama.AclFilter{}, err
	}
	resourceName := resource.ResourceName
	principal := acl.Principal
	host := acl.Host
	return sarama.AclFilter{
		ResourceType:              resource.ResourceType,
		ResourceName:              &resourceName,
		ResourcePatternTypeFilter: resource.ResourcePatternType,
		Principal:                 &principal,
		Host:                      &host,
		Operation:                 acl.Operation,
		PermissionType:            acl.PermissionType,
	}, nil
}

func parseSaramaACLResourceType(value string) (sarama.AclResourceType, error) {
	var parsed sarama.AclResourceType
	if err := parsed.UnmarshalText([]byte(strings.TrimSpace(value))); err != nil {
		return 0, err
	}
	return parsed, nil
}

func parseSaramaACLPatternType(value string) (sarama.AclResourcePatternType, error) {
	var parsed sarama.AclResourcePatternType
	if err := parsed.UnmarshalText([]byte(strings.TrimSpace(value))); err != nil {
		return 0, err
	}
	return parsed, nil
}

func parseSaramaACLOperation(value string) (sarama.AclOperation, error) {
	var parsed sarama.AclOperation
	if err := parsed.UnmarshalText([]byte(strings.TrimSpace(value))); err != nil {
		return 0, err
	}
	return parsed, nil
}

func parseSaramaACLPermissionType(value string) (sarama.AclPermissionType, error) {
	var parsed sarama.AclPermissionType
	if err := parsed.UnmarshalText([]byte(strings.TrimSpace(value))); err != nil {
		return 0, err
	}
	return parsed, nil
}
