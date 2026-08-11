package httpapi

import (
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func schemaRegisterRequest(subject string, input schemaVersionMutationRequest) (schemaregistry.RegisterSchemaRequest, error) {
	request := schemaregistry.RegisterSchemaRequest{Subject: strings.TrimSpace(subject), SchemaType: strings.ToUpper(strings.TrimSpace(input.SchemaType)), Schema: strings.TrimSpace(input.Schema), Metadata: input.Metadata, RuleSet: input.RuleSet, Normalize: input.Normalize}
	if request.Subject == "" || len(request.Subject) > 512 {
		return request, fmt.Errorf("subject is required and limited to 512 characters")
	}
	if request.SchemaType == "" {
		request.SchemaType = "AVRO"
	}
	if len(request.Schema) == 0 || len(request.Schema) > schemaregistry.MaxSchemaSourceBytes {
		return request, fmt.Errorf("schema source is required and limited to %d bytes", schemaregistry.MaxSchemaSourceBytes)
	}
	if len(input.References) > schemaregistry.MaxReferencedBySchemas {
		return request, fmt.Errorf("schema references are limited to %d", schemaregistry.MaxReferencedBySchemas)
	}
	seen := make(map[string]struct{}, len(input.References))
	for _, reference := range input.References {
		reference.Name, reference.Subject = strings.TrimSpace(reference.Name), strings.TrimSpace(reference.Subject)
		if reference.Name == "" || reference.Subject == "" || reference.Version <= 0 {
			return request, fmt.Errorf("each reference requires name, subject and positive version")
		}
		if _, exists := seen[reference.Name]; exists {
			return request, fmt.Errorf("reference name %q is duplicated", reference.Name)
		}
		seen[reference.Name] = struct{}{}
		request.References = append(request.References, schemaregistry.SchemaReference{Name: reference.Name, Subject: reference.Subject, Version: reference.Version})
	}
	if err := schemaregistry.ValidateSchemaOptions(request.Metadata, request.RuleSet); err != nil {
		return request, err
	}
	return request, nil
}
