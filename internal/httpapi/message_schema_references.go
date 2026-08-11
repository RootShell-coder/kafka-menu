package httpapi

import (
	"context"
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const maxMessageSchemaReferences = 32

type schemaReferenceReader interface {
	GetSchema(context.Context, schemaregistry.Config, string, int) (schemaregistry.Schema, error)
}

func loadMessageSchemaReferences(ctx context.Context, reader schemaReferenceReader, cfg schemaregistry.Config, root schemaregistry.Schema) (map[string]string, error) {
	sources := make(map[string]string)
	visited := make(map[string]struct{})
	var visit func([]schemaregistry.SchemaReference) error
	visit = func(references []schemaregistry.SchemaReference) error {
		for _, reference := range references {
			key := fmt.Sprintf("%s\x00%d", reference.Subject, reference.Version)
			if _, found := visited[key]; found {
				continue
			}
			if len(visited) >= maxMessageSchemaReferences {
				return fmt.Errorf("schema reference limit of %d exceeded", maxMessageSchemaReferences)
			}
			if strings.TrimSpace(reference.Name) == "" || strings.TrimSpace(reference.Subject) == "" || reference.Version <= 0 {
				return fmt.Errorf("schema contains an invalid reference")
			}
			visited[key] = struct{}{}
			schema, err := reader.GetSchema(ctx, cfg, reference.Subject, reference.Version)
			if err != nil {
				return fmt.Errorf("resolve schema reference %s: %w", reference.Name, err)
			}
			sources[reference.Name] = schema.Schema
			if err := visit(schema.References); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(root.References); err != nil {
		return sources, err
	}
	return sources, nil
}
