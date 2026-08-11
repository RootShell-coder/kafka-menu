package httpapi

import (
	"context"
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const maxMessageSchemaLookups = 32

type messageSchemaRegistryReader interface {
	GetSchemaByID(context.Context, schemaregistry.Config, int) (schemaregistry.Schema, error)
	ListSchemaVersionsByID(context.Context, schemaregistry.Config, int) ([]schemaregistry.SchemaVersion, error)
	GetSchema(context.Context, schemaregistry.Config, string, int) (schemaregistry.Schema, error)
}

type messageSchemaMetadata struct {
	schema     schemaregistry.Schema
	references map[string]string
	typeName   string
	versions   []MessageSchemaVersionRow
	err        string
}

func (s Server) enrichMessageSchemaMetadata(ctx context.Context, rows []MessageRow) {
	reader, ok := s.schema.(messageSchemaRegistryReader)
	if !ok || strings.TrimSpace(s.activeCluster(ctx).SchemaRegistryURL) == "" {
		return
	}
	cache := make(map[int]messageSchemaMetadata)
	for index := range rows {
		enrich := func(id *int, sourceBase64 string, truncated bool, typeName *string, versions *[]MessageSchemaVersionRow, lookupError, decodedJSON, decodeError *string) {
			if id == nil {
				return
			}
			metadata, found := cache[*id]
			if !found {
				if len(cache) >= maxMessageSchemaLookups {
					*lookupError = fmt.Sprintf("schema lookup skipped after %d unique IDs", maxMessageSchemaLookups)
					return
				}
				metadata = loadMessageSchemaMetadata(ctx, reader, s.schemaConfig(ctx), *id)
				cache[*id] = metadata
			}
			*typeName, *versions, *lookupError = metadata.typeName, metadata.versions, metadata.err
			*decodedJSON, *decodeError = decodeConfluentPayload(ctx, sourceBase64, truncated, metadata.schema, metadata.references)
		}
		enrich(rows[index].KeySchemaID, rows[index].KeyBase64, rows[index].Truncated, &rows[index].KeySchemaType, &rows[index].KeySchemaVersions, &rows[index].KeySchemaLookupError, &rows[index].KeyText, &rows[index].KeyDecodeError)
		enrich(rows[index].ValueSchemaID, rows[index].ValueBase64, rows[index].Truncated, &rows[index].ValueSchemaType, &rows[index].ValueSchemaVersions, &rows[index].ValueSchemaLookupError, &rows[index].ValueText, &rows[index].ValueDecodeError)
	}
}

func loadMessageSchemaMetadata(ctx context.Context, reader messageSchemaRegistryReader, cfg schemaregistry.Config, id int) messageSchemaMetadata {
	metadata := messageSchemaMetadata{}
	schema, schemaErr := reader.GetSchemaByID(ctx, cfg, id)
	if schemaErr == nil {
		metadata.schema = schema
		metadata.typeName = schema.SchemaType
		metadata.references, schemaErr = loadMessageSchemaReferences(ctx, reader, cfg, schema)
	}
	versions, versionsErr := reader.ListSchemaVersionsByID(ctx, cfg, id)
	for _, version := range versions {
		metadata.versions = append(metadata.versions, MessageSchemaVersionRow{Subject: version.Subject, Version: version.Version})
	}
	metadata.err = joinSchemaLookupErrors(schemaErr, versionsErr)
	return metadata
}

func joinSchemaLookupErrors(errors ...error) string {
	parts := make([]string, 0, len(errors))
	for _, err := range errors {
		if err != nil {
			parts = append(parts, err.Error())
		}
	}
	return strings.Join(parts, "; ")
}
