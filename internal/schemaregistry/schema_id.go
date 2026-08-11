package schemaregistry

import (
	"context"
	"fmt"
	"sort"
)

// SchemaVersion identifies a subject/version pair associated with a global
// Schema Registry ID. One ID may be registered under several subjects.
type SchemaVersion struct {
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

func (s Service) GetSchemaByID(ctx context.Context, cfg Config, id int) (Schema, error) {
	if id < 0 {
		return Schema{}, fmt.Errorf("schema registry ID must not be negative")
	}
	var schema Schema
	if err := s.getJSON(ctx, cfg, fmt.Sprintf("/schemas/ids/%d", id), &schema); err != nil {
		return Schema{}, err
	}
	schema.ID = id
	if schema.SchemaType == "" {
		schema.SchemaType = "AVRO"
	}
	return schema, nil
}

func (s Service) ListSchemaVersionsByID(ctx context.Context, cfg Config, id int) ([]SchemaVersion, error) {
	if id < 0 {
		return nil, fmt.Errorf("schema registry ID must not be negative")
	}
	var versions []SchemaVersion
	if err := s.getJSON(ctx, cfg, fmt.Sprintf("/schemas/ids/%d/versions", id), &versions); err != nil {
		return nil, err
	}
	sort.SliceStable(versions, func(i, j int) bool {
		if versions[i].Subject == versions[j].Subject {
			return versions[i].Version < versions[j].Version
		}
		return versions[i].Subject < versions[j].Subject
	})
	return versions, nil
}
