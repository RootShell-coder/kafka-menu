package schemaregistry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/bufbuild/protocompile"
	"github.com/linkedin/goavro/v2"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

const MaxSchemaSourceBytes = 1 << 20

type ValidationDiagnostic struct {
	Severity string `json:"severity"`
	Message  string `json:"message"`
	Line     int    `json:"line,omitempty"`
	Column   int    `json:"column,omitempty"`
}

func ValidateSchema(ctx context.Context, schemaType, source string, references map[string]string) []ValidationDiagnostic {
	if len(source) == 0 {
		return diagnostics(fmt.Errorf("schema source is required"))
	}
	if len(source) > MaxSchemaSourceBytes {
		return diagnostics(fmt.Errorf("schema source exceeds %d byte limit", MaxSchemaSourceBytes))
	}
	var err error
	switch strings.ToUpper(strings.TrimSpace(schemaType)) {
	case "", "AVRO":
		err = validateAvroSchema(source, references)
	case "JSON", "JSONSCHEMA":
		err = validateJSONSchema(source, references)
	case "PROTOBUF":
		err = validateProtobufSchema(ctx, source, references)
	default:
		err = fmt.Errorf("unsupported schema type %q", schemaType)
	}
	return diagnostics(err)
}

func validateAvroSchema(source string, references map[string]string) error {
	if len(references) == 0 {
		_, err := goavro.NewCodec(source)
		return err
	}
	parts := make([]json.RawMessage, 0, len(references)+1)
	for name, value := range references {
		if !json.Valid([]byte(value)) {
			return fmt.Errorf("Avro reference %q is not valid JSON", name)
		}
		parts = append(parts, json.RawMessage(value))
	}
	if !json.Valid([]byte(source)) {
		return fmt.Errorf("Avro schema is not valid JSON")
	}
	parts = append(parts, json.RawMessage(source))
	combined, _ := json.Marshal(parts)
	_, err := goavro.NewCodec(string(combined))
	return err
}

func validateJSONSchema(source string, references map[string]string) error {
	compiler := jsonschema.NewCompiler()
	for name, value := range references {
		document, err := decodeSchemaJSON(value)
		if err != nil {
			return fmt.Errorf("parse JSON Schema reference %q: %w", name, err)
		}
		if err := compiler.AddResource(name, document); err != nil {
			return err
		}
	}
	document, err := decodeSchemaJSON(source)
	if err != nil {
		return err
	}
	if err := compiler.AddResource("kafkamenu-schema.json", document); err != nil {
		return err
	}
	_, err = compiler.Compile("kafkamenu-schema.json")
	return err
}

func validateProtobufSchema(ctx context.Context, source string, references map[string]string) error {
	sources := make(map[string]string, len(references)+1)
	for name, value := range references {
		sources[name] = value
	}
	const root = "kafkamenu-schema.proto"
	sources[root] = source
	resolver := &protocompile.SourceResolver{Accessor: protocompile.SourceAccessorFromMap(sources)}
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(resolver), MaxParallelism: 1}
	_, err := compiler.Compile(ctx, root)
	return err
}

func decodeSchemaJSON(source string) (any, error) {
	decoder := json.NewDecoder(bytes.NewBufferString(source))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return value, nil
}

func diagnostics(err error) []ValidationDiagnostic {
	if err == nil {
		return nil
	}
	return []ValidationDiagnostic{{Severity: "error", Message: err.Error()}}
}
