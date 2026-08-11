package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"

	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

const messageJSONSchemaResource = "kafkamenu-message-schema.json"

func validateJSONSchemaPayload(source []byte, schemaSource string, references map[string]string) error {
	payload, err := decodeJSONValue(source)
	if err != nil {
		return fmt.Errorf("payload is not valid JSON: %w", err)
	}
	schemaDocument, err := decodeJSONValue([]byte(schemaSource))
	if err != nil {
		return fmt.Errorf("parse JSON Schema: %w", err)
	}

	compiler := jsonschema.NewCompiler()
	for name, referenceSource := range references {
		document, decodeErr := decodeJSONValue([]byte(referenceSource))
		if decodeErr != nil {
			return fmt.Errorf("parse JSON Schema reference %q: %w", name, decodeErr)
		}
		if addErr := compiler.AddResource(name, document); addErr != nil {
			return fmt.Errorf("add JSON Schema reference %q: %w", name, addErr)
		}
	}
	if err := compiler.AddResource(messageJSONSchemaResource, schemaDocument); err != nil {
		return fmt.Errorf("add JSON Schema: %w", err)
	}
	compiled, err := compiler.Compile(messageJSONSchemaResource)
	if err != nil {
		return fmt.Errorf("compile JSON Schema: %w", err)
	}
	if err := compiled.Validate(payload); err != nil {
		return fmt.Errorf("validate JSON Schema payload: %w", err)
	}
	return nil
}

func decodeJSONValue(source []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(source))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err == nil {
		return nil, fmt.Errorf("multiple JSON values")
	} else if err != io.EOF {
		return nil, fmt.Errorf("invalid trailing JSON data: %w", err)
	}
	return value, nil
}
