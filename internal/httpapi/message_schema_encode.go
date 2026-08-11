package httpapi

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/bufbuild/protocompile"
	"github.com/linkedin/goavro/v2"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func encodeConfluentPayload(ctx context.Context, source []byte, schema schemaregistry.Schema, references map[string]string) ([]byte, error) {
	if len(source) > maxAutomaticSchemaDecodeBytes || len(schema.Schema) > maxAutomaticSchemaDecodeBytes {
		return nil, fmt.Errorf("schema-aware payload is limited to %d bytes", maxAutomaticSchemaDecodeBytes)
	}
	var payload []byte
	var err error
	switch strings.ToUpper(strings.TrimSpace(schema.SchemaType)) {
	case "JSON", "JSONSCHEMA":
		if err := validateJSONSchemaPayload(source, schema.Schema, references); err != nil {
			return nil, err
		}
		payload = source
	case "AVRO", "":
		payload, err = encodeAvroPayload(source, schema.Schema)
	case "PROTOBUF":
		payload, err = encodeProtobufPayload(ctx, source, schema.Schema, references)
	default:
		return nil, fmt.Errorf("unsupported schema type %q", schema.SchemaType)
	}
	if err != nil {
		return nil, err
	}
	framed := make([]byte, 5, len(payload)+5)
	binary.BigEndian.PutUint32(framed[1:], uint32(schema.ID))
	return append(framed, payload...), nil
}

func encodeAvroPayload(source []byte, schema string) ([]byte, error) {
	codec, err := goavro.NewCodec(schema)
	if err != nil {
		return nil, fmt.Errorf("compile Avro schema: %w", err)
	}
	native, _, err := codec.NativeFromTextual(source)
	if err != nil {
		return nil, fmt.Errorf("validate Avro JSON: %w", err)
	}
	payload, err := codec.BinaryFromNative(nil, native)
	if err != nil {
		return nil, fmt.Errorf("encode Avro payload: %w", err)
	}
	return payload, nil
}

func encodeProtobufPayload(ctx context.Context, source []byte, schema string, references map[string]string) ([]byte, error) {
	sources := make(map[string]string, len(references)+1)
	for name, value := range references {
		sources[name] = value
	}
	const rootName = "kafkamenu-root.proto"
	sources[rootName] = schema
	resolver := &protocompile.SourceResolver{Accessor: protocompile.SourceAccessorFromMap(sources)}
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(resolver), MaxParallelism: 1}
	files, err := compiler.Compile(ctx, rootName)
	if err != nil {
		return nil, fmt.Errorf("compile Protobuf schema: %w", err)
	}
	descriptor, err := protobufMessageDescriptor(files[0], []int{0})
	if err != nil {
		return nil, fmt.Errorf("select first Protobuf message: %w", err)
	}
	message := dynamicpb.NewMessage(descriptor)
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(source, message); err != nil {
		return nil, fmt.Errorf("validate Protobuf JSON: %w", err)
	}
	payload, err := proto.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("encode Protobuf payload: %w", err)
	}
	// Confluent's optimized message-index path for the first top-level message.
	return append([]byte{0}, payload...), nil
}
