package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/bufbuild/protocompile"
	"github.com/linkedin/goavro/v2"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const maxAutomaticSchemaDecodeBytes = 1 << 20

func decodeConfluentPayload(ctx context.Context, sourceBase64 string, truncated bool, schema schemaregistry.Schema, references map[string]string) (string, string) {
	if truncated {
		return "", "schema decoding is unavailable for a truncated payload"
	}
	source, err := base64.StdEncoding.DecodeString(sourceBase64)
	if err != nil {
		return "", "decode source Base64: " + err.Error()
	}
	if len(source) < 5 || source[0] != 0 {
		return "", "payload is not complete Confluent wire format"
	}
	payload := source[5:]
	if len(payload) > maxAutomaticSchemaDecodeBytes || len(schema.Schema) > maxAutomaticSchemaDecodeBytes {
		return "", fmt.Sprintf("automatic schema decoding is limited to %d bytes", maxAutomaticSchemaDecodeBytes)
	}
	switch strings.ToUpper(strings.TrimSpace(schema.SchemaType)) {
	case "JSON", "JSONSCHEMA":
		return decodeJSONSchemaPayload(payload)
	case "AVRO", "":
		return decodeAvroPayload(payload, schema.Schema)
	case "PROTOBUF":
		return decodeProtobufPayload(ctx, payload, schema.Schema, references)
	default:
		return "", ""
	}
}

func decodeProtobufPayload(ctx context.Context, payload []byte, schema string, references map[string]string) (string, string) {
	indexes, messagePayload, err := readConfluentMessageIndexes(payload)
	if err != nil {
		return "", "decode Protobuf message indexes: " + err.Error()
	}
	sources := make(map[string]string, len(references)+1)
	for name, source := range references {
		sources[name] = source
	}
	const rootName = "kafkamenu-root.proto"
	sources[rootName] = schema
	resolver := &protocompile.SourceResolver{Accessor: protocompile.SourceAccessorFromMap(sources)}
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(resolver), MaxParallelism: 1}
	files, err := compiler.Compile(ctx, rootName)
	if err != nil {
		return "", "compile Protobuf schema: " + err.Error()
	}
	descriptor, err := protobufMessageDescriptor(files[0], indexes)
	if err != nil {
		return "", "select Protobuf message: " + err.Error()
	}
	message := dynamicpb.NewMessage(descriptor)
	if err := proto.Unmarshal(messagePayload, message); err != nil {
		return "", "decode Protobuf payload: " + err.Error()
	}
	textual, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(message)
	if err != nil {
		return "", "render Protobuf JSON: " + err.Error()
	}
	if len(textual) > maxAutomaticSchemaDecodeBytes {
		return "", fmt.Sprintf("decoded Protobuf JSON exceeds %d bytes", maxAutomaticSchemaDecodeBytes)
	}
	return compactDecodedJSON(textual)
}

func readConfluentMessageIndexes(payload []byte) ([]int, []byte, error) {
	count, bytesRead := binary.Varint(payload)
	if bytesRead <= 0 || count < 0 || count > 64 {
		return nil, nil, fmt.Errorf("invalid message index count")
	}
	if count == 0 {
		return []int{0}, payload[bytesRead:], nil
	}
	indexes := make([]int, int(count))
	offset := bytesRead
	for index := range indexes {
		value, read := binary.Varint(payload[offset:])
		if read <= 0 || value < 0 {
			return nil, nil, fmt.Errorf("invalid message index at position %d", index)
		}
		offset += read
		indexes[index] = int(value)
	}
	return indexes, payload[offset:], nil
}

func protobufMessageDescriptor(file protoreflect.FileDescriptor, indexes []int) (protoreflect.MessageDescriptor, error) {
	if len(indexes) == 0 {
		return nil, fmt.Errorf("message indexes are empty")
	}
	messages := file.Messages()
	var descriptor protoreflect.MessageDescriptor
	for depth, index := range indexes {
		if index < 0 || index >= messages.Len() {
			return nil, fmt.Errorf("index %d at depth %d is out of range", index, depth)
		}
		descriptor = messages.Get(index)
		messages = descriptor.Messages()
	}
	return descriptor, nil
}

func decodeJSONSchemaPayload(payload []byte) (string, string) {
	if !json.Valid(payload) {
		return "", "JSON Schema payload is not valid JSON"
	}
	return compactDecodedJSON(payload)
}

func decodeAvroPayload(payload []byte, schema string) (string, string) {
	codec, err := goavro.NewCodec(schema)
	if err != nil {
		return "", "compile Avro schema: " + err.Error()
	}
	native, remaining, err := codec.NativeFromBinary(payload)
	if err != nil {
		return "", "decode Avro payload: " + err.Error()
	}
	if len(remaining) != 0 {
		return "", fmt.Sprintf("decode Avro payload: %d trailing bytes", len(remaining))
	}
	textual, err := codec.TextualFromNative(nil, native)
	if err != nil {
		return "", "render Avro JSON: " + err.Error()
	}
	if len(textual) > maxAutomaticSchemaDecodeBytes {
		return "", fmt.Sprintf("decoded Avro JSON exceeds %d bytes", maxAutomaticSchemaDecodeBytes)
	}
	return compactDecodedJSON(textual)
}

func compactDecodedJSON(value []byte) (string, string) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, value); err != nil {
		return "", "compact decoded JSON: " + err.Error()
	}
	return compact.String(), ""
}
