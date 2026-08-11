package httpapi

import "time"

type MessagesResponse struct {
	ServerTime   time.Time    `json:"server_time"`
	ErrorMessage string       `json:"error_message,omitempty"`
	Messages     []MessageRow `json:"messages"`
	Total        int          `json:"total"`
}

type MessageRow struct {
	Topic                  string                    `json:"topic"`
	Partition              int32                     `json:"partition"`
	Offset                 int64                     `json:"offset"`
	Timestamp              time.Time                 `json:"timestamp"`
	TimestampType          string                    `json:"timestamp_type"`
	Compression            string                    `json:"compression"`
	KeyPresent             bool                      `json:"key_present"`
	ValuePresent           bool                      `json:"value_present"`
	KeySize                int                       `json:"key_size"`
	ValueSize              int                       `json:"value_size"`
	KeyBase64              string                    `json:"key_base64,omitempty"`
	ValueBase64            string                    `json:"value_base64,omitempty"`
	KeyText                string                    `json:"key_text,omitempty"`
	ValueText              string                    `json:"value_text,omitempty"`
	KeyDecodeError         string                    `json:"key_decode_error,omitempty"`
	ValueDecodeError       string                    `json:"value_decode_error,omitempty"`
	KeyMasked              bool                      `json:"key_masked,omitempty"`
	ValueMasked            bool                      `json:"value_masked,omitempty"`
	KeyEncodingHint        string                    `json:"key_encoding_hint"`
	ValueEncodingHint      string                    `json:"value_encoding_hint"`
	KeySchemaID            *int                      `json:"key_schema_id,omitempty"`
	ValueSchemaID          *int                      `json:"value_schema_id,omitempty"`
	KeySchemaType          string                    `json:"key_schema_type,omitempty"`
	ValueSchemaType        string                    `json:"value_schema_type,omitempty"`
	KeySchemaVersions      []MessageSchemaVersionRow `json:"key_schema_versions,omitempty"`
	ValueSchemaVersions    []MessageSchemaVersionRow `json:"value_schema_versions,omitempty"`
	KeySchemaLookupError   string                    `json:"key_schema_lookup_error,omitempty"`
	ValueSchemaLookupError string                    `json:"value_schema_lookup_error,omitempty"`
	Headers                []MessageHeaderRow        `json:"headers,omitempty"`
	Truncated              bool                      `json:"truncated"`
}

type MessageSchemaVersionRow struct {
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

type MessageHeaderRow struct {
	Key          string `json:"key"`
	ValuePresent bool   `json:"value_present"`
	ValueSize    int    `json:"value_size"`
	ValueBase64  string `json:"value_base64,omitempty"`
	ValueText    string `json:"value_text,omitempty"`
	DecodeError  string `json:"decode_error,omitempty"`
}

type ProduceMessageRequest struct {
	Topic       string                 `json:"topic"`
	KeyBase64   string                 `json:"key_base64,omitempty"`
	ValueBase64 string                 `json:"value_base64,omitempty"`
	Headers     []ProduceMessageHeader `json:"headers,omitempty"`
	Partition   *int32                 `json:"partition,omitempty"`
	Timestamp   string                 `json:"timestamp,omitempty"`
}

type ProduceMessageBatchRequest struct {
	Messages []ProduceMessageRequest `json:"messages"`
}

type ProduceMessageHeader struct {
	Key         string `json:"key"`
	ValueBase64 string `json:"value_base64,omitempty"`
}

type ProduceMessageResponse struct {
	Result    OperationResponse `json:"result"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
}

type ProduceMessageBatchResponse struct {
	Result   OperationResponse       `json:"result"`
	Messages []ProducedMessageResult `json:"messages"`
}

type ProducedMessageResult struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

type DeleteRecordsPreviewRequest struct {
	Topic      string                          `json:"topic"`
	Partitions []DeleteRecordsPartitionRequest `json:"partitions"`
}

type DeleteRecordsPartitionRequest struct {
	Partition    int32 `json:"partition"`
	BeforeOffset int64 `json:"before_offset"`
}

type DeleteRecordsApplyRequest struct {
	PreviewToken string `json:"preview_token"`
	ConfirmTopic string `json:"confirm_topic"`
}

type DeleteRecordsResponse struct {
	Result       OperationResponse              `json:"result"`
	Topic        string                         `json:"topic"`
	Partitions   []DeleteRecordsPartitionResult `json:"partitions"`
	PreviewToken string                         `json:"preview_token,omitempty"`
	ExpiresAt    time.Time                      `json:"expires_at,omitempty"`
}

type DeleteRecordsPartitionResult struct {
	Partition     int32 `json:"partition"`
	CurrentOldest int64 `json:"current_oldest"`
	LogEnd        int64 `json:"log_end"`
	BeforeOffset  int64 `json:"before_offset"`
}
