package kafka

import (
	"context"
	"time"
)

type DeleteRecordsPartitionRequest struct {
	Partition    int32
	BeforeOffset int64
}

type DeleteRecordsRequest struct {
	Topic       string
	Partitions  []DeleteRecordsPartitionRequest
	PreviewOnly bool
}

type DeleteRecordsPartitionResult struct {
	Partition     int32
	CurrentOldest int64
	LogEnd        int64
	BeforeOffset  int64
}

type DeleteRecordsResult struct {
	Operation   OperationResult
	Topic       string
	PreviewOnly bool
	Partitions  []DeleteRecordsPartitionResult
}

type ProduceMessageRequest struct {
	Topic     string
	Key       []byte
	Value     []byte
	Headers   map[string][]byte
	Partition int32
	Timestamp time.Time
}

type ProduceMessageResult struct {
	Operation OperationResult
	Partition int32
	Offset    int64
}

type ProduceMessageBatchRequest struct {
	Messages []ProduceMessageRequest
}

type ProduceMessageBatchResult struct {
	Operation OperationResult
	Messages  []ProduceMessageResult
}

type MessageReadStart string

const (
	MessageReadFromOffset    MessageReadStart = "offset"
	MessageReadFromTimestamp MessageReadStart = "timestamp"
	MessageReadFromLatest    MessageReadStart = "latest"
	MessageReadFromOldest    MessageReadStart = "oldest"
)

type ReadMessagesRequest struct {
	Topic     string
	Partition int32
	Start     MessageReadStart
	Offset    int64
	Timestamp time.Time
	Limit     int
	MaxBytes  int
}

type MessageHeader struct {
	Key          string
	Value        []byte
	ValuePresent bool
	ValueSize    int
}

type MessageRecord struct {
	Topic         string
	Partition     int32
	Offset        int64
	Timestamp     time.Time
	TimestampType string
	Compression   string
	Key           []byte
	Value         []byte
	KeyPresent    bool
	ValuePresent  bool
	KeySize       int
	ValueSize     int
	Headers       []MessageHeader
	Truncated     bool
}

type ProducerClient interface {
	SendMessage(ProduceMessageRequest) (ProduceMessageResult, error)
	Close() error
}

type ProducerFactory interface {
	NewProducer(ClusterConfig, bool) (ProducerClient, error)
}

type MessageReaderClient interface {
	ReadMessages(context.Context, ReadMessagesRequest) ([]MessageRecord, error)
	Close() error
}

type MessageReaderFactory interface {
	NewMessageReader(ClusterConfig) (MessageReaderClient, error)
}
