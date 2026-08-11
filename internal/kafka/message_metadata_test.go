package kafka

import (
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestCopySaramaMessageRecordPreservesBatchMetadata(t *testing.T) {
	remaining := 1024
	record := copySaramaMessageRecord(&sarama.ConsumerMessage{
		Topic: "orders", Partition: 2, Offset: 7, Timestamp: time.Unix(10, 0),
		LogAppendTime: true, Compression: sarama.CompressionZSTD, Value: []byte("value"),
	}, &remaining)
	if record.TimestampType != "log-append-time" || record.Compression != "zstd" {
		t.Fatalf("record metadata = %#v", record)
	}
}

func TestMessageTimestampTypeHandlesLegacyRecord(t *testing.T) {
	if got := messageTimestampType(&sarama.ConsumerMessage{}); got != "unavailable" {
		t.Fatalf("zero timestamp type = %q", got)
	}
	if got := messageTimestampType(&sarama.ConsumerMessage{Timestamp: time.Unix(10, 0)}); got != "create-time" {
		t.Fatalf("producer timestamp type = %q", got)
	}
}
