package kafka

import (
	"context"
	"fmt"
	"github.com/IBM/sarama"
	"sort"
	"strings"
)

func (p saramaProducer) SendMessage(request ProduceMessageRequest) (ProduceMessageResult, error) {
	message := &sarama.ProducerMessage{
		Topic: strings.TrimSpace(request.Topic),
		Value: sarama.ByteEncoder(request.Value),
	}
	if len(request.Key) > 0 {
		message.Key = sarama.ByteEncoder(request.Key)
	}
	if request.Partition >= 0 {
		message.Partition = request.Partition
	}
	if !request.Timestamp.IsZero() {
		message.Timestamp = request.Timestamp
	}

	headerKeys := make([]string, 0, len(request.Headers))
	for key := range request.Headers {
		headerKeys = append(headerKeys, key)
	}
	sort.Strings(headerKeys)
	for _, key := range headerKeys {
		message.Headers = append(message.Headers, sarama.RecordHeader{
			Key:   []byte(key),
			Value: request.Headers[key],
		})
	}

	partition, offset, err := p.producer.SendMessage(message)
	if err != nil {
		return ProduceMessageResult{}, err
	}
	return ProduceMessageResult{Partition: partition, Offset: offset}, nil
}

func (p saramaProducer) Close() error {
	return p.producer.Close()
}

func (r saramaMessageReader) ReadMessages(ctx context.Context, request ReadMessagesRequest) ([]MessageRecord, error) {
	window, err := r.resolveReadWindow(request)
	if err != nil {
		return nil, err
	}
	if window.targetCount <= 0 {
		return []MessageRecord{}, nil
	}

	partitionConsumer, err := r.consumer.ConsumePartition(request.Topic, request.Partition, window.startOffset)
	if err != nil {
		return nil, err
	}
	defer partitionConsumer.Close()

	records := make([]MessageRecord, 0, request.Limit)
	remainingBytes := request.MaxBytes
	for len(records) < window.targetCount {
		select {
		case <-ctx.Done():
			if len(records) > 0 {
				return records, nil
			}
			return nil, ctx.Err()
		case message, ok := <-partitionConsumer.Messages():
			if !ok {
				return records, nil
			}
			records = append(records, copySaramaMessageRecord(message, &remainingBytes))
			if remainingBytes <= 0 {
				return records, nil
			}
		case consumerErr, ok := <-partitionConsumer.Errors():
			if !ok {
				continue
			}
			return records, consumerErr.Err
		}
	}
	return records, nil
}

func (r saramaMessageReader) resolveReadWindow(request ReadMessagesRequest) (messageReadWindow, error) {
	oldestOffset, err := r.client.GetOffset(request.Topic, request.Partition, sarama.OffsetOldest)
	if err != nil {
		return messageReadWindow{}, fmt.Errorf("get oldest offset: %w", err)
	}
	newestOffset, err := r.client.GetOffset(request.Topic, request.Partition, sarama.OffsetNewest)
	if err != nil {
		return messageReadWindow{}, fmt.Errorf("get newest offset: %w", err)
	}
	if newestOffset <= oldestOffset {
		return messageReadWindow{startOffset: newestOffset}, nil
	}

	startOffset := request.Offset
	switch request.Start {
	case MessageReadFromOffset:
		startOffset = request.Offset
	case MessageReadFromTimestamp:
		offset, err := r.client.GetOffset(request.Topic, request.Partition, request.Timestamp.UnixMilli())
		if err != nil {
			return messageReadWindow{}, fmt.Errorf("get timestamp offset: %w", err)
		}
		startOffset = offset
	case MessageReadFromLatest:
		startOffset = newestOffset - int64(request.Limit)
	case MessageReadFromOldest:
		startOffset = oldestOffset
	default:
		return messageReadWindow{}, fmt.Errorf("unsupported message read start: %s", request.Start)
	}
	return calculateMessageReadWindow(startOffset, oldestOffset, newestOffset, request.Limit), nil
}

func calculateMessageReadWindow(startOffset, oldestOffset, newestOffset int64, limit int) messageReadWindow {
	if limit <= 0 || newestOffset <= oldestOffset {
		return messageReadWindow{startOffset: newestOffset}
	}
	if startOffset < oldestOffset {
		startOffset = oldestOffset
	}
	if startOffset >= newestOffset {
		return messageReadWindow{startOffset: startOffset}
	}
	available := newestOffset - startOffset
	targetCount := int(available)
	if targetCount > limit {
		targetCount = limit
	}
	return messageReadWindow{startOffset: startOffset, targetCount: targetCount}
}

func copySaramaMessageRecord(message *sarama.ConsumerMessage, remainingBytes *int) MessageRecord {
	record := MessageRecord{
		Topic:         message.Topic,
		Partition:     message.Partition,
		Offset:        message.Offset,
		Timestamp:     message.Timestamp,
		TimestampType: messageTimestampType(message),
		Compression:   message.Compression.String(),
		KeyPresent:    message.Key != nil,
		ValuePresent:  message.Value != nil,
		KeySize:       len(message.Key),
		ValueSize:     len(message.Value),
	}
	record.Key, record.Truncated = copyWithinByteBudget(message.Key, remainingBytes)

	var truncated bool
	record.Value, truncated = copyWithinByteBudget(message.Value, remainingBytes)
	record.Truncated = record.Truncated || truncated

	record.Headers = make([]MessageHeader, 0, len(message.Headers))
	for _, header := range message.Headers {
		key := string(header.Key)
		value, headerTruncated := copyWithinByteBudget(header.Value, remainingBytes)
		record.Headers = append(record.Headers, MessageHeader{
			Key: key, Value: value, ValuePresent: header.Value != nil, ValueSize: len(header.Value),
		})
		record.Truncated = record.Truncated || headerTruncated
	}
	return record
}

func messageTimestampType(message *sarama.ConsumerMessage) string {
	if message.Timestamp.IsZero() {
		return "unavailable"
	}
	if message.LogAppendTime {
		return "log-append-time"
	}
	return "create-time"
}

func copyWithinByteBudget(data []byte, remainingBytes *int) ([]byte, bool) {
	if len(data) == 0 {
		return nil, false
	}
	if *remainingBytes <= 0 {
		return nil, true
	}
	if len(data) <= *remainingBytes {
		*remainingBytes -= len(data)
		return append([]byte(nil), data...), false
	}
	copied := append([]byte(nil), data[:*remainingBytes]...)
	*remainingBytes = 0
	return copied, true
}

func (r saramaMessageReader) Close() error {
	err := r.consumer.Close()
	if r.client != nil {
		if closeErr := r.client.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}
