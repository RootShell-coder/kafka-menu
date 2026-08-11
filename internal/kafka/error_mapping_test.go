package kafka

import (
	"fmt"
	"testing"

	"github.com/IBM/sarama"
)

func TestClassifyKafkaError(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		code      ErrorCode
		retriable bool
	}{
		{name: "authentication", err: sarama.ErrSASLAuthenticationFailed, code: ErrorCodeAuthentication},
		{name: "authorization wrapped", err: fmt.Errorf("create: %w", sarama.ErrTopicAuthorizationFailed), code: ErrorCodeAuthorization},
		{name: "unsupported", err: sarama.ErrUnsupportedVersion, code: ErrorCodeUnsupportedByCluster},
		{name: "invalid feature update", err: sarama.ErrInvalidUpdateVersion, code: ErrorCodeInvalidUpdateVersion},
		{name: "invalid request", err: sarama.ErrInvalidRequest, code: ErrorCodeInvalidRequest},
		{name: "not found", err: sarama.ErrUnknownTopicOrPartition, code: ErrorCodeNotFound},
		{name: "conflict", err: sarama.ErrTopicAlreadyExists, code: ErrorCodeConflict},
		{name: "throttled", err: sarama.ErrThrottlingQuotaExceeded, code: ErrorCodeThrottled, retriable: true},
		{name: "broker unavailable", err: sarama.ErrBrokerNotAvailable, code: ErrorCodeBrokerUnavailable, retriable: true},
		{name: "scheduler queue full", err: ErrSchedulerQueueFull, code: ErrorCodeThrottled, retriable: true},
		{name: "scheduler queue expired", err: ErrSchedulerQueueExpired, code: ErrorCodeTimeout, retriable: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			code, retriable := classifyKafkaError(test.err)
			if code != test.code || retriable != test.retriable {
				t.Fatalf("classifyKafkaError() = %q, %v; want %q, %v", code, retriable, test.code, test.retriable)
			}
		})
	}
}
