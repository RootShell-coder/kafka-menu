package kafka

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/IBM/sarama"
)

func classifyKafkaError(err error) (ErrorCode, bool) {
	if err == nil {
		return ErrorCodeInternal, false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ErrorCodeTimeout, true
	}
	if errors.Is(err, ErrSchedulerQueueFull) {
		return ErrorCodeThrottled, true
	}
	if errors.Is(err, ErrSchedulerQueueExpired) {
		return ErrorCodeTimeout, true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrorCodeBrokerUnavailable, true
	}
	for _, authentication := range []error{sarama.ErrSASLAuthenticationFailed} {
		if errors.Is(err, authentication) {
			return ErrorCodeAuthentication, false
		}
	}
	for _, authorization := range []error{sarama.ErrTopicAuthorizationFailed, sarama.ErrGroupAuthorizationFailed, sarama.ErrClusterAuthorizationFailed} {
		if errors.Is(err, authorization) {
			return ErrorCodeAuthorization, false
		}
	}
	if errors.Is(err, sarama.ErrUnsupportedVersion) {
		return ErrorCodeUnsupportedByCluster, false
	}
	if errors.Is(err, sarama.ErrInvalidUpdateVersion) {
		return ErrorCodeInvalidUpdateVersion, false
	}
	if errors.Is(err, sarama.ErrInvalidRequest) {
		return ErrorCodeInvalidRequest, false
	}
	if errors.Is(err, sarama.ErrUnknownTopicOrPartition) {
		return ErrorCodeNotFound, false
	}
	if errors.Is(err, sarama.ErrTopicAlreadyExists) {
		return ErrorCodeConflict, false
	}
	if errors.Is(err, sarama.ErrThrottlingQuotaExceeded) {
		return ErrorCodeThrottled, true
	}
	for _, unavailable := range []error{sarama.ErrRequestTimedOut, sarama.ErrBrokerNotAvailable, sarama.ErrNetworkException, sarama.ErrNotController} {
		if errors.Is(err, unavailable) {
			return ErrorCodeBrokerUnavailable, true
		}
	}
	var networkError net.Error
	if errors.As(err, &networkError) {
		return ErrorCodeBrokerUnavailable, networkError.Timeout() || networkError.Temporary()
	}
	return ErrorCodeInternal, false
}
