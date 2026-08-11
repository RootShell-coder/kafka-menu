package httpapi

import (
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func operationResponse(result kafka.OperationResult) OperationResponse {
	response := OperationResponse{Operation: result.Operation, Status: string(result.Status), Targets: []OperationTargetResponse{}}
	for _, item := range result.Targets {
		target := OperationTargetResponse{Type: item.Target.Type, Name: item.Target.Name, Topic: item.Target.Topic, Status: string(item.Status)}
		if item.Target.HasPartition {
			partition := item.Target.Partition
			target.Partition = &partition
		}
		if item.Error != nil {
			target.Error = &OperationErrorResponse{Code: string(item.Error.Code), Message: item.Error.Error(), Retriable: item.Error.Retriable, OutcomeUnknown: item.Error.OutcomeUnknown}
		}
		response.Targets = append(response.Targets, target)
	}
	return response
}

func writeKafkaOperationError(w http.ResponseWriter, fallbackStatus int, fallbackCode, fallbackMessage string, err error) {
	details, ok := kafka.ErrorDetails(err)
	if !ok {
		writeAPIError(w, fallbackStatus, fallbackCode, fallbackMessage)
		return
	}
	status := fallbackStatus
	switch details.Code {
	case kafka.ErrorCodeAuthentication:
		status = http.StatusUnauthorized
	case kafka.ErrorCodeAuthorization:
		status = http.StatusForbidden
	case kafka.ErrorCodeNotFound:
		status = http.StatusNotFound
	case kafka.ErrorCodeConflict, kafka.ErrorCodeUnsupportedByCluster:
		status = http.StatusConflict
	case kafka.ErrorCodeThrottled:
		status = http.StatusTooManyRequests
	case kafka.ErrorCodeTimeout:
		status = http.StatusGatewayTimeout
	case kafka.ErrorCodeInvalidRequest:
		status = http.StatusBadRequest
	}
	writeAPIError(w, status, string(details.Code), err.Error())
}
