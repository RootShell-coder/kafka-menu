package httpapi

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestWriteKafkaOperationErrorMapsTypedCodes(t *testing.T) {
	tests := []struct {
		code   kafka.ErrorCode
		status int
	}{
		{code: kafka.ErrorCodeAuthentication, status: http.StatusUnauthorized},
		{code: kafka.ErrorCodeAuthorization, status: http.StatusForbidden},
		{code: kafka.ErrorCodeNotFound, status: http.StatusNotFound},
		{code: kafka.ErrorCodeConflict, status: http.StatusConflict},
		{code: kafka.ErrorCodeUnsupportedByCluster, status: http.StatusConflict},
		{code: kafka.ErrorCodeThrottled, status: http.StatusTooManyRequests},
		{code: kafka.ErrorCodeTimeout, status: http.StatusGatewayTimeout},
		{code: kafka.ErrorCodeInvalidRequest, status: http.StatusBadRequest},
	}
	for _, test := range tests {
		t.Run(string(test.code), func(t *testing.T) {
			response := httptest.NewRecorder()
			writeKafkaOperationError(response, http.StatusInternalServerError, "fallback", "fallback", &kafka.OperationError{Code: test.code, Operation: "test", Err: errors.New("typed failure")})
			if response.Code != test.status || !strings.Contains(response.Body.String(), `"code":"`+string(test.code)+`"`) {
				t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
			}
		})
	}
}

func TestWriteKafkaOperationErrorUsesSanitizedFallbackForUntypedError(t *testing.T) {
	response := httptest.NewRecorder()
	writeKafkaOperationError(response, http.StatusBadRequest, "preview_failed", "preview failed", errors.New("internal adapter detail"))
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"code":"preview_failed"`) || strings.Contains(response.Body.String(), "adapter detail") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}
