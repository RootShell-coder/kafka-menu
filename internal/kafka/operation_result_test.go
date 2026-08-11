package kafka

import (
	"errors"
	"io"
	"testing"
)

func TestExecutedWriteEOFIsOutcomeUnknownAndRetriable(t *testing.T) {
	result, err := failedExecutedWrite("scram.upsert", []OperationTarget{{Type: "scram_credential", Name: "alice:SCRAM-SHA-256"}}, io.EOF)
	if err == nil || result.Status != OperationStatusOutcomeUnknown || len(result.Targets) != 1 {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	details := result.Targets[0].Error
	if details == nil || details.Code != ErrorCodeBrokerUnavailable || !details.Retriable || !details.OutcomeUnknown {
		t.Fatalf("unexpected EOF classification: %#v", details)
	}
}

func TestNewOperationResultSummarizesTargets(t *testing.T) {
	tests := []struct {
		name    string
		targets []TargetResult
		want    OperationStatus
	}{
		{name: "empty", want: OperationStatusFailed},
		{name: "success", targets: []TargetResult{{Status: OperationStatusSucceeded}}, want: OperationStatusSucceeded},
		{name: "preview", targets: []TargetResult{{Status: OperationStatusPreviewed}, {Status: OperationStatusPreviewed}}, want: OperationStatusPreviewed},
		{name: "partial", targets: []TargetResult{{Status: OperationStatusSucceeded}, {Status: OperationStatusFailed}}, want: OperationStatusPartial},
		{name: "unknown status wins", targets: []TargetResult{{Status: OperationStatusSucceeded}, {Status: OperationStatusOutcomeUnknown}}, want: OperationStatusOutcomeUnknown},
		{name: "unknown error wins", targets: []TargetResult{{Status: OperationStatusFailed, Error: &OperationError{OutcomeUnknown: true}}}, want: OperationStatusOutcomeUnknown},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := NewOperationResult("test", test.targets)
			if result.Status != test.want {
				t.Fatalf("status = %q, want %q", result.Status, test.want)
			}
		})
	}
}

func TestOperationResultCopiesTargetSlice(t *testing.T) {
	targets := []TargetResult{{Status: OperationStatusSucceeded}}
	result := NewOperationResult("test", targets)
	targets[0].Status = OperationStatusFailed
	if result.Targets[0].Status != OperationStatusSucceeded {
		t.Fatalf("result targets changed through input slice: %#v", result.Targets)
	}
}

func TestOperationErrorSupportsErrorsAsAndUnwrap(t *testing.T) {
	cause := errors.New("broker timed out")
	err := &OperationError{
		Code:           ErrorCodeTimeout,
		Operation:      "create topic",
		Target:         OperationTarget{Type: "topic", Name: "orders"},
		Retriable:      true,
		OutcomeUnknown: true,
		Err:            cause,
	}

	details, ok := ErrorDetails(err)
	if !ok || details != err {
		t.Fatalf("ErrorDetails() = %#v, %v", details, ok)
	}
	if !errors.Is(err, cause) {
		t.Fatal("operation error does not unwrap its cause")
	}
	if got := err.Error(); got != "create topic: orders: broker timed out" {
		t.Fatalf("Error() = %q", got)
	}
}

func TestOperationTargetFormatsPartition(t *testing.T) {
	target := OperationTarget{Type: "partition", Topic: "orders", Partition: 3, HasPartition: true}
	if got := target.String(); got != "orders[3]" {
		t.Fatalf("String() = %q", got)
	}
}
