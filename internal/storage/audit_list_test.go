package storage

import (
	"strings"
	"testing"
	"time"
)

func TestAuditListConditionsSeparatesTotalFromCursor(t *testing.T) {
	request := AuditListRequest{
		CursorID:   42,
		Descending: true,
		Filter:     "Denied",
		Principal:  "Alice",
		Cluster:    "Production",
		Operation:  "topic.delete",
		Result:     "failure",
		From:       time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		To:         time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
	}
	countConditions, countArgs := auditListConditions(request, false)
	pageConditions, pageArgs := auditListConditions(request, true)
	if strings.Contains(strings.Join(countConditions, " "), "id <") || len(countArgs) != 7 {
		t.Fatalf("count conditions include cursor: %#v %#v", countConditions, countArgs)
	}
	if !strings.Contains(strings.Join(pageConditions, " "), "id <") || len(pageArgs) != 8 || pageArgs[len(pageArgs)-1] != int64(42) {
		t.Fatalf("page cursor missing: %#v %#v", pageConditions, pageArgs)
	}
}

func TestAuditListConditionsIgnoresUnknownResult(t *testing.T) {
	conditions, args := auditListConditions(AuditListRequest{Result: "all"}, false)
	if len(conditions) != 0 || len(args) != 0 {
		t.Fatalf("all result unexpectedly filters: %#v %#v", conditions, args)
	}
}
