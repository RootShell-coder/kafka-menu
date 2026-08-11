package kafka

import (
	"os"
	"strings"
	"testing"
)

func TestSaramaCoverageDocumentsCompletedOperatorSurfaces(t *testing.T) {
	body, err := os.ReadFile("../../docs/reference/sarama-coverage.md")
	if err != nil {
		t.Fatalf("read Sarama coverage: %v", err)
	}
	document := string(body)
	for _, required := range []string{
		"current Kafka Platform API coverage",
		"`DeleteConsumerGroup`",
		"`RemoveConsumerGroupMembers`",
		"`DescribeLogDirs`",
		"Brokers Storage view",
		"Topics action, Operations",
	} {
		if !strings.Contains(document, required) {
			t.Errorf("Sarama coverage is missing %q", required)
		}
	}
	for _, stale := range []string{
		"This document tracks stage 14",
		"Broker log directories read-only diagnostics | `DescribeLogDirs` is exposed by Sarama `ClusterAdmin` | Diagnostics or Broker details | no | planned | planned",
	} {
		if strings.Contains(document, stale) {
			t.Errorf("Sarama coverage still contains stale inventory text %q", stale)
		}
	}
}
