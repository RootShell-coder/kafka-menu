package access

import (
	"os"
	"strings"
	"testing"
)

func TestKafkaPermissionMatrixCoversKafkaCapabilities(t *testing.T) {
	body, err := os.ReadFile("../../docs/security/kafka-permissions.md")
	if err != nil {
		t.Fatalf("read Kafka permission matrix: %v", err)
	}
	document := string(body)
	for _, info := range CapabilityCatalog() {
		if !isKafkaProtocolCapability(info.Capability) {
			continue
		}
		needle := "`" + string(info.Capability) + "`"
		if !strings.Contains(document, needle) {
			t.Errorf("Kafka permission matrix is missing capability %s", info.Capability)
		}
	}
}

func isKafkaProtocolCapability(capability Capability) bool {
	value := string(capability)
	if capability == CapabilityClusterView || capability == CapabilityClusterUpdateFeatures {
		return true
	}
	for _, prefix := range []string{"broker.", "topic.", "message.", "consumer_group.", "acl.", "scram.", "quota."} {
		if strings.HasPrefix(value, prefix) {
			return true
		}
	}
	return false
}
