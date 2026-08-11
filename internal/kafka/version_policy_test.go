package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestParseRequiredKafkaVersion(t *testing.T) {
	for _, value := range []string{"", "auto", "DEFAULT"} {
		if _, err := ParseRequiredKafkaVersion(value); err == nil {
			t.Fatalf("ParseRequiredKafkaVersion(%q) succeeded", value)
		}
	}
	if version, err := ParseRequiredKafkaVersion("4.0.0"); err != nil || version.String() != "4.0.0" {
		t.Fatalf("ParseRequiredKafkaVersion() = %s, %v", version, err)
	}
}

func TestSupportedKafkaVersionsAreNewestFirst(t *testing.T) {
	versions := SupportedKafkaVersions()
	wantNewest := sarama.SupportedVersions[len(sarama.SupportedVersions)-1].String()
	if len(versions) == 0 || versions[0] != wantNewest {
		t.Fatalf("supported versions start = %#v", versions)
	}
	versions[0] = "changed"
	if SupportedKafkaVersions()[0] == "changed" {
		t.Fatal("SupportedKafkaVersions returned shared mutable storage")
	}
}
