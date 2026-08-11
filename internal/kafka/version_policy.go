package kafka

import (
	"fmt"
	"slices"
	"strings"

	"github.com/IBM/sarama"
)

func ParseRequiredKafkaVersion(value string) (sarama.KafkaVersion, error) {
	value = strings.TrimSpace(value)
	if value == "" || strings.EqualFold(value, "auto") || strings.EqualFold(value, "default") {
		return sarama.KafkaVersion{}, fmt.Errorf("Kafka version is required; select an explicit version supported by this application")
	}
	return ParseKafkaVersionPolicy(value)
}

func SupportedKafkaVersions() []string {
	versions := make([]string, 0, len(sarama.SupportedVersions))
	for _, version := range sarama.SupportedVersions {
		versions = append(versions, version.String())
	}
	slices.Reverse(versions)
	return versions
}
