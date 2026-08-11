package doctest

import (
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestDockerManifestsContainExampleServices(t *testing.T) {
	for _, path := range []string{
		"../../docker/docker-service.yml",
	} {
		assertDockerServices(t, path)
	}
}

func TestDockerIgnoreFilesStayAligned(t *testing.T) {
	canonical, err := os.ReadFile("../../docker/.dockerignore")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"../../docker/Dockerfile.dockerignore",
		"../../docker/Dockerfile.connect.dockerignore",
	} {
		payload, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if string(payload) != string(canonical) {
			t.Error(path + " differs from docker/.dockerignore")
		}
	}
}

func assertDockerServices(t *testing.T, path string) {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(payload, &document); err != nil {
		t.Fatal(err)
	}
	services := stringMap(t, document["services"], "services")
	required := []string{"app", "postgres", "keycloak", "kafka-1", "kafka-2", "kafka-3", "schema-registry", "ksqldb", "kafka-connect"}
	for _, name := range required {
		if _, ok := services[name]; ok == false {
			t.Error("example stack is missing service " + name)
		}
	}
	for _, name := range []string{"kafka-1", "kafka-2", "kafka-3"} {
		service := stringMap(t, services[name], name)
		environment := stringMap(t, service["environment"], name+" environment")
		if environment["KAFKA_PROCESS_ROLES"] != "broker,controller" {
			t.Error(name + " must run as a KRaft broker/controller")
		}
		voters, ok := environment["KAFKA_CONTROLLER_QUORUM_VOTERS"].(string)
		if ok == false {
			t.Error(name + " must define KRaft controller voters")
			continue
		}
		for _, voter := range []string{"1@", "2@", "3@"} {
			if strings.Contains(voters, voter) == false {
				t.Error(name + " is missing controller voter " + voter)
			}
		}
	}
}
