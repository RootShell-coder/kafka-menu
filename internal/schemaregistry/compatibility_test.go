package schemaregistry

import "testing"

func TestValidateCompatibilityLevels(t *testing.T) {
	for _, level := range []string{"BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE", "NONE"} {
		if err := validateCompatibilityLevel(level); err != nil {
			t.Errorf("valid compatibility level %s rejected: %v", level, err)
		}
	}
	if err := validateCompatibilityLevel("ALL"); err == nil {
		t.Fatal("unknown compatibility level was accepted")
	}
}
