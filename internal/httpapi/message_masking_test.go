package httpapi

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestMessageMaskingShowByDefaultMasksPathsAcrossArrays(t *testing.T) {
	mask, err := compileMessageMasking(MessageMaskingConfig{
		Mode:  messageMaskingModeShowByDefault,
		Rules: []MessageMaskingRule{{TopicPattern: `^users$`, JSONPaths: []string{"name", "address.firstLine"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := []MessageRow{{Topic: "users", ValueBase64: base64.StdEncoding.EncodeToString([]byte(`{"name":"Ada","status":"active","address":[{"firstLine":"one","country":"GB"},{"firstLine":"two","country":"FR"}]}`))}}
	mask.apply(rows)
	if !rows[0].ValueMasked || rows[0].ValueBase64 != "" {
		t.Fatalf("masked bytes leaked: %#v", rows[0])
	}
	for _, expected := range []string{`"name":"xxxx"`, `"firstLine":"xxxx"`, `"status":"active"`, `"country":"GB"`} {
		if !strings.Contains(rows[0].ValueText, expected) {
			t.Fatalf("masked JSON %s does not contain %s", rows[0].ValueText, expected)
		}
	}
}

func TestMessageMaskingMaskByDefaultShowsOnlyConfiguredPaths(t *testing.T) {
	mask, err := compileMessageMasking(MessageMaskingConfig{
		Mode:  messageMaskingModeMaskByDefault,
		Rules: []MessageMaskingRule{{TopicPattern: `^users$`, JSONPaths: []string{"status", "address.country"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := []MessageRow{{Topic: "users", ValueText: `{"name":"Ada","status":"active","address":[{"firstLine":"one","country":"GB"}]}`}}
	mask.apply(rows)
	for _, expected := range []string{`"name":"xxxx"`, `"status":"active"`, `"firstLine":"xxxx"`, `"country":"GB"`} {
		if !strings.Contains(rows[0].ValueText, expected) {
			t.Fatalf("masked JSON %s does not contain %s", rows[0].ValueText, expected)
		}
	}
}

func TestMessageMaskingMaskByDefaultHidesUnstructuredAndUnmatchedData(t *testing.T) {
	mask, err := compileMessageMasking(MessageMaskingConfig{Mode: messageMaskingModeMaskByDefault})
	if err != nil {
		t.Fatal(err)
	}
	rows := []MessageRow{
		{Topic: "binary", KeyBase64: base64.StdEncoding.EncodeToString([]byte{0xff, 0x01})},
		{Topic: "json", ValueText: `{"secret":"value"}`},
	}
	mask.apply(rows)
	if rows[0].KeyBase64 != "" || rows[0].KeyText != "xxxx" || !rows[0].KeyMasked {
		t.Fatalf("unstructured payload was not hidden: %#v", rows[0])
	}
	if rows[1].ValueBase64 != "" || !rows[1].ValueMasked || !strings.Contains(rows[1].ValueText, `"secret":"xxxx"`) {
		t.Fatalf("unmatched JSON was not masked: %#v", rows[1])
	}
}

func TestMessageMaskingPreservesNullTombstoneAndEmptyPayloadState(t *testing.T) {
	mask, err := compileMessageMasking(MessageMaskingConfig{Mode: messageMaskingModeMaskByDefault})
	if err != nil {
		t.Fatal(err)
	}
	rows := []MessageRow{
		{Topic: "values", ValuePresent: false, ValueEncodingHint: "null"},
		{Topic: "values", ValuePresent: true, ValueEncodingHint: "empty"},
	}
	mask.apply(rows)
	if rows[0].ValueMasked || rows[0].ValueText != "" || rows[1].ValueMasked || rows[1].ValueText != "" {
		t.Fatalf("null/empty state was replaced by masking: %#v", rows)
	}
}

func TestCompileMessageMaskingRejectsUnsafeConfiguration(t *testing.T) {
	for _, config := range []MessageMaskingConfig{
		{Mode: "unknown"},
		{Mode: messageMaskingModeShowByDefault, Rules: []MessageMaskingRule{{TopicPattern: "[", JSONPaths: []string{"id"}}}},
		{Mode: messageMaskingModeShowByDefault, Rules: []MessageMaskingRule{{TopicPattern: ".*", JSONPaths: []string{"address..line"}}}},
	} {
		if _, err := compileMessageMasking(config); err == nil {
			t.Fatalf("invalid config accepted: %#v", config)
		}
	}
}
