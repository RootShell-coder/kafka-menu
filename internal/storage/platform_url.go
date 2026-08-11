package storage

import (
	"fmt"
	"net/url"
	"strings"
)

func validatePlatformURL(name, value string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("%s URL must use http or https and include a host", name)
	}
	if parsed.User != nil {
		return fmt.Errorf("%s URL must not contain credentials", name)
	}
	return nil
}

// SanitizePlatformURL prevents userinfo from crossing an export boundary.
func SanitizePlatformURL(value string) string {
	parsed, err := url.Parse(strings.TrimSpace(value))
	if err != nil {
		return ""
	}
	parsed.User = nil
	return parsed.String()
}
