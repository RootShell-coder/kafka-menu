package httpapi

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func (s Server) handleSettings(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	sections := []SettingsGroup{
		s.runtimeSettings(r.Context()),
		s.accessSettings(r.Context()),
		s.platformSettings(r.Context()),
	}
	writeJSON(w, http.StatusOK, SettingsResponse{
		ServerTime: time.Now().UTC(),
		Sections:   sections,
		Total:      settingsTotal(sections),
	})
}

func (s Server) runtimeSettings(ctx context.Context) SettingsGroup {
	cluster := clusterSummary(s.activeCluster(ctx).Kafka)
	return SettingsGroup{
		Name: "Runtime",
		Rows: []SettingRow{
			{Key: "Service version", Value: s.version, Detail: "Go server build version"},
			{Key: "Request timeout", Value: s.requestLimit.String(), Detail: "HTTP/API request timeout"},
			{Key: "Active cluster", Value: cluster.Name, Detail: cluster.Bootstrap},
			{Key: "Cluster mode", Value: readonlyValue(cluster.ReadOnly), Detail: "Active cluster write policy"},
		},
	}
}

func (s Server) accessSettings(ctx context.Context) SettingsGroup {
	capabilities := s.capabilityState(ctx)
	return SettingsGroup{
		Name: "Access",
		Rows: []SettingRow{
			{Key: "OIDC", Value: oidcValue(s.oidcSessions != nil && s.oidcSessions.Available()), Detail: "Keycloak authenticates identities; Kafka Menu owns group assignments"},
			{Key: "Root login", Value: rootLoginValue(s.authenticationRequired()), Detail: "Local system identity with API session enforcement, independent from OIDC"},
			{Key: "Groups", Value: "enabled", Detail: "root, admin, user, guest and named custom groups"},
			{Key: "Write access", Value: writeValue(capabilities), Detail: capabilities.WriteReason},
		},
	}
}

func rootLoginValue(available bool) string {
	if available {
		return "configured"
	}
	return "not configured"
}

func oidcValue(available bool) string {
	if available {
		return "configured"
	}
	return "not configured"
}

func (s Server) platformSettings(ctx context.Context) SettingsGroup {
	active := s.activeCluster(ctx)
	return SettingsGroup{
		Name: "Platform",
		Rows: []SettingRow{
			{Key: "Schema Registry", Value: configuredValue(active.SchemaRegistryURL), Detail: optionalURLDetail(active.SchemaRegistryURL)},
			{Key: "ksqlDB", Value: configuredValue(active.KSQLDBURL), Detail: optionalURLDetail(active.KSQLDBURL)},
		},
	}
}

func settingsTotal(sections []SettingsGroup) int {
	total := 0
	for _, section := range sections {
		total += len(section.Rows)
	}
	return total
}

func readonlyValue(readonly bool) string {
	if readonly {
		return "read only"
	}
	return "read/write"
}

func writeValue(capabilities CapabilityState) string {
	if capabilities.CanWrite {
		return "allowed"
	}
	return "denied"
}

func configuredValue(value string) string {
	if strings.TrimSpace(value) == "" {
		return "not configured"
	}
	return "configured"
}

func optionalURLDetail(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "-"
	}
	parsed, err := url.Parse(value)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "configured"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String()
}
