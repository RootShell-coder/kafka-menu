package httpapi

import (
	"encoding/json"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

type SchemaSubjectsResponse struct {
	ServerTime     time.Time          `json:"server_time"`
	ErrorMessage   string             `json:"error_message,omitempty"`
	Subjects       []SchemaSubjectRow `json:"subjects"`
	Total          int                `json:"total"`
	NextPageToken  string             `json:"next_page_token,omitempty"`
	EndpointStatus string             `json:"endpoint_status"`
}

type SchemaSubjectSummariesResponse struct {
	ServerTime     time.Time          `json:"server_time"`
	ErrorMessage   string             `json:"error_message,omitempty"`
	Summaries      []SchemaSubjectRow `json:"summaries"`
	EndpointStatus string             `json:"endpoint_status"`
}

type SchemaVersionsResponse struct {
	ServerTime   time.Time `json:"server_time"`
	ErrorMessage string    `json:"error_message,omitempty"`
	Subject      string    `json:"subject"`
	Versions     []int     `json:"versions"`
	Total        int       `json:"total"`
}

type SchemaResponse struct {
	ServerTime   time.Time `json:"server_time"`
	ErrorMessage string    `json:"error_message,omitempty"`
	Schema       SchemaRow `json:"schema"`
}

type CompatibilityResponse struct {
	ServerTime   time.Time `json:"server_time"`
	ErrorMessage string    `json:"error_message,omitempty"`
	Subject      string    `json:"subject,omitempty"`
	Level        string    `json:"level"`
	Inherited    bool      `json:"inherited,omitempty"`
}

type SchemaCapabilitiesResponse struct {
	ServerTime          time.Time `json:"server_time"`
	ErrorMessage        string    `json:"error_message,omitempty"`
	SchemaTypes         []string  `json:"schema_types"`
	MetadataAdvertised  bool      `json:"metadata_advertised"`
	RuleSetAdvertised   bool      `json:"rule_set_advertised"`
	NormalizeAdvertised bool      `json:"normalize_advertised"`
	RestoreSupported    bool      `json:"restore_supported"`
	RestoreExplanation  string    `json:"restore_explanation,omitempty"`
}

type SchemaSubjectRow struct {
	Name           string `json:"name"`
	VersionCount   int    `json:"version_count"`
	LatestVersion  int    `json:"latest_version,omitempty"`
	LatestID       int    `json:"latest_id,omitempty"`
	SchemaType     string `json:"schema_type,omitempty"`
	Compatibility  string `json:"compatibility,omitempty"`
	ReferenceCount int    `json:"reference_count"`
	ErrorMessage   string `json:"error_message,omitempty"`
}

type SchemaRow struct {
	Subject    string                         `json:"subject"`
	Version    int                            `json:"version"`
	ID         int                            `json:"id"`
	SchemaType string                         `json:"schema_type"`
	Schema     string                         `json:"schema"`
	References []SchemaReferenceRow           `json:"references"`
	Metadata   *schemaregistry.SchemaMetadata `json:"metadata,omitempty"`
	RuleSet    *schemaregistry.SchemaRuleSet  `json:"rule_set,omitempty"`
}

type SchemaReferenceRow struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

type KSQLInfoResponse struct {
	ServerTime   time.Time   `json:"server_time"`
	ErrorMessage string      `json:"error_message,omitempty"`
	Info         KSQLInfoRow `json:"info"`
}

type KSQLObjectsResponse struct {
	ServerTime    time.Time       `json:"server_time"`
	ErrorMessage  string          `json:"error_message,omitempty"`
	Objects       []KSQLObjectRow `json:"objects"`
	Total         int             `json:"total"`
	NextPageToken string          `json:"next_page_token,omitempty"`
}

type KSQLDetailResponse struct {
	ServerTime   time.Time     `json:"server_time"`
	ErrorMessage string        `json:"error_message,omitempty"`
	Detail       KSQLDetailRow `json:"detail"`
}

type KSQLQueryResponse struct {
	ServerTime   time.Time       `json:"server_time"`
	ErrorMessage string          `json:"error_message,omitempty"`
	Result       KSQLQueryResult `json:"result"`
}

type KSQLInfoRow struct {
	Version        string `json:"version"`
	KafkaClusterID string `json:"kafka_cluster_id"`
	ServiceID      string `json:"service_id"`
	ServerStatus   string `json:"server_status"`
}

type KSQLObjectRow struct {
	Kind        string `json:"kind"`
	Name        string `json:"name"`
	Topic       string `json:"topic,omitempty"`
	KeyFormat   string `json:"key_format,omitempty"`
	ValueFormat string `json:"value_format,omitempty"`
	Status      string `json:"status,omitempty"`
	Partitions  string `json:"partitions,omitempty"`
	Replicas    string `json:"replicas,omitempty"`
}

type KSQLPropertyRow struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type KSQLDetailRow struct {
	Title string            `json:"title"`
	Rows  []KSQLPropertyRow `json:"rows"`
	Text  string            `json:"text,omitempty"`
}

type KSQLQueryResult struct {
	Columns []string        `json:"columns"`
	Rows    [][]any         `json:"rows"`
	Raw     json.RawMessage `json:"raw,omitempty"`
}
