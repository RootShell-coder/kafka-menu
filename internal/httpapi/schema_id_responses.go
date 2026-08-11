package httpapi

import "time"

type SchemaIDResponse struct {
	ServerTime   time.Time          `json:"server_time"`
	ErrorMessage string             `json:"error_message,omitempty"`
	Schema       SchemaRow          `json:"schema"`
	Versions     []SchemaVersionRow `json:"versions"`
}

type SchemaVersionRow struct {
	Subject string `json:"subject"`
	Version int    `json:"version"`
}
