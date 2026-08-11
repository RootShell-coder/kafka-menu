package httpapi

import "time"

type SchemaReferencedByResponse struct {
	ServerTime   time.Time          `json:"server_time"`
	ErrorMessage string             `json:"error_message,omitempty"`
	Versions     []SchemaVersionRow `json:"versions"`
}
