package httpapi

import (
	"context"
	"net/http"
	"sort"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func (s Server) handleSchemaReferencedBy(w http.ResponseWriter, r *http.Request, subject string, version int) {
	response := SchemaReferencedByResponse{ServerTime: time.Now().UTC()}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	cfg := s.schemaConfig(r.Context())
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 8 * time.Second
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	ids, err := s.schema.ListReferencedBy(ctx, cfg, subject, version)
	if err == nil {
		response.Versions, err = s.resolveSchemaVersions(ctx, cfg, ids)
	}
	if err != nil {
		response.ErrorMessage = err.Error()
	}
	writeJSON(w, http.StatusOK, response)
}

func (s Server) resolveSchemaVersions(ctx context.Context, cfg schemaregistry.Config, ids []int) ([]SchemaVersionRow, error) {
	seen := make(map[SchemaVersionRow]struct{})
	for _, id := range ids {
		versions, err := s.schema.ListSchemaVersionsByID(ctx, cfg, id)
		if err != nil {
			return nil, err
		}
		for _, version := range versions {
			seen[SchemaVersionRow{Subject: version.Subject, Version: version.Version}] = struct{}{}
		}
	}
	rows := make([]SchemaVersionRow, 0, len(seen))
	for row := range seen {
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Subject == rows[j].Subject {
			return rows[i].Version < rows[j].Version
		}
		return rows[i].Subject < rows[j].Subject
	})
	return rows, nil
}
