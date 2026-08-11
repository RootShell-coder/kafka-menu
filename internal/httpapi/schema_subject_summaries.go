package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const (
	maxSchemaSummarySubjects = 100
	maxSchemaSummaryWorkers  = 4
	schemaSummaryTimeout     = 5 * time.Second
)

func (s Server) handleSchemaSubjectSummaries(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := SchemaSubjectSummariesResponse{ServerTime: time.Now().UTC(), EndpointStatus: "offline"}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	subjects, ok := schemaSummarySubjects(w, r)
	if !ok {
		return
	}
	timeout := schemaSummaryTimeout
	if s.requestLimit > 0 && s.requestLimit < timeout {
		timeout = s.requestLimit
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	response.Summaries = s.loadSchemaSubjectSummaries(ctx, s.schemaConfig(ctx), subjects)
	response.EndpointStatus = schemaSummaryStatus(response.Summaries)
	writeJSON(w, http.StatusOK, response)
}

func schemaSummarySubjects(w http.ResponseWriter, r *http.Request) ([]string, bool) {
	values := r.URL.Query()["subject"]
	if len(values) == 0 || len(values) > maxSchemaSummarySubjects {
		writeAPIError(w, http.StatusBadRequest, "invalid_subjects", "one to 100 schema subjects are required")
		return nil, false
	}
	seen := make(map[string]struct{}, len(values))
	subjects := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || len(value) > 512 {
			writeAPIError(w, http.StatusBadRequest, "invalid_subjects", "schema subject must contain 1 to 512 characters")
			return nil, false
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		subjects = append(subjects, value)
	}
	return subjects, true
}

func (s Server) loadSchemaSubjectSummaries(ctx context.Context, cfg schemaregistry.Config, subjects []string) []SchemaSubjectRow {
	rows := make([]SchemaSubjectRow, len(subjects))
	jobs := make(chan int, len(subjects))
	for index := range subjects {
		jobs <- index
	}
	close(jobs)
	var workers sync.WaitGroup
	workers.Add(min(len(subjects), maxSchemaSummaryWorkers))
	for range min(len(subjects), maxSchemaSummaryWorkers) {
		go func() {
			defer workers.Done()
			for index := range jobs {
				rows[index] = s.loadSchemaSubjectSummary(ctx, cfg, subjects[index])
			}
		}()
	}
	workers.Wait()
	return rows
}

func (s Server) loadSchemaSubjectSummary(ctx context.Context, cfg schemaregistry.Config, subject string) SchemaSubjectRow {
	row := SchemaSubjectRow{Name: subject}
	versions, versionsErr := s.schema.ListSubjectVersions(ctx, cfg, subject)
	if versionsErr == nil {
		row.VersionCount = len(versions)
		if len(versions) > 0 {
			row.LatestVersion = versions[len(versions)-1]
			latest, err := s.schema.GetSchema(ctx, cfg, subject, row.LatestVersion)
			if err != nil {
				versionsErr = fmt.Errorf("latest schema: %w", err)
			} else {
				row.LatestID = latest.ID
				row.SchemaType = latest.SchemaType
				row.ReferenceCount = len(latest.References)
			}
		}
	}
	compatibility, compatibilityErr := s.schema.GetSubjectCompatibility(ctx, cfg, subject)
	if compatibilityErr == nil {
		row.Compatibility = compatibility.Level
	}
	row.ErrorMessage = joinSchemaSummaryErrors(versionsErr, compatibilityErr)
	return row
}

func schemaSummaryStatus(rows []SchemaSubjectRow) string {
	for _, row := range rows {
		if row.ErrorMessage != "" {
			return "degraded"
		}
	}
	return "online"
}

func joinSchemaSummaryErrors(values ...error) string {
	parts := make([]string, 0, len(values))
	for _, value := range values {
		if value != nil {
			parts = append(parts, value.Error())
		}
	}
	return strings.Join(parts, "; ")
}
