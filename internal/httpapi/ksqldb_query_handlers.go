package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
)

type ksqlQueryRequest struct {
	SQL       string `json:"sql"`
	RowLimit  int    `json:"row_limit"`
	ByteLimit int64  `json:"byte_limit"`
}

type ksqlStatementRequest struct {
	SQL          string `json:"sql"`
	Confirmation string `json:"confirmation"`
}

type ksqlTerminateRequest struct {
	Confirmation string `json:"confirmation"`
}

type ksqlQueryResponse struct {
	ServerTime time.Time       `json:"server_time"`
	Result     KSQLQueryResult `json:"result"`
	Rows       int             `json:"rows"`
	Bytes      int64           `json:"bytes"`
	ElapsedMS  int64           `json:"elapsed_ms"`
	Truncated  bool            `json:"truncated"`
}

type ksqlStatementPreviewResponse struct {
	ServerTime           time.Time `json:"server_time"`
	Class                string    `json:"class"`
	Verb                 string    `json:"verb"`
	Objects              []string  `json:"objects"`
	Dangerous            bool      `json:"dangerous"`
	RequiredConfirmation string    `json:"required_confirmation"`
}

type ksqlStatementResponse struct {
	ServerTime time.Time `json:"server_time"`
	Class      string    `json:"class"`
	Verb       string    `json:"verb"`
	Objects    []string  `json:"objects"`
	Message    string    `json:"message"`
}

func (s Server) handleKSQLPullSQL(w http.ResponseWriter, r *http.Request) {
	if !allowKSQLPost(w, r) {
		return
	}
	var request ksqlQueryRequest
	if !readJSONLimit(w, r, &request, 1<<20) {
		return
	}
	analysis, ok := s.authorizeKSQLStatement(w, r, request.SQL, access.CapabilityKSQLDBPullQuery, ksqldb.StatementPullQuery)
	if !ok {
		return
	}
	result, stats, err := s.ksql.PullSQL(r.Context(), s.ksqlConfig(r.Context()), request.SQL, s.queryLimits(r.Context(), request))
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "ksqldb_query_failed", sanitizedOperationError(err))
		return
	}
	_ = analysis
	writeJSON(w, http.StatusOK, ksqlQueryResponse{
		ServerTime: time.Now().UTC(), Result: ksqlQueryResult(result), Rows: stats.Rows,
		Bytes: stats.Bytes, ElapsedMS: stats.Elapsed.Milliseconds(), Truncated: stats.Truncated,
	})
}

func (s Server) handleKSQLPushQuery(w http.ResponseWriter, r *http.Request) {
	if !allowKSQLPost(w, r) {
		return
	}
	var request ksqlQueryRequest
	if !readJSONLimit(w, r, &request, 1<<20) {
		return
	}
	if _, ok := s.authorizeKSQLStatement(w, r, request.SQL, access.CapabilityKSQLDBPushQuery, ksqldb.StatementPushQuery); !ok {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeAPIError(w, http.StatusInternalServerError, "streaming_unavailable", "HTTP streaming is unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	stats, err := s.ksql.StreamQuery(r.Context(), s.ksqlConfig(r.Context()), request.SQL, s.queryLimits(r.Context(), request), func(item ksqldb.StreamItem) error {
		event := struct {
			Sequence int             `json:"sequence"`
			Row      bool            `json:"row"`
			Payload  json.RawMessage `json:"payload"`
		}{Sequence: item.Sequence, Row: item.Row, Payload: item.Payload}
		return writeServerSentEvent(w, flusher, "data", event)
	})
	if err != nil {
		_ = writeServerSentEvent(w, flusher, "error", map[string]string{"message": sanitizedOperationError(err)})
		return
	}
	_ = writeServerSentEvent(w, flusher, "complete", map[string]any{
		"rows": stats.Rows, "bytes": stats.Bytes, "elapsed_ms": stats.Elapsed.Milliseconds(), "truncated": stats.Truncated,
	})
}

func (s Server) handleKSQLStatementPreview(w http.ResponseWriter, r *http.Request) {
	if !allowKSQLPost(w, r) {
		return
	}
	var request ksqlStatementRequest
	if !readJSONLimit(w, r, &request, 1<<20) {
		return
	}
	analysis, ok := s.authorizeKSQLExecutable(w, r, request.SQL)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, ksqlStatementPreviewResponse{
		ServerTime: time.Now().UTC(), Class: string(analysis.Class), Verb: analysis.Verb,
		Objects: analysis.Objects, Dangerous: analysis.Dangerous,
		RequiredConfirmation: requiredKSQLConfirmation(analysis),
	})
}

func (s Server) handleKSQLStatement(w http.ResponseWriter, r *http.Request) {
	if !allowKSQLPost(w, r) {
		return
	}
	var request ksqlStatementRequest
	if !readJSONLimit(w, r, &request, 1<<20) {
		return
	}
	analysis, ok := s.authorizeKSQLExecutable(w, r, request.SQL)
	if !ok {
		return
	}
	required := requiredKSQLConfirmation(analysis)
	if request.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_required", "type the exact confirmation returned by preview")
		return
	}
	details := ksqlAuditDetails{Class: string(analysis.Class), Verb: analysis.Verb, Objects: analysis.Objects}
	if err := s.recordKSQLAudit(r, access.CapabilityKSQLDBExecute, "ksqldb.statement.execute.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	result, err := s.ksql.ExecuteStatement(r.Context(), s.ksqlConfig(r.Context()), request.SQL)
	if err != nil {
		_ = s.recordKSQLAudit(r, access.CapabilityKSQLDBExecute, "ksqldb.statement.execute.result", details, false, sanitizedOperationError(err))
		writeAPIError(w, http.StatusBadGateway, "ksqldb_statement_failed", sanitizedOperationError(err))
		return
	}
	if err := s.recordKSQLAudit(r, access.CapabilityKSQLDBExecute, "ksqldb.statement.execute.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	writeJSON(w, http.StatusOK, ksqlStatementResponse{
		ServerTime: time.Now().UTC(), Class: string(result.Analysis.Class), Verb: result.Analysis.Verb,
		Objects: result.Analysis.Objects, Message: result.Message,
	})
}

func (s Server) handleKSQLTerminate(w http.ResponseWriter, r *http.Request, queryID string) {
	if !allowKSQLPost(w, r) {
		return
	}
	var request ksqlTerminateRequest
	if !readJSONLimit(w, r, &request, 8<<10) {
		return
	}
	required := "TERMINATE " + queryID
	if request.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_required", "type exactly: "+required)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityKSQLDBTerminate, access.Target{KSQLDBObject: queryID}) {
		return
	}
	details := ksqlAuditDetails{Class: string(ksqldb.StatementTerminate), Verb: "TERMINATE", Objects: []string{queryID}}
	if err := s.recordKSQLAudit(r, access.CapabilityKSQLDBTerminate, "ksqldb.query.terminate.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	if err := s.ksql.TerminateQuery(r.Context(), s.ksqlConfig(r.Context()), queryID); err != nil {
		_ = s.recordKSQLAudit(r, access.CapabilityKSQLDBTerminate, "ksqldb.query.terminate.result", details, false, sanitizedOperationError(err))
		writeAPIError(w, http.StatusBadGateway, "ksqldb_terminate_failed", sanitizedOperationError(err))
		return
	}
	if err := s.recordKSQLAudit(r, access.CapabilityKSQLDBTerminate, "ksqldb.query.terminate.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"server_time": time.Now().UTC(), "query_id": queryID, "terminated": true})
}

func (s Server) authorizeKSQLExecutable(w http.ResponseWriter, r *http.Request, sql string) (ksqldb.StatementAnalysis, bool) {
	analysis, err := ksqldb.AnalyzeStatement(sql)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_ksqldb_statement", err.Error())
		return ksqldb.StatementAnalysis{}, false
	}
	if analysis.Class != ksqldb.StatementDDL && analysis.Class != ksqldb.StatementDML {
		writeAPIError(w, http.StatusBadRequest, "invalid_ksqldb_statement", "execute accepts only DDL and DML statements")
		return ksqldb.StatementAnalysis{}, false
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityKSQLDBExecute, access.Target{KSQLDBObject: primaryKSQLObject(analysis)}) {
		return ksqldb.StatementAnalysis{}, false
	}
	return analysis, true
}

func (s Server) authorizeKSQLStatement(w http.ResponseWriter, r *http.Request, sql string, capability access.Capability, class ksqldb.StatementClass) (ksqldb.StatementAnalysis, bool) {
	analysis, err := ksqldb.AnalyzeStatement(sql)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_ksqldb_statement", err.Error())
		return ksqldb.StatementAnalysis{}, false
	}
	if analysis.Class != class {
		writeAPIError(w, http.StatusBadRequest, "invalid_ksqldb_statement", fmt.Sprintf("expected %s statement", class))
		return ksqldb.StatementAnalysis{}, false
	}
	if !s.requireKafkaTargetAccess(w, r, capability, access.Target{KSQLDBObject: primaryKSQLObject(analysis)}) {
		return ksqldb.StatementAnalysis{}, false
	}
	return analysis, true
}

func (s Server) queryLimits(ctx context.Context, request ksqlQueryRequest) ksqldb.QueryLimits {
	limits := ksqldb.QueryLimits{Rows: request.RowLimit, Bytes: request.ByteLimit}
	endpoint := s.activeCluster(ctx).KSQLEndpoint
	if endpoint.RowLimit > 0 && (limits.Rows <= 0 || limits.Rows > endpoint.RowLimit) {
		limits.Rows = endpoint.RowLimit
	}
	if endpoint.ByteLimit > 0 && (limits.Bytes <= 0 || limits.Bytes > endpoint.ByteLimit) {
		limits.Bytes = endpoint.ByteLimit
	}
	return limits
}

func primaryKSQLObject(analysis ksqldb.StatementAnalysis) string {
	if len(analysis.Objects) > 0 {
		return analysis.Objects[0]
	}
	return analysis.Verb
}

func requiredKSQLConfirmation(analysis ksqldb.StatementAnalysis) string {
	if analysis.Dangerous && len(analysis.Objects) > 0 {
		return analysis.Verb + " " + analysis.Objects[0]
	}
	return "EXECUTE " + analysis.Verb
}

func allowKSQLPost(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodPost {
		return true
	}
	w.Header().Set("Allow", http.MethodPost)
	writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	return false
}

func writeServerSentEvent(w http.ResponseWriter, flusher http.Flusher, event string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, payload); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

type ksqlAuditDetails struct {
	Class   string   `json:"class"`
	Verb    string   `json:"verb"`
	Objects []string `json:"objects,omitempty"`
}

func (s Server) recordKSQLAudit(r *http.Request, capability access.Capability, operation string, details ksqlAuditDetails, success bool, errorMessage string) error {
	if s.audit == nil {
		return nil
	}
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), capability, access.Target{ClusterID: cluster.ID, KSQLDBObject: strings.Join(details.Objects, ",")})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "ksqldb_statement"
	event.TargetName = strings.Join(details.Objects, ",")
	payload, _ := json.Marshal(details)
	event.RequestJSON = string(payload)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
