package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type clusterMemberRequest struct {
	PrincipalSource string `json:"principal_source"`
	PrincipalID     string `json:"principal_id"`
}

type clusterMemberRow struct {
	PrincipalSource string    `json:"principal_source"`
	PrincipalID     string    `json:"principal_id"`
	Username        string    `json:"username,omitempty"`
	Email           string    `json:"email,omitempty"`
	AssignedAt      time.Time `json:"assigned_at"`
}

type clusterMemberListResponse struct {
	ServerTime time.Time          `json:"server_time"`
	Members    []clusterMemberRow `json:"members"`
	Total      int                `json:"total"`
}

func (s Server) handleClusterMembers(w http.ResponseWriter, r *http.Request, clusterID string) {
	if !s.requireClusterMemberAdmin(w, r, clusterID) {
		return
	}
	if _, ok := s.loadStoredCluster(w, r, clusterID); !ok {
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.listClusterMembers(w, r, clusterID)
	case http.MethodPut:
		s.mutateClusterMember(w, r, clusterID, false)
	case http.MethodDelete:
		s.mutateClusterMember(w, r, clusterID, true)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) requireClusterMemberAdmin(w http.ResponseWriter, r *http.Request, clusterID string) bool {
	principal := s.currentPrincipal(r)
	group, err := s.effectiveGroup(r.Context(), principal)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
		return false
	}
	if group.ID == access.GroupRoot || group.ID == access.GroupAdmin {
		return true
	}
	message := "builtin root or admin group is required to manage cluster members"
	_ = s.recordAuthorizationDeniedAudit(r, access.EvaluationRequest{Capability: access.CapabilityUserAdminUpdate, Target: access.Target{ClusterID: clusterID}}, message)
	writeAPIError(w, http.StatusForbidden, "forbidden", message)
	return false
}

func (s Server) listClusterMembers(w http.ResponseWriter, r *http.Request, clusterID string) {
	if s.access == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "identity_storage_unavailable", "identity storage is unavailable")
		return
	}
	assignments, err := s.access.ListClusterUserAssignments(r.Context(), clusterID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list cluster members failed")
		return
	}
	principals, err := s.access.ListIdentityPrincipals(r.Context())
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list identity principals failed")
		return
	}
	usernames := make(map[string]string, len(principals))
	emails := make(map[string]string, len(principals))
	for _, principal := range principals {
		usernames[principal.Source+"\x00"+principal.ID] = principal.Username
		emails[principal.Source+"\x00"+principal.ID] = principal.Email
	}
	rows := make([]clusterMemberRow, 0, len(assignments))
	for _, assignment := range assignments {
		rows = append(rows, clusterMemberRow{
			PrincipalSource: assignment.PrincipalSource,
			PrincipalID:     assignment.PrincipalID,
			Username:        usernames[assignment.PrincipalSource+"\x00"+assignment.PrincipalID],
			Email:           emails[assignment.PrincipalSource+"\x00"+assignment.PrincipalID],
			AssignedAt:      assignment.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, clusterMemberListResponse{ServerTime: time.Now().UTC(), Members: rows, Total: len(rows)})
}

func (s Server) mutateClusterMember(w http.ResponseWriter, r *http.Request, clusterID string, remove bool) {
	if s.clusterAssignmentMutations == nil || s.access == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "cluster membership storage is unavailable")
		return
	}
	var request clusterMemberRequest
	if !readJSON(w, r, &request) {
		return
	}
	if !s.identityPrincipalExists(r, request.PrincipalSource, request.PrincipalID) {
		writeAPIError(w, http.StatusBadRequest, "unknown_principal", "principal is not registered in Kafka Menu")
		return
	}
	operation := "cluster.member.assign"
	if remove {
		operation = "cluster.member.remove"
	}
	event := s.clusterAuditEvent(r, operation, clusterID, "", clusterAuditDetails{ID: clusterID}, true, "")
	event.TargetType = "cluster_member"
	event.TargetName = request.PrincipalSource + ":" + request.PrincipalID
	requestJSON, _ := json.Marshal(request)
	event.RequestJSON = string(requestJSON)
	var err error
	if remove {
		err = s.clusterAssignmentMutations.DeleteClusterUserAssignmentWithAudit(r.Context(), request.PrincipalSource, request.PrincipalID, clusterID, event)
	} else {
		err = s.clusterAssignmentMutations.AssignClusterUserWithAudit(r.Context(), storage.ClusterUserAssignment{
			PrincipalSource: request.PrincipalSource,
			PrincipalID:     request.PrincipalID,
			ClusterID:       clusterID,
		}, event)
	}
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "cluster member assignment was not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "audited_mutation_failed", "change cluster membership failed")
		return
	}
	if remove {
		s.watchers.CancelPrincipalCluster(request.PrincipalSource, request.PrincipalID, clusterID)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) identityPrincipalExists(r *http.Request, source, id string) bool {
	principals, err := s.access.ListIdentityPrincipals(r.Context())
	if err != nil {
		return false
	}
	for _, principal := range principals {
		if principal.Source == source && principal.ID == id {
			return true
		}
	}
	return false
}
