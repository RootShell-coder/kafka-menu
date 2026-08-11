package httpapi

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type accessSimulationRequest struct {
	PrincipalSource string `json:"principal_source"`
	PrincipalID     string `json:"principal_id"`
	ClusterID       string `json:"cluster_id"`
	ResourceName    string `json:"resource_name"`
	Capability      string `json:"capability"`
}

type accessSimulationTrace struct {
	RoleSetID        string   `json:"role_set_id"`
	RoleID           string   `json:"role_id"`
	ClusterPatterns  []string `json:"cluster_patterns,omitempty"`
	ResourcePatterns []string `json:"resource_patterns,omitempty"`
	Matched          bool     `json:"matched"`
	Code             string   `json:"code"`
	Reason           string   `json:"reason"`
}

type accessSimulationResponse struct {
	ServerTime time.Time               `json:"server_time"`
	Allowed    bool                    `json:"allowed"`
	Code       string                  `json:"code"`
	Reason     string                  `json:"reason"`
	Capability string                  `json:"capability"`
	Resource   string                  `json:"resource"`
	Action     string                  `json:"action"`
	Traces     []accessSimulationTrace `json:"traces"`
}

func (s Server) handleAccessSimulation(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	var request accessSimulationRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.PrincipalSource = strings.TrimSpace(request.PrincipalSource)
	request.PrincipalID = strings.TrimSpace(request.PrincipalID)
	request.ClusterID = strings.TrimSpace(request.ClusterID)
	request.ResourceName = strings.TrimSpace(request.ResourceName)
	capability := access.Capability(strings.TrimSpace(request.Capability))
	if request.PrincipalSource == "" || request.PrincipalID == "" || request.ClusterID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_simulation", "principal and cluster are required")
		return
	}
	if _, ok := access.LookupCapability(capability); !ok {
		writeAPIError(w, http.StatusBadRequest, "invalid_simulation", "capability is unknown")
		return
	}
	principal := accessPrincipal{Source: request.PrincipalSource, ID: request.PrincipalID}
	policy, err := s.simulationClusterPolicy(r, request.ClusterID)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_simulation", "cluster was not found")
		return
	}
	target := access.Target{ClusterID: request.ClusterID, Resource: request.ResourceName}
	permission, _ := access.PermissionForCapability(capability)
	setTypedSimulationTarget(&target, permission.Resource, request.ResourceName)
	decision, err := s.evaluatePrincipalAccess(r.Context(), principal, access.EvaluationRequest{Capability: capability, Target: target, ClusterPolicy: policy})
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
		return
	}
	traces, err := s.accessSimulationTraces(r, principal, capability, target, policy)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "simulation_failed", "resolve access sources failed")
		return
	}
	writeJSON(w, http.StatusOK, accessSimulationResponse{
		ServerTime: time.Now().UTC(), Allowed: decision.Allowed, Code: decision.Code,
		Reason: decision.Reason, Capability: string(capability), Resource: string(permission.Resource),
		Action: string(permission.Action), Traces: traces,
	})
}

func (s Server) simulationClusterPolicy(r *http.Request, clusterID string) (access.ClusterPolicy, error) {
	if s.clusters != nil {
		cluster, err := s.clusters.GetCluster(r.Context(), clusterID)
		if err != nil {
			return access.ClusterPolicy{}, err
		}
		return access.ClusterPolicy{ReadOnly: cluster.ReadOnly, CredentialsMode: access.CredentialsModeReadWrite}, nil
	}
	cluster := s.activeCluster(r.Context()).Kafka
	if cluster.ID != clusterID {
		return access.ClusterPolicy{}, storage.ErrNotFound
	}
	return access.ClusterPolicy{ReadOnly: cluster.ReadOnly, CredentialsMode: access.CredentialsModeReadWrite}, nil
}

func setTypedSimulationTarget(target *access.Target, resource access.Resource, value string) {
	switch resource {
	case access.ResourceTopic, access.ResourceTopicData:
		target.Topic = value
	case access.ResourceConsumerGroup:
		target.ConsumerGroup = value
	case access.ResourceSchema:
		target.SchemaSubject = value
	case access.ResourceKSQLDB:
		target.KSQLDBObject = value
	}
}

func (s Server) accessSimulationTraces(r *http.Request, principal accessPrincipal, capability access.Capability, target access.Target, policy access.ClusterPolicy) ([]accessSimulationTrace, error) {
	assignments, err := s.access.ListUserGroupAssignmentsForPrincipal(r.Context(), principal.Source, principal.ID)
	if err != nil {
		return nil, err
	}
	traces := make([]accessSimulationTrace, 0)
	for _, assignment := range assignments {
		if builtin, ok := access.BuiltinGroup(access.GroupID(assignment.GroupID)); ok {
			roleID := assignment.GroupID
			if len(builtin.RoleBindings) > 0 {
				roleID = builtin.RoleBindings[0].RoleID
			}
			for _, grant := range builtin.Grants {
				if grant.Capability == capability {
					traces = append(traces, simulationTrace(assignment.GroupID, roleID, grant, capability, target, policy))
				}
			}
			continue
		}
		stored, groupErr := s.access.GetAccessGroup(r.Context(), assignment.GroupID)
		if errors.Is(groupErr, storage.ErrNotFound) {
			continue
		}
		if groupErr != nil {
			return nil, groupErr
		}
		roles, ok := s.access.(accessRoleStore)
		if !ok {
			return nil, errors.New("role storage is unavailable")
		}
		for _, binding := range stored.RoleBindings {
			role, roleErr := roles.GetAccessRole(r.Context(), binding.RoleID)
			if roleErr != nil {
				return nil, roleErr
			}
			if roleGrantsCapability(role, capability) {
				grant := access.CapabilityGrant{Capability: capability, ClusterPatterns: binding.ClusterPatterns, ResourcePatterns: binding.ResourcePatterns}
				traces = append(traces, simulationTrace(stored.ID, role.ID, grant, capability, target, policy))
			}
		}
	}
	return traces, nil
}

func roleGrantsCapability(role storage.AccessRole, capability access.Capability) bool {
	for _, permission := range role.Permissions {
		for _, candidate := range access.CapabilitiesForPermission(access.Permission{Resource: access.Resource(permission.Resource), Action: access.Action(permission.Action)}) {
			if candidate == capability {
				return true
			}
		}
	}
	return false
}

func simulationTrace(roleSetID, roleID string, grant access.CapabilityGrant, capability access.Capability, target access.Target, policy access.ClusterPolicy) accessSimulationTrace {
	decision := access.NewEffectiveAccess(access.Group{Grants: []access.CapabilityGrant{grant}}).Evaluate(access.EvaluationRequest{Capability: capability, Target: target, ClusterPolicy: policy})
	return accessSimulationTrace{RoleSetID: roleSetID, RoleID: roleID, ClusterPatterns: grant.ClusterPatterns, ResourcePatterns: grant.ResourcePatterns, Matched: decision.Allowed, Code: decision.Code, Reason: decision.Reason}
}
