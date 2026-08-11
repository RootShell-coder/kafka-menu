package httpapi

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

const messageMaskingConfirmation = "UPDATE MESSAGE MASKING"

type MessageMaskingResponse struct {
	ServerTime   time.Time            `json:"server_time"`
	Config       MessageMaskingConfig `json:"config"`
	Confirmation string               `json:"confirmation"`
}

type MessageMaskingUpdateRequest struct {
	Config       MessageMaskingConfig `json:"config"`
	Confirmation string               `json:"confirmation"`
}

type messageMaskingAuditDetails struct {
	Mode      string `json:"mode"`
	RuleCount int    `json:"rule_count"`
}

func (s Server) handleMessageMasking(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		config, err := s.readMessageMaskingConfig(r.Context())
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "masking_policy_unavailable", "message masking policy is unavailable")
			return
		}
		writeJSON(w, http.StatusOK, MessageMaskingResponse{ServerTime: time.Now().UTC(), Config: config, Confirmation: messageMaskingConfirmation})
	case http.MethodPut:
		s.updateMessageMasking(w, r)
	default:
		w.Header().Set("Allow", http.MethodGet+", "+http.MethodHead+", "+http.MethodPut)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) updateMessageMasking(w http.ResponseWriter, r *http.Request) {
	if s.settingMutations == nil || s.audit == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "masking_policy_unavailable", "audited message masking storage is unavailable")
		return
	}
	var request MessageMaskingUpdateRequest
	if !readJSONLimit(w, r, &request, maxMessageMaskingConfigBytes) {
		return
	}
	if request.Confirmation != messageMaskingConfirmation {
		writeAPIError(w, http.StatusBadRequest, "confirmation_required", "type UPDATE MESSAGE MASKING exactly")
		return
	}
	if _, err := compileMessageMasking(request.Config); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_masking_policy", err.Error())
		return
	}
	request.Config = normalizeMessageMaskingConfig(request.Config)
	encoded, err := json.Marshal(request.Config)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_masking_policy", "encode message masking policy failed")
		return
	}
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityMessageMasking, access.Target{ClusterID: cluster.ID})
	event.ClusterID, event.ClusterName = cluster.ID, cluster.Name
	event.Operation, event.TargetType, event.TargetName = "message.masking.update", "setting", messageMaskingSettingKey
	details, _ := json.Marshal(messageMaskingAuditDetails{Mode: request.Config.Mode, RuleCount: len(request.Config.Rules)})
	event.RequestJSON, event.Success = string(details), true
	if err := s.settingMutations.SetSettingWithAudit(r.Context(), messageMaskingSettingKey, string(encoded), event); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "masking_policy_update_failed", "update message masking policy failed")
		return
	}
	writeJSON(w, http.StatusOK, MessageMaskingResponse{ServerTime: time.Now().UTC(), Config: request.Config, Confirmation: messageMaskingConfirmation})
}
