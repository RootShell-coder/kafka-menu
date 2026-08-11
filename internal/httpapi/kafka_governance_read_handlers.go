package httpapi

import (
	"net/http"
	"sort"
	"strings"
	"time"
)

func (s Server) handleACLs(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.handleCreateACLs(w, r)
		return
	}
	if r.Method == http.MethodDelete {
		s.handleDeleteACLApply(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	response := ACLsResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"resource": {}, "principal": {}, "operation": {}, "permission": {}}, fieldSet("resource_type", "resource_name", "pattern_type", "principal", "host", "operation", "permission_type"), "resource")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	acls, err := s.kafka.ListACLs(ctx, s.activeCluster(ctx).Kafka)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := aclRows(acls)
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(strings.Join([]string{row.ResourceType, row.ResourceName, row.PatternType, row.Principal, row.Host, row.Operation, row.PermissionType}, "\x00")), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		comparison := 0
		switch query.Sort {
		case "principal":
			comparison = strings.Compare(rows[i].Principal, rows[j].Principal)
		case "operation":
			comparison = strings.Compare(rows[i].Operation, rows[j].Operation)
		case "permission":
			comparison = strings.Compare(rows[i].PermissionType, rows[j].PermissionType)
		default:
			comparison = strings.Compare(rows[i].ResourceType+"\x00"+rows[i].ResourceName, rows[j].ResourceType+"\x00"+rows[j].ResourceName)
		}
		if query.Desc {
			return comparison > 0
		}
		return comparison < 0
	})
	response.ACLs, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "acls", query)
}

func (s Server) handleQuotas(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPatch {
		s.handleAlterClientQuota(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	response := QuotasResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"entity": {}, "config": {}, "value": {}}, fieldSet("entity", "components", "config_key", "value"), "entity")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	quotas, err := s.kafka.ListClientQuotas(ctx, s.activeCluster(ctx).Kafka)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := quotaRows(quotas)
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(row.Entity+"\x00"+row.ConfigKey), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		comparison := 0
		switch query.Sort {
		case "config":
			comparison = strings.Compare(rows[i].ConfigKey, rows[j].ConfigKey)
		case "value":
			if rows[i].Value < rows[j].Value {
				comparison = -1
			} else if rows[i].Value > rows[j].Value {
				comparison = 1
			}
		default:
			comparison = strings.Compare(rows[i].Entity, rows[j].Entity)
		}
		if query.Desc {
			return comparison > 0
		}
		return comparison < 0
	})
	response.Quotas, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "quotas", query)
}

func (s Server) handleSCRAM(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.handleUpsertSCRAMCredential(w, r)
		return
	}
	if r.Method == http.MethodDelete {
		s.handleDeleteSCRAMCredential(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	response := SCRAMResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"user": {}, "mechanism": {}, "iterations": {}}, fieldSet("user", "mechanism", "iterations", "error_message"), "user")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	credentials, err := s.kafka.ListSCRAMCredentials(ctx, s.activeCluster(ctx).Kafka)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := scramRows(credentials)
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(row.User+"\x00"+row.Mechanism+"\x00"+row.ErrorMessage), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		comparison := 0
		switch query.Sort {
		case "mechanism":
			comparison = strings.Compare(rows[i].Mechanism, rows[j].Mechanism)
		case "iterations":
			comparison = int(rows[i].Iterations - rows[j].Iterations)
		default:
			comparison = strings.Compare(rows[i].User, rows[j].User)
		}
		if query.Desc {
			return comparison > 0
		}
		return comparison < 0
	})
	response.Credentials, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "credentials", query)
}
