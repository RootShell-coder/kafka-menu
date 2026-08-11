package httpapi

import (
	"encoding/json"
	"net/http"
)

func writeListJSON(w http.ResponseWriter, status int, response any, collection string, query listQuery) {
	if len(query.Fields) == 0 {
		writeJSON(w, status, response)
		return
	}
	payload, err := json.Marshal(response)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "response_encode_failed", "response could not be encoded")
		return
	}
	var document map[string]any
	if err := json.Unmarshal(payload, &document); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "response_encode_failed", "response could not be encoded")
		return
	}
	allowed := make(map[string]struct{}, len(query.Fields))
	for _, field := range query.Fields {
		allowed[field] = struct{}{}
	}
	if rows, ok := document[collection].([]any); ok {
		for _, raw := range rows {
			if row, ok := raw.(map[string]any); ok {
				for key := range row {
					if _, keep := allowed[key]; !keep {
						delete(row, key)
					}
				}
			}
		}
	}
	writeJSON(w, status, document)
}
