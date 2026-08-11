package main

import (
	"encoding/json"
	"net/http"
	"strings"
)

type serverErrorResponse struct {
	Error serverErrorBody `json:"error"`
}

type serverErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeServerError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(serverErrorResponse{
			Error: serverErrorBody{Code: code, Message: message},
		})
		return
	}
	http.Error(w, message, status)
}

func apiNotFoundHandler(w http.ResponseWriter, r *http.Request) {
	writeServerError(w, r, http.StatusNotFound, "not_found", "API path was not found")
}
