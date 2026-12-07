// Package api contains Vigil's HTTP handlers and response helpers
package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
)

// errorResponse is the JSON shape of every error Vigil returns
type errorResponse struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("write JSON response", "status", status, "err", err)
	}
}

// writeError sends {"error": msg} with the given status code
func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
