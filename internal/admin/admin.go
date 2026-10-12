// Package admin serves gpusched's own endpoints on the admin listener.
package admin

import (
	"encoding/json"
	"net/http"

	"gpusched/internal/sched"
)

// Handler serves GET /status.
func Handler(s sched.Scheduler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(s.Status())
	})
	return mux
}
