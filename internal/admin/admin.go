// Package admin serves gpusched's own endpoints on the admin listener:
// GET /status, GET /metrics, and manual start and unload (docs/design.md
// section 8).
package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"gpusched/internal/config"
	"gpusched/internal/sched"
)

// Unloader unloads a unit by hand. *sched.Broker implements it.
type Unloader interface {
	Unload(ctx context.Context, unit string) error
}

// Options configures New. Scheduler is required; without Unloader the unload
// endpoint answers 501, and without Metrics there is no /metrics.
type Options struct {
	Scheduler sched.Scheduler
	Unloader  Unloader
	Metrics   http.Handler
}

// Handler serves GET /status only.
func Handler(s sched.Scheduler) http.Handler { return New(Options{Scheduler: s}) }

// New serves:
//
//	GET  /status
//	GET  /metrics
//	POST /services/{name}/start   [?model=M]  start (through admission) and wait until ready
//	POST /services/{name}/unload  [?model=M]  unload now; 409 if busy
func New(o Options) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(o.Scheduler.Status())
	})
	if o.Metrics != nil {
		mux.Handle("GET /metrics", o.Metrics)
	}
	mux.HandleFunc("POST /services/{name}/start", func(w http.ResponseWriter, r *http.Request) {
		name, model := r.PathValue("name"), r.URL.Query().Get("model")
		// An upgrade-style request needs the unit running but does not make
		// it busy, so the unit is started (evicting what admission says it
		// must) and then left idle.
		t, err := o.Scheduler.Admit(r.Context(), sched.Request{Service: name, Model: model, Priority: config.Interactive, Upgrade: true})
		if err != nil {
			var rej *sched.Rejection
			if errors.As(err, &rej) {
				reply(w, rej.Status, map[string]any{"error": rej.Reason})
			} else {
				reply(w, http.StatusServiceUnavailable, map[string]any{"error": err.Error()})
			}
			return
		}
		t.Release()
		reply(w, http.StatusOK, map[string]any{"unit": sched.UnitKey(name, model), "state": "started", "waited_ms": t.Waited.Milliseconds()})
	})
	mux.HandleFunc("POST /services/{name}/unload", func(w http.ResponseWriter, r *http.Request) {
		unit := sched.UnitKey(r.PathValue("name"), r.URL.Query().Get("model"))
		if o.Unloader == nil {
			reply(w, http.StatusNotImplemented, map[string]any{"error": "unload not available"})
			return
		}
		err := o.Unloader.Unload(r.Context(), unit)
		switch {
		case err == nil:
			reply(w, http.StatusOK, map[string]any{"unit": unit, "state": "stopped"})
		case errors.Is(err, sched.ErrUnknownUnit):
			reply(w, http.StatusNotFound, map[string]any{"error": "unknown unit " + unit})
		case errors.Is(err, sched.ErrBusy), errors.Is(err, sched.ErrNotLoaded):
			reply(w, http.StatusConflict, map[string]any{"error": unit + ": " + err.Error()})
		default:
			reply(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		}
	})
	return mux
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
