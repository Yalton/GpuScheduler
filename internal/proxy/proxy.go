// Package proxy is the per-service reverse proxy. Every request first asks the
// scheduler for admission, then goes to the service's upstream. Responses
// stream (SSE, ndjson) and WebSocket upgrades pass through.
package proxy

import (
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"

	"gpusched/internal/config"
	"gpusched/internal/sched"
)

// Request and response headers gpusched adds or reads.
const (
	HeaderPriority = "X-GPU-Priority" // a client sets "batch" to lower its own request
	HeaderWaitMs   = "X-GPU-Wait-Ms"  // time the request spent waiting for admission
)

// Handler proxies one service.
type Handler struct {
	svc   *config.Service
	sched sched.Scheduler
	log   *slog.Logger
	rp    *httputil.ReverseProxy
}

func New(svc *config.Service, s sched.Scheduler, log *slog.Logger) *Handler {
	log = log.With("service", svc.Name)
	h := &Handler{svc: svc, sched: s, log: log}
	h.rp = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(svc.UpstreamURL)
			pr.SetXForwarded()
			// Keep the client's Host: web UIs build links from it.
			pr.Out.Host = pr.In.Host
			pr.Out.Header.Del(HeaderPriority)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			log.Warn("upstream error", "path", r.URL.Path, "err", err)
			writeError(w, http.StatusBadGateway, "upstream: "+err.Error())
		},
	}
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	req := sched.Request{
		Service:  h.svc.Name,
		Priority: h.svc.Priority,
		Upgrade:  isUpgrade(r),
	}
	if strings.EqualFold(r.Header.Get(HeaderPriority), string(config.Batch)) {
		req.Priority = config.Batch
	}

	t, err := h.sched.Admit(r.Context(), req)
	if err != nil {
		var rej *sched.Rejection
		switch {
		case errors.As(err, &rej):
			h.log.Info("rejected", "path", r.URL.Path, "status", rej.Status, "reason", rej.Reason)
			if rej.RetryAfter > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(rej.RetryAfter.Seconds()))))
			}
			writeError(w, rej.Status, rej.Reason)
		case r.Context().Err() != nil:
			// The client went away while waiting; nobody is left to answer.
		default:
			h.log.Error("admission failed", "path", r.URL.Path, "err", err)
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	// An upgraded connection only needed the service running; it does not
	// keep the service busy (design section 4).
	if req.Upgrade {
		t.Release()
	} else {
		defer t.Release()
	}
	w.Header().Set(HeaderWaitMs, strconv.FormatInt(t.Waited.Milliseconds(), 10))
	h.rp.ServeHTTP(w, r)
}

func isUpgrade(r *http.Request) bool {
	if r.Header.Get("Upgrade") == "" {
		return false
	}
	for _, v := range r.Header.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
				return true
			}
		}
	}
	return false
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": http.StatusText(status), "reason": msg})
}
