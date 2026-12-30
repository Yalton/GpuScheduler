// Package proxy is the per-service reverse proxy. Every request first asks the
// scheduler for admission, then goes to the service's upstream. Responses
// stream (SSE, ndjson) and WebSocket upgrades pass through.
package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/sched"
)

// Request and response headers gpusched adds or reads.
const (
	HeaderPriority = "X-GPU-Priority" // a client sets "batch" to lower its own request
	HeaderWaitMs   = "X-GPU-Wait-Ms"  // time the request spent waiting for admission
)

// maxHeldBody is the largest request body read before asking for admission. A
// larger one is passed through unread, and its client is then only noticed
// leaving once the request reaches the upstream.
const maxHeldBody = 16 << 20

// ModelResolver finds the model a request is for (internal/models). It must
// leave r.Body readable from the start. "" means the service itself.
type ModelResolver interface {
	Model(r *http.Request) string
}

// ModelLookup is optionally implemented by a ModelResolver that can tell that
// a request names a model the server does not have (unknown). Such a request
// goes to the service unit as a light request: no reservation, so the server
// can answer 404 at once (gpusched-741).
type ModelLookup interface {
	Lookup(r *http.Request) (model string, unknown bool)
}

// ProfileMatcher picks a request's own peak (internal/profiles): a job's
// from its body, or the idle peak for a request that is not a job. light is
// true for a light or upgraded request. It must leave r.Body readable from
// the start. 0 means the service's peak.
type ProfileMatcher interface {
	Peak(r *http.Request, light bool) (peak int, name string)
}

// DialFailer is optionally implemented by a Scheduler (*sched.Broker) so the
// proxy can mark a unit stopped when dialing its upstream fails (for example,
// after the container was stopped or recreated outside gpusched) and retry the
// start once within the same request instead of returning 502 (gpusched-70p).
type DialFailer interface {
	SetRunning(unit string, running bool)
}

// StoppedChecker is optionally implemented by a Scheduler (*sched.Broker) so
// the proxy can answer configured when_stopped background polls directly
// without cold-starting a stopped unit (gpusched-7x0).
type StoppedChecker interface {
	Stopped(unit string) bool
}

type dialRetryKey struct{}

type dialRetryState struct {
	canRetry bool
	dialErr  error
}

// Option configures a Handler.
type Option func(*Handler)

// WithModels sets sched.Request.Model from m, for a service with a models
// block.
func WithModels(m ModelResolver) Option { return func(h *Handler) { h.models = m } }

// WithProfiles sets sched.Request.PeakMiB from m, for a service with a
// profiles block.
func WithProfiles(m ProfileMatcher) Option { return func(h *Handler) { h.profiles = m } }

// Handler proxies one service.
type Handler struct {
	svc      *config.Service
	sched    sched.Scheduler
	log      *slog.Logger
	rp       *httputil.ReverseProxy
	models   ModelResolver
	profiles ProfileMatcher
}

func New(svc *config.Service, s sched.Scheduler, log *slog.Logger, opts ...Option) *Handler {
	log = log.With("service", svc.Name)
	h := &Handler{svc: svc, sched: s, log: log}
	for _, o := range opts {
		o(h)
	}
	h.rp = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(svc.UpstreamURL)
			pr.SetXForwarded()
			// Keep the client's Host: web UIs build links from it.
			pr.Out.Host = pr.In.Host
			pr.Out.Header.Del(HeaderPriority)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				// The client went away (gpusched-89e): not an upstream failure,
				// and nobody is left to read an error body.
				log.Debug("client gone", "path", r.URL.Path, "err", err)
				return
			}
			if rs, _ := r.Context().Value(dialRetryKey{}).(*dialRetryState); rs != nil && rs.canRetry && isDialError(err) {
				rs.dialErr = err
				return
			}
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
	if !req.Upgrade && h.serveWhenStopped(w, r) {
		return
	}
	if strings.EqualFold(r.Header.Get(HeaderPriority), string(config.Batch)) {
		req.Priority = config.Batch
	}
	if !req.Upgrade {
		if err := holdBody(r); err != nil {
			h.log.Debug("client gone during upload", "path", r.URL.Path, "err", err)
			writeError(w, http.StatusBadRequest, "reading the request body: "+err.Error())
			return
		}
		req.Light = h.light(r)
	}
	// A light request is for the server itself, even if its body names a model
	// (Ollama's POST /api/show): it loads nothing, so it must not book the
	// model's VRAM and evict other services for it (gpusched-4sk).
	if h.models != nil && !req.Upgrade && !req.Light {
		if l, ok := h.models.(ModelLookup); ok {
			var unknown bool
			req.Model, unknown = l.Lookup(r)
			req.Light = req.Light || unknown
		} else {
			req.Model = h.models.Model(r)
		}
	}
	if h.profiles != nil {
		req.PeakMiB, req.Profile = h.profiles.Peak(r, req.Upgrade || req.Light)
		if req.Profile != "" && req.Profile != "idle" {
			h.log.Info("profile", "path", r.URL.Path, "profile", req.Profile, "peak_mib", req.PeakMiB)
		}
	}

	t, err := h.sched.Admit(r.Context(), req)
	if err != nil {
		h.writeAdmissionError(w, r, err)
		return
	}
	df, hasDF := h.sched.(DialFailer)
	canRetry := hasDF && h.svc.Lifecycle.Driver != "none" && req.Model == "" && canRewindBody(r)
	rs := &dialRetryState{canRetry: canRetry}

	waited := h.serveOnce(w, r.WithContext(context.WithValue(r.Context(), dialRetryKey{}, rs)), req, t, 0)
	if rs.dialErr == nil {
		return
	}

	// Upstream refused the connection or failed DNS lookup while gpusched
	// believed the unit was running: mark stopped and retry start once.
	h.log.Warn("upstream dial failed; marking stopped and retrying start", "path", r.URL.Path, "err", rs.dialErr)
	df.SetRunning(h.svc.Name, false)
	if err := rewindBody(r); err != nil {
		h.log.Warn("upstream error", "path", r.URL.Path, "err", rs.dialErr)
		writeError(w, http.StatusBadGateway, "upstream: "+rs.dialErr.Error())
		return
	}
	t2, err := h.sched.Admit(r.Context(), req)
	if err != nil {
		h.writeAdmissionError(w, r, err)
		return
	}
	h.serveOnce(w, r, req, t2, waited)
}

func (h *Handler) serveOnce(w http.ResponseWriter, r *http.Request, req sched.Request, t sched.Ticket, priorWait time.Duration) time.Duration {
	// An upgraded connection only needed the service running; it does not
	// keep the service busy (design section 4).
	if req.Upgrade {
		t.Release()
	} else {
		defer t.Release()
	}
	totalWait := priorWait + t.Waited
	w.Header().Set(HeaderWaitMs, strconv.FormatInt(totalWait.Milliseconds(), 10))
	h.rp.ServeHTTP(w, r)
	return totalWait
}

func (h *Handler) writeAdmissionError(w http.ResponseWriter, r *http.Request, err error) {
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
}

func isDialError(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func canRewindBody(r *http.Request) bool {
	return r.Body == nil || r.Body == http.NoBody || r.GetBody != nil
}

func rewindBody(r *http.Request) error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	rc, err := r.GetBody()
	if err != nil {
		return err
	}
	r.Body = rc
	return nil
}

// holdBody reads r's body into memory and leaves it readable from the start.
// Go's server watches for a client closing its connection only once the body
// has been read. With an unread upload, a request whose client gave up would
// stay queued, and could evict another service for an answer nobody wants
// (gpusched-7qu).
func holdBody(r *http.Request) error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	buf, err := io.ReadAll(io.LimitReader(r.Body, maxHeldBody+1))
	if err != nil {
		return err
	}
	if len(buf) > maxHeldBody {
		r.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(buf), r.Body), r.Body}
		return nil
	}
	r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(buf))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(buf)), nil }
	return nil
}

// light reports whether r matches the service's passthrough list: a request
// that starts no GPU work.
func (h *Handler) light(r *http.Request) bool {
	for _, m := range h.svc.Passthrough {
		if m.Match(r.Method, r.URL.Path) {
			return true
		}
	}
	return false
}

// serveWhenStopped serves a configured synthetic reply for a background poll
// when the unit is stopped (not running, starting, or parked), avoiding a cold
// start (gpusched-7x0).
func (h *Handler) serveWhenStopped(w http.ResponseWriter, r *http.Request) bool {
	if len(h.svc.WhenStopped) == 0 {
		return false
	}
	sc, ok := h.sched.(StoppedChecker)
	if !ok || !sc.Stopped(h.svc.Name) {
		return false
	}
	for _, sr := range h.svc.WhenStopped {
		if !sr.Match(r.Method, r.URL.Path) {
			continue
		}
		h.log.Debug("when_stopped synthetic reply", "path", r.URL.Path, "status", sr.Status)
		if sr.ContentType != "" {
			w.Header().Set("Content-Type", sr.ContentType)
		}
		w.Header().Set(HeaderWaitMs, "0")
		w.WriteHeader(sr.Status)
		if r.Method != http.MethodHead && sr.Body != "" {
			_, _ = io.WriteString(w, sr.Body)
		}
		return true
	}
	return false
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
