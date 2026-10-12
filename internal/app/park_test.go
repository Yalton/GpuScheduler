package app

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/lifecycle"
)

// warnLog records every log record at WARN or above, and passes everything to
// the test log.
type warnLog struct {
	slog.Handler
	rec *warnRecs
}

type warnRecs struct {
	mu   sync.Mutex
	msgs []string
}

func (h *warnLog) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelWarn {
		h.rec.mu.Lock()
		h.rec.msgs = append(h.rec.msgs, r.Message)
		h.rec.mu.Unlock()
	}
	return h.Handler.Handle(ctx, r)
}

func (h *warnLog) WithAttrs(as []slog.Attr) slog.Handler {
	return &warnLog{Handler: h.Handler.WithAttrs(as), rec: h.rec}
}

func (h *warnLog) WithGroup(name string) slog.Handler {
	return &warnLog{Handler: h.Handler.WithGroup(name), rec: h.rec}
}

func (r *warnRecs) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.msgs...)
}

// comfyEnv is one ComfyUI-like service, c: unload is [POST /free, stop], and
// /free drops it from 600 MiB to a 50 MiB CUDA context without stopping it.
// Its busy probe (/queue) fails while the container is stopped, as a refused
// connection would.
type comfyEnv struct {
	app   *App
	world *world
	drv   *fakeDriver
	admin *httptest.Server
	proxy *httptest.Server
	warns *warnRecs
	// noFree makes /free fail, so unloads fall through to stop.
	noFree atomic.Bool
}

func newComfyEnv(t *testing.T, idleStop string) *comfyEnv {
	e := &comfyEnv{world: newWorld(1500), warns: &warnRecs{}}
	e.drv = &fakeDriver{w: e.world, name: "c", pid: 200, mib: 600}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if running, _ := e.drv.IsRunning(r.Context()); !running {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		switch r.URL.Path {
		case "/free":
			if e.noFree.Load() {
				http.Error(w, "cannot free", http.StatusInternalServerError)
				return
			}
			e.world.put("c", e.drv.pid, 50)
		case "/queue":
			fmt.Fprint(w, `{"queue_running":[],"queue_pending":[]}`)
		default:
			fmt.Fprint(w, "ok")
		}
	}))
	t.Cleanup(up.Close)
	cfg, err := config.Parse([]byte(fmt.Sprintf(`
gpu: { reserve_mib: 512, sample_hz: 50 }
admin: { listen: "127.0.0.1:1" }
state_file: %q
defaults: { queue_timeout: 10s, idle_stop_after: %s, busy_grace: 0 }
services:
  c:
    listen: "127.0.0.1:2"
    upstream: %q
    lifecycle: { driver: docker, container: c }
    vram_mib: 600
    busy:
      probe: { path: /queue, expr: '(.queue_running + .queue_pending) | length > 0', interval: 5ms }
    unload:
      - { http: { method: POST, path: /free } }
      - stop
`, filepath.Join(t.TempDir(), "state.json"), idleStop, up.URL)))
	if err != nil {
		t.Fatal(err)
	}
	e.drv.Start(context.Background())
	e.drv.starts = 0
	log := slog.New(&warnLog{Handler: slog.NewJSONHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug}), rec: e.warns})
	e.app, err = New(cfg, Deps{
		GPU:            e.world.gpu,
		Attributor:     e.world,
		NewDriver:      func(*config.Service) (lifecycle.Driver, error) { return e.drv, nil },
		Log:            log,
		ReconcileEvery: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.app.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.app.Close)
	e.proxy = httptest.NewServer(e.app.ServiceHandlers()["c"])
	t.Cleanup(e.proxy.Close)
	e.admin = httptest.NewServer(e.app.AdminHandler())
	t.Cleanup(e.admin.Close)
	return e
}

func (e *comfyEnv) state() string { return unitStateMap(e.app.Broker().Status())["c"] }

func (e *comfyEnv) post(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// gpusched-v4a: an http unload leaves the container running with its CUDA
// context. The unit is parked, and stopped after idle_stop_after from its
// last use. gpusched-1e1: the stop logs no warning from the busy probe.
func TestParkedUnitStoppedAfterIdle(t *testing.T) {
	const idle = 600 * time.Millisecond
	e := newComfyEnv(t, "600ms")
	eventually(t, "c idle", func() bool { return e.state() == "idle" })

	lastUse := time.Now()
	if code := e.post(t, e.proxy.URL+"/prompt"); code != 200 {
		t.Fatalf("POST /prompt = %d", code)
	}
	if code := e.post(t, e.admin.URL+"/services/c/unload"); code != 200 {
		t.Fatalf("unload = %d", code)
	}
	if st := e.state(); st != "parked" {
		t.Fatalf("state after /free = %s, want parked", st)
	}
	if _, stops := e.drv.counts(); stops != 0 {
		t.Fatalf("stopped %d times by the http unload", stops)
	}
	// Reconciliation keeps it parked, with its context as its own VRAM.
	time.Sleep(100 * time.Millisecond)
	for _, s := range e.app.Broker().Status().Services {
		if s.Name == "c" && (s.State != "parked" || s.UsedMiB != 50 || s.ReservedMiB != 50) {
			t.Fatalf("status = %+v", s)
		}
	}

	eventually(t, "c stopped", func() bool { _, stops := e.drv.counts(); return stops == 1 && e.state() == "stopped" })
	if d := time.Since(lastUse); d < idle {
		t.Errorf("stopped %s after last use, before idle_stop_after %s", d, idle)
	}
	if running, _ := e.drv.IsRunning(context.Background()); running {
		t.Error("container still running")
	}
	time.Sleep(100 * time.Millisecond)
	if st := e.state(); st != "stopped" {
		t.Errorf("state = %s", st)
	}
	if w := e.warns.all(); len(w) != 0 {
		t.Errorf("warnings logged: %q", w)
	}
}

// A manual unload of a parked unit runs the remaining action (stop), and a
// full unload ([/free, stop] falling through to stop) logs no warning.
func TestManualUnloadOfParkedUnitStops(t *testing.T) {
	e := newComfyEnv(t, "0")
	eventually(t, "c idle", func() bool { return e.state() == "idle" })
	if code := e.post(t, e.admin.URL+"/services/c/unload"); code != 200 {
		t.Fatalf("unload = %d", code)
	}
	if st := e.state(); st != "parked" {
		t.Fatalf("state = %s, want parked", st)
	}
	if code := e.post(t, e.admin.URL+"/services/c/unload"); code != 200 {
		t.Fatalf("second unload = %d", code)
	}
	if _, stops := e.drv.counts(); stops != 1 || e.state() != "stopped" {
		t.Fatalf("stops = %d, state %s", stops, e.state())
	}
	// A job starts it again; it is loaded, not parked.
	if code := e.post(t, e.proxy.URL+"/prompt"); code != 200 {
		t.Fatalf("POST /prompt = %d", code)
	}
	eventually(t, "c idle", func() bool { return e.state() == "idle" })
	if starts, _ := e.drv.counts(); starts != 1 {
		t.Errorf("starts = %d", starts)
	}
	time.Sleep(50 * time.Millisecond)
	if w := e.warns.all(); len(w) != 0 {
		t.Errorf("warnings logged: %q", w)
	}
}

// gpusched-1e1: when /free fails and the unload falls through to stop,
// the busy probe is paused before the stop, so the stopped service's refused
// probes log no warning.
func TestStopLogsNoProbeWarning(t *testing.T) {
	e := newComfyEnv(t, "0")
	e.noFree.Store(true)
	eventually(t, "c idle", func() bool { return e.state() == "idle" })
	time.Sleep(30 * time.Millisecond) // the probe is polling
	if code := e.post(t, e.admin.URL+"/services/c/unload"); code != 200 {
		t.Fatalf("unload = %d", code)
	}
	if _, stops := e.drv.counts(); stops != 1 || e.state() != "stopped" {
		t.Fatalf("stops = %d, state %s", stops, e.state())
	}
	time.Sleep(50 * time.Millisecond)
	if w := e.warns.all(); len(w) != 0 {
		t.Errorf("warnings logged: %q", w)
	}
}
