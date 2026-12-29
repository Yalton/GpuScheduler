package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/lifecycle"
	"gpusched/internal/sched"
)

// lazyDriver is a container that holds no VRAM until its model is loaded.
type lazyDriver struct{ *fakeDriver }

func (d lazyDriver) Start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.running {
		d.starts++
	}
	d.running = true
	return nil
}

// The reported fault, end to end (gpusched-4sk): asr is kept loaded beside an
// Ollama server on a GPU too small for asr and the model big together.
//  1. asr is loaded and warmed with no request.
//  2. /api/show for big loads nothing, so asr stays.
//  3. A real job for big evicts asr.
//  4. Once big is gone, asr comes back by itself.
func TestKeepLoadedEndToEnd(t *testing.T) {
	const asrMiB, bigMiB = 600, 1200
	w := newWorld(2000)
	var mu sync.Mutex
	bigLoaded := false
	var shows, warms atomic.Int32
	setBig := func(on bool) {
		mu.Lock()
		bigLoaded = on
		mu.Unlock()
		w.put("ollama", 300, map[bool]int{true: bigMiB}[on])
	}
	ollama := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/api/ps":
			mu.Lock()
			defer mu.Unlock()
			if bigLoaded {
				fmt.Fprintf(rw, `{"models":[{"name":"big:30b","model":"big:30b","size_vram":%d}]}`, bigMiB<<20)
				return
			}
			io.WriteString(rw, `{"models":[]}`)
		case "/api/show":
			shows.Add(1)
			io.WriteString(rw, `{}`)
		case "/api/generate":
			setBig(!strings.Contains(string(body), `"keep_alive":0`))
			io.WriteString(rw, `{"done":true}`)
		}
	}))
	t.Cleanup(ollama.Close)
	asr := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/load" {
			warms.Add(1)
			w.put("asr", 100, asrMiB)
		}
	}))
	t.Cleanup(asr.Close)

	cfg, err := config.Parse([]byte(fmt.Sprintf(`
gpu: { reserve_mib: 512, sample_hz: 50 }
admin: { listen: "127.0.0.1:1" }
state_file: %q
defaults: { idle_stop_after: 0, busy_grace: 0 }
services:
  asr:
    listen: "127.0.0.1:2"
    upstream: %q
    lifecycle: { driver: docker, container: asr }
    vram_mib: 700
    keep_loaded: { settle: 100ms, vram_mib: 600, warm: { http: { path: /load } } }
  ollama:
    listen: "127.0.0.1:3"
    upstream: %q
    lifecycle: { driver: none, container: ollama }
    passthrough: [{ method: GET }, { method: POST, path: /api/show }]
    models:
      key: json:.model
      unload: { http: { method: POST, path: /api/generate, body: '{"model":"{{.Model}}","keep_alive":0}' } }
      loaded: { probe: { path: /api/ps, expr: '[.models[].name]', interval: 50ms } }
      vram_mib: { "big:30b": 1200 }
`, filepath.Join(t.TempDir(), "state.json"), asr.URL, ollama.URL)))
	if err != nil {
		t.Fatal(err)
	}
	drv := lazyDriver{&fakeDriver{w: w, name: "asr", pid: 100, mib: asrMiB}}
	w.put("ollama", 300, 0)
	w.mu.Lock()
	w.pids[300] = "ollama"
	w.mu.Unlock()
	a, err := New(cfg, Deps{
		GPU: w.gpu, Attributor: w,
		NewDriver: func(s *config.Service) (lifecycle.Driver, error) {
			if s.Name == "asr" {
				return drv, nil
			}
			return lifecycle.New(s)
		},
		Log:            slog.New(slog.NewJSONHandler(testWriter{t}, nil)),
		ReconcileEvery: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	p := httptest.NewServer(a.ServiceHandlers()["ollama"])
	t.Cleanup(p.Close)
	state := func(unit string) string { return unitStateMap(a.Broker().Status())[unit] }
	loaded := func() bool {
		for _, s := range a.Broker().Status().Services {
			if s.Name == "asr" {
				return s.State == "idle" && s.UsedMiB == asrMiB
			}
		}
		return false
	}
	post := func(path string) {
		t.Helper()
		resp, err := http.Post(p.URL+path, "application/json", strings.NewReader(`{"model":"big:30b"}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}

	eventually(t, "asr loaded at start", loaded)
	for range 5 {
		post("/api/show")
	}
	time.Sleep(200 * time.Millisecond)
	if _, stops := drv.counts(); stops != 0 || !loaded() || shows.Load() != 5 {
		t.Fatalf("after /api/show: %d stops, asr %s, %d shows served", stops, state("asr"), shows.Load())
	}
	post("/api/generate")
	if _, stops := drv.counts(); stops != 1 {
		t.Fatalf("a real job evicted asr %d times, want 1", stops)
	}
	time.Sleep(300 * time.Millisecond)
	if s := state("asr"); s != "stopped" {
		t.Fatalf("asr %s while big holds the GPU", s)
	}
	setBig(false) // Ollama's keep_alive ran out
	eventually(t, "asr back without a request", loaded)
	if n := warms.Load(); n != 2 {
		t.Errorf("warmed %d times, want 2", n)
	}
	if !slices.ContainsFunc(a.Broker().Status().Services, func(s sched.ServiceStatus) bool { return s.Name == "asr" && s.KeepLoaded }) {
		t.Error("status does not mark asr keep_loaded")
	}
}
