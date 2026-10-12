package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/lifecycle"
	"gpusched/internal/models"
	"gpusched/internal/sched"
)

// fakeOllamaAPI serves /api/ps (qwen3:14b loaded, size_vram 13708 MiB as on
// mlbox), /api/tags (qwen3:14b and phi4 installed) and /api/generate (404 for
// a model that is not installed).
func fakeOllamaAPI(t *testing.T, psCalls *atomic.Int32) *httptest.Server {
	tags := map[string]int64{"qwen3:14b": 9276198565, "phi4:latest": 6750 << 20}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/ps":
			psCalls.Add(1)
			fmt.Fprintf(w, `{"models":[{"name":"qwen3:14b","model":"qwen3:14b","size":%d,"size_vram":%d}]}`, int64(13708)<<20, int64(13708)<<20)
		case "/api/tags":
			var ms []string
			for n, b := range tags {
				ms = append(ms, fmt.Sprintf(`{"name":%q,"model":%q,"size":%d}`, n, n, b))
			}
			fmt.Fprintf(w, `{"models":[%s]}`, strings.Join(ms, ","))
		case "/api/generate":
			var req struct {
				Model string `json:"model"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			name := req.Model
			if !strings.Contains(name, ":") {
				name += ":latest"
			}
			if _, ok := tags[name]; !ok {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprintf(w, `{"error":"model '%s' not found"}`, req.Model)
				return
			}
			fmt.Fprintf(w, `{"model":%q,"done":true}`, req.Model)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

// The Ollama server, mapped to its service by the attribution hint
// (gpusched-nqb), holds qwen3:14b plus 446 MiB of its own. The model's
// size_vram becomes its learned peak (gpusched-wxt), the overhead stays on the
// service unit instead of foreign, a never-loaded model starts from its
// /api/tags estimate, and a misspelled model gets no unit and evicts nothing
// (gpusched-741).
func TestOllamaWiring(t *testing.T) {
	w := newWorld(24564)
	var psCalls atomic.Int32
	up := fakeOllamaAPI(t, &psCalls)
	ua := upstream(t, "a", make(chan struct{}), &eventLog{})
	cfg, err := config.Parse([]byte(fmt.Sprintf(`
gpu: { reserve_mib: 512, sample_hz: 50 }
admin: { listen: "127.0.0.1:1" }
state_file: %q
defaults: { queue_timeout: 10s, idle_stop_after: 0, busy_grace: 0 }
services:
  a:
    listen: "127.0.0.1:2"
    upstream: %q
    lifecycle: { driver: docker, container: a }
    vram_mib: 600
  ollama:
    listen: "127.0.0.1:3"
    upstream: %q
    lifecycle: { driver: none, container: ollama-ollama-1 }
    passthrough: [{ method: GET }]
    models:
      key: json:.model
      unload: { http: { method: POST, path: /api/generate, body: '{"model":"{{.Model}}","keep_alive":0}' } }
      loaded: { probe: { path: /api/ps, expr: '[.models[].name]' } }
      tags: /api/tags
`, filepath.Join(t.TempDir(), "state.json"), ua.URL, up.URL)))
	if err != nil {
		t.Fatal(err)
	}
	da := &fakeDriver{w: w, name: "a", pid: 100, mib: 600}
	da.Start(context.Background())
	w.put("ollama", 300, 13708+446) // the world maps pid 300 to ollama, as the hint does

	a, err := New(cfg, Deps{
		GPU:        w.gpu,
		Attributor: w,
		NewDriver: func(s *config.Service) (lifecycle.Driver, error) {
			if s.Name == "a" {
				return da, nil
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

	unit := func(name string) (sched.ServiceStatus, bool) {
		for _, s := range a.Broker().Status().Services {
			if s.Name == name {
				return s, true
			}
		}
		return sched.ServiceStatus{}, false
	}
	eventually(t, "qwen3:14b seeded from size_vram", func() bool {
		s, _ := unit("ollama/qwen3:14b")
		return s.LearnedMiB == 13708 && s.UsedMiB == 13708 && s.State == "idle"
	})
	if s, _ := unit("ollama"); s.UsedMiB != 446 {
		t.Errorf("ollama service unit holds %d MiB, want the server's 446 overhead", s.UsedMiB)
	}
	if f := a.Broker().Status().GPU.ForeignMiB; f != 0 {
		t.Errorf("foreign %d MiB, want 0", f)
	}

	post := func(model string) (int, string) {
		resp, err := http.Post(p.URL+"/api/generate", "application/json", strings.NewReader(`{"model":"`+model+`","prompt":"hi"}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode, resp.Status
	}

	if code, st := post("qwen3:14bb"); code != http.StatusNotFound {
		t.Fatalf("typo: %s", st)
	}
	if _, ok := unit("ollama/qwen3:14bb"); ok {
		t.Error("typo got a unit")
	}

	// phi4 (file 6750 MiB -> estimate 9124) fits beside qwen3:14b and a. Its
	// start and the end of its request make the tracker probe /api/ps at once,
	// not 5 s later (gpusched-3ab).
	before, sent := psCalls.Load(), time.Now()
	if code, st := post("phi4"); code != http.StatusOK {
		t.Fatalf("phi4: %s", st)
	}
	if s, _ := unit("ollama/phi4"); s.LearnedMiB != models.EstimateMiB(6750<<20) {
		t.Errorf("phi4 learned %d, want estimate %d", s.LearnedMiB, models.EstimateMiB(6750<<20))
	}
	eventually(t, "a prompt /api/ps probe", func() bool { return psCalls.Load() > before })
	if d := time.Since(sent); d > 2*time.Second {
		t.Errorf("first /api/ps probe after the request took %v (interval 5s)", d)
	}
	if _, stops := da.counts(); stops != 0 {
		t.Errorf("a was stopped %d times; nothing needed evicting", stops)
	}
}
