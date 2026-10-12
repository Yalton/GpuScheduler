package models

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/proxy"
	"gpusched/internal/sched"
)

// fakeOllama serves the Ollama endpoints gpusched sees. A request for a model
// loads it (size from sizes, MiB); /api/generate with keep_alive 0 unloads it.
type fakeOllama struct {
	t     *testing.T
	mu    sync.Mutex
	sizes map[string]int  // MiB by model
	load  map[string]bool // loaded models
	seen  []string        // "path model body-intact"
	unl   []string        // models unloaded
}

func newFakeOllama(t *testing.T, sizes map[string]int, loaded ...string) (*fakeOllama, *httptest.Server) {
	f := &fakeOllama{t: t, sizes: sizes, load: map[string]bool{}}
	for _, m := range loaded {
		f.load[m] = true
	}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeOllama) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/api/ps" {
		type m struct {
			Name     string `json:"name"`
			Model    string `json:"model"`
			Size     int64  `json:"size"`
			SizeVRAM int64  `json:"size_vram"`
		}
		out := struct {
			Models []m `json:"models"`
		}{Models: []m{}}
		for _, n := range sortedKeys(f.load) {
			b := int64(f.sizes[n]) << 20
			out.Models = append(out.Models, m{Name: n, Model: n, Size: b, SizeVRAM: b})
		}
		_ = json.NewEncoder(w).Encode(out)
		return
	}
	var req struct {
		Model     string          `json:"model"`
		KeepAlive json.RawMessage `json:"keep_alive"`
		Pad       string          `json:"pad"`
	}
	b, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(b, &req); err != nil || req.Model == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	name := req.Model
	if !strings.Contains(name[strings.LastIndex(name, "/")+1:], ":") {
		name += ":latest"
	}
	switch r.URL.Path {
	case "/api/generate", "/api/chat", "/api/embed", "/v1/chat/completions":
	default:
		http.NotFound(w, r)
		return
	}
	if r.URL.Path == "/api/generate" && string(req.KeepAlive) == "0" {
		delete(f.load, name)
		f.unl = append(f.unl, req.Model)
		fmt.Fprint(w, `{"done":true,"done_reason":"unload"}`)
		return
	}
	f.load[name] = true
	f.seen = append(f.seen, fmt.Sprintf("%s %s %d", r.URL.Path, req.Model, len(req.Pad)))
	fmt.Fprintf(w, `{"model":%q,"done":true}`, req.Model)
}

func (f *fakeOllama) totalMiB() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for m := range f.load {
		n += f.sizes[m]
	}
	return n
}

func (f *fakeOllama) state() (loaded, seen, unloaded []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return sortedKeys(f.load), slices.Clone(f.seen), slices.Clone(f.unl)
}

func sortedKeys(m map[string]bool) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func ollamaConfig(t *testing.T, upstream string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
gpu: { reserve_mib: 512 }
services:
  ollama:
    listen: ":11434"
    upstream: "` + upstream + `"
    lifecycle: { driver: none }
    queue_timeout: 10s
    busy: { grace: 0s }
    models:
      key: json:.model
      unload: { http: { method: POST, path: /api/generate, body: '{"model":"{{.Model}}","keep_alive":0}' } }
      loaded: { probe: { path: /api/ps, expr: '[.models[].name]' } }
      vram_mib: { "qwen3:14b": 14400, "gemma3:27b": 17000, "mxbai-embed-large": 1100 }
`))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// view is the VRAMView bead .8 builds: NVML (here: the fake's live total, all
// foreign because driver none is not attributed) merged with Attribute.
type view struct {
	total int
	fake  *fakeOllama
	tr    *Tracker
}

func (v *view) Snapshot() sched.VRAMSnapshot {
	return v.tr.Attribute(sched.VRAMSnapshot{TotalMiB: v.total, ForeignMiB: v.fake.totalMiB(), UsedMiB: map[string]int{}})
}

type rig struct {
	fake  *fakeOllama
	tr    *Tracker
	b     *sched.Broker
	proxy *httptest.Server
}

func newRig(t *testing.T, totalMiB int, loaded ...string) *rig {
	t.Helper()
	sizes := map[string]int{"qwen3:14b": 14400, "gemma3:27b": 17000, "mxbai-embed-large:latest": 1100, "phi4:latest": 9000}
	fake, up := newFakeOllama(t, sizes, loaded...)
	cfg := ollamaConfig(t, up.URL)
	svc := cfg.Services["ollama"]
	tr, err := New(svc, Options{ReleasePoll: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	controls := tr.Controls()
	controls["ollama"] = noopControl{} // the server unit; bead .8 gives it the driver-none control
	b := sched.NewBroker(sched.Options{
		ReserveMiB: cfg.GPU.ReserveMiB,
		Units:      sched.UnitsFromConfig(cfg),
		View:       &view{total: totalMiB, fake: fake, tr: tr},
		Controls:   controls,
	})
	t.Cleanup(b.Close)
	tr.Attach(b)
	if _, err := tr.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	p := httptest.NewServer(proxy.New(svc, b, slog.New(slog.DiscardHandler), proxy.WithModels(tr)))
	t.Cleanup(p.Close)
	return &rig{fake: fake, tr: tr, b: b, proxy: p}
}

func (r *rig) post(t *testing.T, path, body string) (int, string) {
	t.Helper()
	resp, err := http.Post(r.proxy.URL+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (r *rig) states() map[string]string {
	out := map[string]string{}
	for _, s := range r.b.Status().Services {
		out[s.Name] = s.State
	}
	return out
}

func TestExtractor(t *testing.T) {
	ex, err := NewExtractor("json:.model")
	if err != nil {
		t.Fatal(err)
	}
	big := `{"model":"qwen3:14b","pad":"` + strings.Repeat("x", MaxBodyBytes) + `"}`
	for _, tc := range []struct{ name, body, want string }{
		{"json", `{"model":"qwen3:14b","messages":[]}`, "qwen3:14b"},
		{"not json", `model=qwen3`, ""},
		{"no model", `{"prompt":"hi"}`, ""},
		{"model not a string", `{"model":7}`, ""},
		{"too large", big, ""},
	} {
		r := httptest.NewRequest("POST", "/api/generate", strings.NewReader(tc.body))
		if got := ex.Model(r); got != tc.want {
			t.Errorf("%s: model %q, want %q", tc.name, got, tc.want)
		}
		b, _ := io.ReadAll(r.Body)
		if string(b) != tc.body {
			t.Errorf("%s: body not restored (%d bytes, want %d)", tc.name, len(b), len(tc.body))
		}
	}
	if got := ex.Model(httptest.NewRequest("GET", "/api/tags", nil)); got != "" {
		t.Errorf("GET: model %q", got)
	}
	nested, _ := NewExtractor("json:.options.model")
	if got := nested.FromJSON([]byte(`{"options":{"model":"m"}}`)); got != "m" {
		t.Errorf("nested key: %q", got)
	}
	if _, err := NewExtractor(".model"); err == nil {
		t.Error("key without json: accepted")
	}
}

func TestUnitsFromConfigHasModelUnits(t *testing.T) {
	cfg := ollamaConfig(t, "http://127.0.0.1:1")
	var names []string
	for _, u := range sched.UnitsFromConfig(cfg) {
		names = append(names, u.Name)
		if u.Name == "ollama" && (!u.Pin || u.VRAMMiB != 1) {
			t.Errorf("service unit %+v: want pinned with a nominal peak", u)
		}
		if u.Name == "ollama/qwen3:14b" && (u.VRAMMiB != 14400 || u.Pin || u.Listen != ":11434") {
			t.Errorf("model unit %+v", u)
		}
	}
	want := []string{"ollama", "ollama/gemma3:27b", "ollama/mxbai-embed-large", "ollama/qwen3:14b"}
	if !slices.Equal(names, want) {
		t.Fatalf("units = %v, want %v", names, want)
	}
}

// Every endpoint routes to its model unit, the body reaches Ollama intact,
// and models are reconciled from /api/ps with their size_vram.
func TestEndpointsAndReconcile(t *testing.T) {
	r := newRig(t, 48000, "mxbai-embed-large:latest") // loaded by a client that skips gpusched
	if st := r.states(); st["ollama/mxbai-embed-large"] != "idle" {
		t.Fatalf("after first poll: %v (the :latest spelling must map to the config unit)", st)
	}
	pad := strings.Repeat("y", 1<<20)
	for _, tc := range []struct{ path, model string }{
		{"/api/generate", "qwen3:14b"},
		{"/api/chat", "qwen3:14b"},
		{"/api/embed", "mxbai-embed-large"},
		{"/v1/chat/completions", "phi4"}, // not in vram_mib: first seen here
	} {
		if tc.model == "phi4" {
			if l, err := r.tr.Poll(context.Background()); err != nil || fmt.Sprint(l.Models) != "map[mxbai-embed-large:1100 qwen3:14b:14400]" {
				t.Fatalf("before phi4: loaded %v %v", l.Models, err)
			}
		}
		code, body := r.post(t, tc.path, fmt.Sprintf(`{"model":%q,"pad":%q}`, tc.model, pad))
		if code != http.StatusOK || !strings.Contains(body, tc.model) {
			t.Fatalf("%s: %d %s", tc.path, code, body)
		}
	}
	// Model-less requests go to the service unit and do not wait for the GPU.
	if resp, err := http.Get(r.proxy.URL + "/api/ps"); err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /api/ps through the proxy: %v %v", resp, err)
	}

	_, seen, _ := r.fake.state()
	want := []string{
		fmt.Sprintf("/api/generate qwen3:14b %d", len(pad)),
		fmt.Sprintf("/api/chat qwen3:14b %d", len(pad)),
		fmt.Sprintf("/api/embed mxbai-embed-large %d", len(pad)),
		fmt.Sprintf("/v1/chat/completions phi4 %d", len(pad)),
	}
	if !slices.Equal(seen, want) {
		t.Fatalf("upstream saw %v, want %v", seen, want)
	}

	// phi4 was first seen in a request and has no vram_mib: its peak is
	// unknown, so it ran alone (design section 6) and the idle models were
	// evicted through UnloadModel.
	loaded, _, unloaded := r.fake.state()
	if !slices.Equal(loaded, []string{"phi4:latest"}) || !slices.Equal(unloaded, []string{"mxbai-embed-large", "qwen3:14b"}) &&
		!slices.Equal(unloaded, []string{"qwen3:14b", "mxbai-embed-large"}) {
		t.Fatalf("loaded %v, unloaded %v", loaded, unloaded)
	}
	l, err := r.tr.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(l.Models) != "map[phi4:9000]" {
		t.Fatalf("loaded = %v", l.Models)
	}
	st := r.b.Status()
	used := map[string]int{}
	for _, s := range st.Services {
		used[s.Name] = s.UsedMiB
	}
	if used["ollama/phi4"] != 9000 || used["ollama/qwen3:14b"] != 0 {
		t.Errorf("used = %v", used)
	}
	if st.GPU.ForeignMiB != 0 {
		t.Errorf("foreign = %d MiB: model VRAM counted twice", st.GPU.ForeignMiB)
	}

	// Ollama drops a model on its own (keep_alive expired): reconciled stopped.
	r.fake.mu.Lock()
	delete(r.fake.load, "phi4:latest")
	r.fake.mu.Unlock()
	r.tr.opt.StartGrace = time.Nanosecond
	if _, err := r.tr.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := r.states()["ollama/phi4"]; s != "stopped" {
		t.Errorf("phi4 after it left /api/ps: %s", s)
	}
}

// qwen3:14b is loaded; a request for gemma3:27b does not fit beside it, so the
// scheduler evicts qwen3:14b through UnloadModel (keep_alive 0) and then
// admits gemma3:27b.
func TestEvictsLoadedModelThroughUnloadModel(t *testing.T) {
	r := newRig(t, 24000, "qwen3:14b")
	if st := r.states(); st["ollama/qwen3:14b"] != "idle" {
		t.Fatalf("states %v", st)
	}
	code, body := r.post(t, "/api/generate", `{"model":"gemma3:27b","prompt":"hi"}`)
	if code != http.StatusOK {
		t.Fatalf("gemma3:27b: %d %s", code, body)
	}
	loaded, _, unloaded := r.fake.state()
	if !slices.Equal(unloaded, []string{"qwen3:14b"}) {
		t.Errorf("unloaded %v, want [qwen3:14b]", unloaded)
	}
	if !slices.Equal(loaded, []string{"gemma3:27b"}) {
		t.Errorf("loaded %v, want [gemma3:27b]", loaded)
	}
	if s := r.states()["ollama/qwen3:14b"]; s != "stopped" {
		t.Errorf("qwen3:14b state %s after eviction", s)
	}
}

func TestAttribute(t *testing.T) {
	tr := &Tracker{svc: &config.Service{Name: "ollama"}, loaded: Loaded{Models: map[string]int{"a": 1000, "b": 500}}}
	// Server mapped to the service unit by attribution (1700 = models + 200 overhead).
	got := tr.Attribute(sched.VRAMSnapshot{TotalMiB: 24000, ForeignMiB: 300, UsedMiB: map[string]int{"ollama": 1700}})
	if got.UsedMiB["ollama"] != 200 || got.ForeignMiB != 300 || got.UsedMiB["ollama/a"] != 1000 || got.UsedMiB["ollama/b"] != 500 {
		t.Errorf("mapped server: %+v", got)
	}
	// Server unmapped (driver none today): its VRAM is in foreign.
	in := sched.VRAMSnapshot{TotalMiB: 24000, ForeignMiB: 2000, UsedMiB: map[string]int{}}
	got = tr.Attribute(in)
	if got.UsedMiB["ollama"] != 0 || got.ForeignMiB != 500 || len(in.UsedMiB) != 0 {
		t.Errorf("unmapped server: %+v (input %+v)", got, in)
	}
	// Never below zero.
	if got = tr.Attribute(sched.VRAMSnapshot{ForeignMiB: 100, UsedMiB: map[string]int{}}); got.ForeignMiB != 0 {
		t.Errorf("clamp: %+v", got)
	}
}

func TestMaxUnitsFallsBackToService(t *testing.T) {
	_, up := newFakeOllama(t, map[string]int{})
	svc := ollamaConfig(t, up.URL).Services["ollama"]
	tr, _ := New(svc, Options{MaxUnits: 1})
	var added []string
	tr.Attach(unitsFunc(func(u sched.UnitConfig) { added = append(added, u.Name) }))
	for _, m := range []string{"a:1", "b:1", "a:1"} {
		tr.ensure(m)
	}
	if !slices.Equal(added, []string{"ollama/a:1"}) {
		t.Errorf("added %v", added)
	}
}

type unitsFunc func(sched.UnitConfig)

func (f unitsFunc) AddUnit(u sched.UnitConfig, _ sched.Control) bool { f(u); return true }
func (unitsFunc) SetRunning(string, bool)                            {}

type noopControl struct{}

func (noopControl) Start(context.Context) error     { return nil }
func (noopControl) WaitReady(context.Context) error { return nil }
func (noopControl) Unload(context.Context) error    { return nil }
