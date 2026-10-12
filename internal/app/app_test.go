package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gpusched/internal/attrib"
	"gpusched/internal/config"
	"gpusched/internal/gpu"
	"gpusched/internal/lifecycle"
	"gpusched/internal/sched"
)

// world is the fake host: a fake GPU and the processes the fake drivers put
// on it.
type world struct {
	gpu   *gpu.Fake
	mu    sync.Mutex
	procs map[string]gpu.Process // by service
	pids  map[int]string
}

func newWorld(totalMiB int) *world {
	return &world{gpu: gpu.NewFake(totalMiB), procs: map[string]gpu.Process{}, pids: map[int]string{}}
}

func (w *world) put(service string, pid, mib int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if mib == 0 {
		delete(w.procs, service)
	} else {
		w.procs[service] = gpu.Process{PID: pid, Name: service, UsedMiB: mib}
		w.pids[pid] = service
	}
	var ps []gpu.Process
	for _, p := range w.procs {
		ps = append(ps, p)
	}
	w.gpu.Set(0, ps...)
}

// Attribute maps PIDs to services like attrib.Resolver would.
func (w *world) Attribute(_ context.Context, smp gpu.Sample) attrib.Attribution {
	w.mu.Lock()
	defer w.mu.Unlock()
	a := attrib.Attribution{ServiceMiB: map[string]int{}}
	listed := 0
	for _, p := range smp.Processes {
		listed += p.UsedMiB
		if s := w.pids[p.PID]; s != "" {
			a.ServiceMiB[s] += p.UsedMiB
		} else {
			a.UnmappedMiB += p.UsedMiB
		}
	}
	a.UnlistedMiB = max(smp.Memory.UsedMiB-listed, 0)
	a.ForeignMiB = a.UnmappedMiB + a.UnlistedMiB
	return a
}

// fakeDriver puts a process of mib MiB on the fake GPU while running.
type fakeDriver struct {
	w       *world
	name    string
	pid     int
	mib     int
	mu      sync.Mutex
	running bool
	starts  int
	stops   int
}

func (d *fakeDriver) Start(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.running {
		d.starts++
	}
	d.running = true
	d.w.put(d.name, d.pid, d.mib)
	return nil
}

func (d *fakeDriver) Stop(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stops++
	d.running = false
	d.w.put(d.name, d.pid, 0)
	return nil
}

func (d *fakeDriver) IsRunning(context.Context) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.running, nil
}

func (d *fakeDriver) counts() (int, int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.starts, d.stops
}

// upstream answers its name; /slow blocks until release is closed.
func upstream(t *testing.T, name string, release chan struct{}, served *eventLog) *httptest.Server {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			served.add(name + " slow begin")
			<-release
		}
		served.add(name + " " + r.URL.Path)
		fmt.Fprint(w, name)
	}))
	t.Cleanup(s.Close)
	return s
}

type eventLog struct {
	mu sync.Mutex
	ev []string
}

func (l *eventLog) add(s string) { l.mu.Lock(); l.ev = append(l.ev, s); l.mu.Unlock() }
func (l *eventLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.ev...)
}

type env struct {
	app     *App
	world   *world
	drivers map[string]*fakeDriver
	proxies map[string]*httptest.Server
	admin   *httptest.Server
	release chan struct{}
	served  *eventLog
	state   string
}

// newEnv builds two services, a and b, that need 600 MiB each on a GPU with
// 1500 MiB and a 512 MiB reserve: they cannot both be loaded. a starts out
// running.
func newEnv(t *testing.T) *env {
	e := &env{world: newWorld(1500), drivers: map[string]*fakeDriver{}, proxies: map[string]*httptest.Server{},
		release: make(chan struct{}), served: &eventLog{}}
	e.state = filepath.Join(t.TempDir(), "state.json")
	ua := upstream(t, "a", e.release, e.served)
	ub := upstream(t, "b", e.release, e.served)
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
  b:
    listen: "127.0.0.1:3"
    upstream: %q
    lifecycle: { driver: docker, container: b }
    vram_mib: 600
`, e.state, ua.URL, ub.URL)))
	if err != nil {
		t.Fatal(err)
	}
	for i, n := range []string{"a", "b"} {
		e.drivers[n] = &fakeDriver{w: e.world, name: n, pid: 100 + i, mib: 600}
	}
	e.drivers["a"].Start(context.Background())
	e.drivers["a"].starts = 0

	log := slog.New(slog.NewJSONHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	e.app, err = New(cfg, Deps{
		GPU:            e.world.gpu,
		Attributor:     e.world,
		NewDriver:      func(s *config.Service) (lifecycle.Driver, error) { return e.drivers[s.Name], nil },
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
	for name, h := range e.app.ServiceHandlers() {
		s := httptest.NewServer(h)
		t.Cleanup(s.Close)
		e.proxies[name] = s
	}
	e.admin = httptest.NewServer(e.app.AdminHandler())
	t.Cleanup(e.admin.Close)
	return e
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

func (e *env) get(t *testing.T, service, path string) (int, string) {
	t.Helper()
	resp, err := http.Get(e.proxies[service].URL + path)
	if err != nil {
		t.Errorf("GET %s%s: %v", service, path, err)
		return 0, ""
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (e *env) post(t *testing.T, path string) int {
	t.Helper()
	resp, err := http.Post(e.admin.URL+path, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (e *env) states() map[string]string { return unitStateMap(e.app.Broker().Status()) }

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestEvictIdleThenWaitForBusy(t *testing.T) {
	e := newEnv(t)
	if st := e.states(); st["a"] != "idle" || st["b"] != "stopped" {
		t.Fatalf("after startup reconciliation: %v", st)
	}

	// 1. b while a is idle and loaded: a is evicted, b started and served.
	if code, body := e.get(t, "b", "/fast"); code != 200 || body != "b" {
		t.Fatalf("b = %d %q", code, body)
	}
	if _, stops := e.drivers["a"].counts(); stops != 1 {
		t.Errorf("a stopped %d times, want 1", stops)
	}
	if starts, _ := e.drivers["b"].counts(); starts != 1 {
		t.Errorf("b started %d times, want 1", starts)
	}
	// b may be admitted on the sample that shows a's VRAM gone, just before
	// a's unload reports done.
	eventually(t, "a stopped, b idle", func() bool { st := e.states(); return st["a"] == "stopped" && st["b"] == "idle" })

	// 2. a while b is busy: a waits until b's job ends.
	slow := make(chan int, 1)
	go func() { code, _ := e.get(t, "b", "/slow"); slow <- code }()
	eventually(t, "b busy", func() bool { return e.states()["b"] == "busy" })

	if code := e.post(t, "/services/b/unload"); code != http.StatusConflict {
		t.Errorf("unload of busy b = %d, want 409", code)
	}

	fast := make(chan int, 1)
	go func() { code, _ := e.get(t, "a", "/fast"); fast <- code }()
	eventually(t, "a queued", func() bool { return len(e.app.Broker().Status().Queue) == 1 })
	select {
	case code := <-fast:
		t.Fatalf("a answered %d while b was busy", code)
	case <-time.After(100 * time.Millisecond):
	}
	if _, stops := e.drivers["b"].counts(); stops != 0 {
		t.Fatalf("busy b was stopped")
	}

	close(e.release)
	if code := <-slow; code != 200 {
		t.Errorf("b slow = %d", code)
	}
	select {
	case code := <-fast:
		if code != 200 {
			t.Errorf("a = %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a never admitted")
	}
	ev := e.served.all()
	if len(ev) < 2 || ev[len(ev)-2] != "b /slow" || ev[len(ev)-1] != "a /fast" {
		t.Errorf("upstream order = %v, want b's job to end before a is served", ev)
	}
	if _, stops := e.drivers["b"].counts(); stops != 1 {
		t.Errorf("b stopped %d times, want 1", stops)
	}

	// Metrics and status.
	resp, err := http.Get(e.admin.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	m, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, want := range []string{
		`gpusched_admissions_total{service="a"} 1`,
		`gpusched_admissions_total{service="b"} 2`,
		`gpusched_evictions_total{reason="evict",service="a"} 1`,
		`gpusched_evictions_total{reason="evict",service="b"} 1`,
		`gpusched_cold_starts_total{service="a"} 1`,
		`gpusched_cold_starts_total{service="b"} 1`,
		`gpusched_queue_length{service="a"} 0`,
		`gpusched_vram_used_mib{service="a"} `,
		`gpusched_gpu_mib{kind="total"} 1500`,
		`gpusched_queue_wait_seconds_count{service="a"} 1`,
	} {
		if !strings.Contains(string(m), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}

	// Manual unload and start through the admin API.
	eventually(t, "a idle", func() bool { return e.states()["a"] == "idle" })
	eventually(t, "b stopped", func() bool { return e.states()["b"] == "stopped" })
	if code := e.post(t, "/services/a/unload"); code != 200 {
		t.Errorf("unload a = %d", code)
	}
	if code := e.post(t, "/services/b/start"); code != 200 {
		t.Errorf("start b = %d", code)
	}
	if st := e.states(); st["a"] != "stopped" || st["b"] != "idle" {
		t.Errorf("after manual unload and start: %v", st)
	}
	if code := e.post(t, "/services/nope/unload"); code != 404 {
		t.Errorf("unload unknown = %d", code)
	}

	// Footprint learning saw b's jobs and saves on Close.
	e.app.Close()
	b, err := os.ReadFile(e.state)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"b"`) || !strings.Contains(string(b), "600") {
		t.Errorf("state file = %s", b)
	}
}

func TestReconcileFollowsOutsideStartsAndStops(t *testing.T) {
	e := newEnv(t)
	e.drivers["a"].Stop(context.Background())
	eventually(t, "a stopped", func() bool { return e.states()["a"] == "stopped" })
	e.drivers["b"].Start(context.Background())
	eventually(t, "b idle", func() bool { return e.states()["b"] == "idle" })
	eventually(t, "b's VRAM seen", func() bool {
		for _, s := range e.app.Broker().Status().Services {
			if s.Name == "b" {
				return s.UsedMiB == 600
			}
		}
		return false
	})
}

func TestReleasedBelow(t *testing.T) {
	for _, tc := range []struct{ before, want int }{{0, 0}, {600, 150}, {20000, 1024}} {
		if got := releasedBelow(tc.before); got != tc.want {
			t.Errorf("releasedBelow(%d) = %d, want %d", tc.before, got, tc.want)
		}
	}
}

var _ sched.VRAMView = (*view)(nil)
