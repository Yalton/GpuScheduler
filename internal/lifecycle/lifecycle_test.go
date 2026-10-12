package lifecycle

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
)

type call struct {
	name string
	args []string
}

type fakeRunner struct {
	mu    sync.Mutex
	calls []call
	out   []byte
	err   error
}

func (f *fakeRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{name, args})
	return f.out, f.err
}

func svcWith(l config.Lifecycle) *config.Service {
	return &config.Service{Name: "t", Lifecycle: l, StartTimeout: &config.Duration{Duration: 2 * time.Second}}
}

func TestRunnerDrivers(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		l       config.Lifecycle
		start   call
		stop    call
		runOut  string
		wantRun bool
		runCall *call
	}{
		{"compose", config.Lifecycle{Driver: "compose", File: "/c.yml", Service: "web"},
			call{"docker", []string{"compose", "-f", "/c.yml", "up", "-d", "web"}},
			call{"docker", []string{"compose", "-f", "/c.yml", "stop", "web"}},
			"abc123\n", true, &call{"docker", []string{"compose", "-f", "/c.yml", "ps", "-q", "--status", "running", "web"}}},
		{"systemd", config.Lifecycle{Driver: "systemd", Unit: "foo.service"},
			call{"systemctl", []string{"start", "foo.service"}},
			call{"systemctl", []string{"stop", "foo.service"}},
			"active\n", true, &call{"systemctl", []string{"is-active", "foo.service"}}},
		{"systemd-user", config.Lifecycle{Driver: "systemd", Unit: "foo.service", User: true},
			call{"systemctl", []string{"--user", "start", "foo.service"}},
			call{"systemctl", []string{"--user", "stop", "foo.service"}},
			"inactive\n", false, &call{"systemctl", []string{"--user", "is-active", "foo.service"}}},
		{"command", config.Lifecycle{Driver: "command", Start: "run a", Stop: "kill a"},
			call{"sh", []string{"-c", "run a"}}, call{"sh", []string{"-c", "kill a"}}, "", false, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fr := &fakeRunner{}
			d, err := New(svcWith(c.l), WithRunner(fr))
			if err != nil {
				t.Fatal(err)
			}
			if err := d.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if err := d.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(fr.calls, []call{c.start, c.stop}) {
				t.Fatalf("calls = %v", fr.calls)
			}
			if c.runCall != nil {
				fr.out = []byte(c.runOut)
				if c.name == "systemd-user" {
					fr.err = errors.New("exit status 3")
				}
				got, err := d.IsRunning(ctx)
				if err != nil || got != c.wantRun {
					t.Fatalf("IsRunning = %v, %v", got, err)
				}
				if last := fr.calls[len(fr.calls)-1]; !reflect.DeepEqual(last, *c.runCall) {
					t.Fatalf("status call = %v", last)
				}
			}
			fr.err = errors.New("boom")
			if d.Start(ctx) == nil || d.Stop(ctx) == nil {
				t.Fatal("want errors from failing runner")
			}
		})
	}
}

func TestCommandIsRunningTracksState(t *testing.T) {
	ctx := context.Background()
	d, _ := New(svcWith(config.Lifecycle{Driver: "command", Start: "a", Stop: "b"}), WithRunner(&fakeRunner{}))
	if r, _ := d.IsRunning(ctx); r {
		t.Fatal("running before start")
	}
	d.Start(ctx)
	if r, _ := d.IsRunning(ctx); !r {
		t.Fatal("not running after start")
	}
	d.Stop(ctx)
	if r, _ := d.IsRunning(ctx); r {
		t.Fatal("running after stop")
	}
}

func TestNone(t *testing.T) {
	d, err := New(svcWith(config.Lifecycle{Driver: "none"}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if d.Start(ctx) != nil {
		t.Fatal("Start should be a no-op")
	}
	if !errors.Is(d.Stop(ctx), ErrNoStop) {
		t.Fatal("Stop should fail")
	}
	if r, err := d.IsRunning(ctx); !r || err != nil {
		t.Fatal("IsRunning should be true")
	}
	if _, err := New(svcWith(config.Lifecycle{Driver: "bogus"})); err == nil {
		t.Fatal("want error for unknown driver")
	}
}

// fakeDocker serves the Engine API on a unix socket.
func fakeDocker(t *testing.T, running *bool, log *[]string) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "docker.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	mux := http.NewServeMux()
	mux.HandleFunc("/containers/{name}/{verb}", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		*log = append(*log, r.Method+" "+r.URL.Path)
		if r.PathValue("name") == "missing" {
			w.WriteHeader(404)
			io.WriteString(w, `{"message":"no such container"}`)
			return
		}
		switch r.PathValue("verb") {
		case "start":
			if *running {
				w.WriteHeader(304)
				return
			}
			*running = true
			w.WriteHeader(204)
		case "stop":
			*running = false
			w.WriteHeader(204)
		case "json":
			if *running {
				io.WriteString(w, `{"State":{"Running":true}}`)
			} else {
				io.WriteString(w, `{"State":{"Running":false}}`)
			}
		}
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })
	return sock
}

func TestDocker(t *testing.T) {
	var running bool
	var log []string
	sock := fakeDocker(t, &running, &log)
	ctx := context.Background()
	d, _ := New(svcWith(config.Lifecycle{Driver: "docker", Container: "whisper"}), WithDockerSocket(sock))
	if r, err := d.IsRunning(ctx); r || err != nil {
		t.Fatalf("IsRunning = %v %v", r, err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(ctx); err != nil { // 304
		t.Fatal(err)
	}
	if r, _ := d.IsRunning(ctx); !r {
		t.Fatal("want running")
	}
	if err := d.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if r, _ := d.IsRunning(ctx); r {
		t.Fatal("want stopped")
	}
	if log[0] != "GET /containers/whisper/json" || log[1] != "POST /containers/whisper/start" {
		t.Fatalf("log = %v", log)
	}
	m, _ := New(svcWith(config.Lifecycle{Driver: "docker", Container: "missing"}), WithDockerSocket(sock))
	if r, err := m.IsRunning(ctx); r || err != nil {
		t.Fatalf("missing: %v %v", r, err)
	}
	if m.Start(ctx) == nil {
		t.Fatal("start of missing container should fail")
	}
}

func TestWaitReadyPath(t *testing.T) {
	readyInterval = 10 * time.Millisecond
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/docs" {
			t.Errorf("path %s", r.URL.Path)
		}
		n++
		if n < 3 {
			w.WriteHeader(503)
		}
	}))
	defer srv.Close()
	svc := svcWith(config.Lifecycle{Driver: "none"})
	svc.Upstream = srv.URL
	svc.Ready = &config.Ready{Path: "/docs"}
	if err := WaitReady(context.Background(), svc); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("polls = %d", n)
	}
}

func TestWaitReadyTimeout(t *testing.T) {
	readyInterval = 10 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer srv.Close()
	svc := svcWith(config.Lifecycle{Driver: "none"})
	svc.Upstream = srv.URL
	svc.Ready = &config.Ready{Path: "/"}
	svc.StartTimeout = &config.Duration{Duration: 100 * time.Millisecond}
	if err := WaitReady(context.Background(), svc); err == nil {
		t.Fatal("want timeout")
	}
}

func TestWaitReadyTCP(t *testing.T) {
	readyInterval = 10 * time.Millisecond
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	svc := svcWith(config.Lifecycle{Driver: "none"})
	svc.Upstream = "http://" + addr
	go func() {
		time.Sleep(60 * time.Millisecond)
		l2, err := net.Listen("tcp", addr)
		if err == nil {
			time.Sleep(time.Second)
			l2.Close()
		}
	}()
	if err := WaitReady(context.Background(), svc); err != nil {
		t.Fatal(err)
	}
}

type fakeDriver struct{ stops int }

func (f *fakeDriver) Start(context.Context) error { return nil }
func (f *fakeDriver) Stop(context.Context) error  { f.stops++; return nil }
func (f *fakeDriver) IsRunning(context.Context) (bool, error) {
	return true, nil
}

func TestUnloadHTTPThenStop(t *testing.T) {
	var gotMethod, gotPath, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotMethod, gotPath, gotBody = r.Method, r.URL.Path, string(b)
	}))
	defer srv.Close()
	svc := svcWith(config.Lifecycle{Driver: "docker", Container: "c"})
	svc.Upstream = srv.URL
	svc.Unload = []config.Action{{HTTP: &config.HTTPAction{Method: "POST", Path: "/free", Body: `{"x":1}`}}, {Stop: true}}

	// First action does not free: falls through to stop.
	drv := &fakeDriver{}
	releases := 0
	u := &Unloader{Driver: drv, Release: func(context.Context) error {
		releases++
		if releases == 1 {
			return errors.New("still held")
		}
		return nil
	}}
	res, err := u.Unload(context.Background(), svc)
	if err != nil {
		t.Fatal(err)
	}
	if res.Kind != "stop" || res.Index != 1 || drv.stops != 1 {
		t.Fatalf("res = %+v stops=%d", res, drv.stops)
	}
	if gotMethod != "POST" || gotPath != "/free" || gotBody != `{"x":1}` {
		t.Fatalf("http = %s %s %s", gotMethod, gotPath, gotBody)
	}

	// First action frees: stop is not run.
	drv = &fakeDriver{}
	u = &Unloader{Driver: drv, Release: func(context.Context) error { return nil }}
	res, err = u.Unload(context.Background(), svc)
	if err != nil || res.Kind != "http" || res.Index != 0 || drv.stops != 0 {
		t.Fatalf("res = %+v err=%v stops=%d", res, err, drv.stops)
	}
}

func TestUnloadFromRunsRemainingActions(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits++ }))
	defer srv.Close()
	svc := svcWith(config.Lifecycle{Driver: "docker", Container: "c"})
	svc.Upstream = srv.URL
	svc.Unload = []config.Action{{HTTP: &config.HTTPAction{Path: "/free"}}, {Stop: true}}
	drv := &fakeDriver{}
	u := &Unloader{Driver: drv, Release: func(context.Context) error { return nil }}
	res, err := u.UnloadFrom(context.Background(), svc, 1)
	if err != nil || res.Kind != "stop" || res.Index != 1 || drv.stops != 1 || hits != 0 {
		t.Fatalf("res = %+v err=%v stops=%d http=%d", res, err, drv.stops, hits)
	}
	if _, err := u.UnloadFrom(context.Background(), svc, 2); err == nil {
		t.Fatal("want error with no actions left")
	}
}

func TestUnloadNothingFrees(t *testing.T) {
	svc := svcWith(config.Lifecycle{Driver: "docker", Container: "c"})
	u := &Unloader{Driver: &fakeDriver{}, ReleaseTimeout: 50 * time.Millisecond,
		Release: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }}
	start := time.Now()
	if _, err := u.Unload(context.Background(), svc); err == nil {
		t.Fatal("want error")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("release timeout not applied")
	}
}

func TestUnloadDefaults(t *testing.T) {
	ok := func(context.Context) error { return nil }
	// Default is stop.
	drv := &fakeDriver{}
	svc := svcWith(config.Lifecycle{Driver: "docker", Container: "c"})
	res, err := (&Unloader{Driver: drv, Release: ok}).Unload(context.Background(), svc)
	if err != nil || res.Kind != "stop" || drv.stops != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	// Driver none with no unload: error.
	svc = svcWith(config.Lifecycle{Driver: "none"})
	if _, err := (&Unloader{Driver: noneDriver{}, Release: ok}).Unload(context.Background(), svc); err == nil {
		t.Fatal("want error for none")
	}
}

func TestUnloadHTTPFailureContinues(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer srv.Close()
	svc := svcWith(config.Lifecycle{Driver: "docker", Container: "c"})
	svc.Upstream = srv.URL
	svc.Unload = []config.Action{{HTTP: &config.HTTPAction{Path: "/free"}}, {Stop: true}}
	drv := &fakeDriver{}
	res, err := (&Unloader{Driver: drv, Release: func(context.Context) error { return nil }}).Unload(context.Background(), svc)
	if err != nil || res.Kind != "stop" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestUnloadModelTemplate(t *testing.T) {
	var gotBody, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody, gotPath = string(b), r.URL.Path
	}))
	defer srv.Close()
	svc := svcWith(config.Lifecycle{Driver: "none"})
	svc.Upstream = srv.URL
	svc.Models = &config.Models{Unload: config.Action{HTTP: &config.HTTPAction{
		Method: "POST", Path: "/api/generate", Body: `{"model":"{{.Model}}","keep_alive":0}`}}}
	u := &Unloader{Driver: noneDriver{}, Release: func(context.Context) error { return nil }}
	res, err := u.UnloadModel(context.Background(), svc, "qwen3:14b")
	if err != nil || res.Kind != "http" {
		t.Fatalf("%+v %v", res, err)
	}
	if gotPath != "/api/generate" || !strings.Contains(gotBody, `"model":"qwen3:14b"`) {
		t.Fatalf("%s %s", gotPath, gotBody)
	}
}
