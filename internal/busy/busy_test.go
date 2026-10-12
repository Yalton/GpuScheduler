package busy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gpusched/internal/config"
)

type event struct {
	unit string
	busy bool
}

type rec struct {
	mu sync.Mutex
	ev []event
}

func (r *rec) notify(u string, b bool) {
	r.mu.Lock()
	r.ev = append(r.ev, event{u, b})
	r.mu.Unlock()
}
func (r *rec) events() []event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]event(nil), r.ev...)
}

func svc(t *testing.T, base, path, expr string) map[string]*config.Service {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]*config.Service{"svc": {
		Name:        "svc",
		UpstreamURL: u,
		Busy: config.Busy{Probe: &config.Probe{
			Path: path, Expr: expr, Interval: &config.Duration{Duration: 10 * time.Millisecond},
		}},
	}}
}

func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

// serve returns a server whose body/status can be swapped.
type fake struct {
	mu     sync.Mutex
	body   string
	status int
	hits   atomic.Int64
}

func (f *fake) set(status int, body string) {
	f.mu.Lock()
	f.status, f.body = status, body
	f.mu.Unlock()
}
func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.hits.Add(1)
	f.mu.Lock()
	st, b := f.status, f.body
	f.mu.Unlock()
	w.WriteHeader(st)
	w.Write([]byte(b))
}

func start(t *testing.T, f *fake, path, expr string) (*Poller, *rec) {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	r := &rec{}
	p, err := New(context.Background(), svc(t, srv.URL, path, expr), Options{Notify: r.notify})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p, r
}

func TestComfyUIQueue(t *testing.T) {
	f := &fake{}
	f.set(200, `{"queue_running":[],"queue_pending":[]}`)
	p, r := start(t, f, "/queue", `(.queue_running + .queue_pending) | length > 0`)
	p.SetLoaded("svc", true)
	waitFor(t, "polling", func() bool { return f.hits.Load() >= 3 })
	if ev := r.events(); len(ev) != 0 {
		t.Fatalf("idle before any busy: events = %v", ev)
	}
	f.set(200, `{"queue_running":[[1,"id",{},{},[]]],"queue_pending":[]}`)
	waitFor(t, "busy", func() bool { return len(r.events()) == 1 })
	f.set(200, `{"queue_running":[],"queue_pending":[]}`)
	waitFor(t, "idle", func() bool { return len(r.events()) == 2 })
	want := []event{{"svc", true}, {"svc", false}}
	for i, e := range r.events() {
		if e != want[i] {
			t.Fatalf("events = %v, want %v", r.events(), want)
		}
	}
}

func TestA1111Progress(t *testing.T) {
	f := &fake{}
	f.set(200, `{"progress":0,"state":{"job_count":0}}`)
	p, r := start(t, f, "/sdapi/v1/progress?skip_current_image=true", `.state.job_count > 0`)
	p.SetLoaded("svc", true)
	f.set(200, `{"progress":0.4,"state":{"job_count":2}}`)
	waitFor(t, "busy", func() bool { return len(r.events()) >= 1 })
	if e := r.events()[0]; e != (event{"svc", true}) {
		t.Fatalf("first event = %v", e)
	}
}

func TestTruthiness(t *testing.T) {
	for _, tt := range []struct {
		body string
		busy bool
	}{{`{"a":null}`, false}, {`{"a":false}`, false}, {`{"a":0}`, true}, {`{"a":"x"}`, true}} {
		f := &fake{}
		f.set(200, `{"a":false}`)
		p, r := start(t, f, "/x", `.a`)
		p.SetLoaded("svc", true)
		waitFor(t, "poll", func() bool { return f.hits.Load() >= 2 })
		f.set(200, tt.body)
		time.Sleep(100 * time.Millisecond)
		got := len(r.events()) == 1 && r.events()[0].busy
		if got != tt.busy {
			t.Errorf("%s: busy = %v, want %v (events %v)", tt.body, got, tt.busy, r.events())
		}
	}
}

func TestFailureKeepsBusy(t *testing.T) {
	for name, fail := range map[string]func(*fake){
		"500":      func(f *fake) { f.set(500, "boom") },
		"bad json": func(f *fake) { f.set(200, "<html>") },
		"expr err": func(f *fake) { f.set(200, `{"n":"str"}`) },
	} {
		t.Run(name, func(t *testing.T) {
			f := &fake{}
			f.set(200, `{"n":1}`)
			p, r := start(t, f, "/x", `.n + 1 > 0`)
			p.SetLoaded("svc", true)
			waitFor(t, "busy", func() bool { return len(r.events()) == 1 })
			fail(f)
			h := f.hits.Load()
			waitFor(t, "failing polls", func() bool { return f.hits.Load() >= h+5 })
			if ev := r.events(); len(ev) != 1 {
				t.Fatalf("failure changed state: %v", ev)
			}
			f.set(200, `{"n":-5}`)
			waitFor(t, "idle after recovery", func() bool { return len(r.events()) == 2 })
		})
	}
}

func TestNetworkErrorBeforeSuccessReportsNothing(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	base := srv.URL
	srv.Close() // connection refused
	r := &rec{}
	p, err := New(context.Background(), svc(t, base, "/x", `true`), Options{Notify: r.notify})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	p.SetLoaded("svc", true)
	time.Sleep(100 * time.Millisecond)
	if ev := r.events(); len(ev) != 0 {
		t.Fatalf("events = %v", ev)
	}
}

func TestStopPollingAndReportIdle(t *testing.T) {
	f := &fake{}
	f.set(200, `{"b":true}`)
	p, r := start(t, f, "/x", `.b`)
	p.SetLoaded("svc", true)
	p.SetLoaded("svc", true) // idempotent
	waitFor(t, "busy", func() bool { return len(r.events()) == 1 })
	p.SetLoaded("svc", false)
	if ev := r.events(); len(ev) != 2 || ev[1].busy {
		t.Fatalf("stop should report idle: %v", ev)
	}
	h := f.hits.Load()
	time.Sleep(80 * time.Millisecond)
	if f.hits.Load() != h {
		t.Fatal("polled after SetLoaded(false)")
	}
	// Restart: busy again is reported afresh.
	p.SetLoaded("svc", true)
	waitFor(t, "busy again", func() bool { return len(r.events()) == 3 })
}

func TestNothingPolledUntilLoaded(t *testing.T) {
	f := &fake{}
	f.set(200, `{}`)
	_, _ = start(t, f, "/x", `true`)
	time.Sleep(60 * time.Millisecond)
	if f.hits.Load() != 0 {
		t.Fatal("polled while not loaded")
	}
}

func TestNewErrorsNameService(t *testing.T) {
	m := svc(t, "http://x", "/q", `.a |`)
	_, err := New(context.Background(), m, Options{Notify: func(string, bool) {}})
	if err == nil || !contains(err.Error(), "svc") {
		t.Fatalf("err = %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestNoGoroutineLeak(t *testing.T) {
	f := &fake{}
	f.set(200, `{"b":true}`)
	srv := httptest.NewServer(f)
	defer srv.Close()
	client := &http.Client{Transport: &http.Transport{}}
	before := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	r := &rec{}
	p, err := New(ctx, svc(t, srv.URL, "/x", `.b`), Options{Notify: r.notify, Client: client})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		p.SetLoaded("svc", true)
		time.Sleep(3 * time.Millisecond)
		p.SetLoaded("svc", false)
	}
	p.SetLoaded("svc", true)
	waitFor(t, "polling", func() bool { return f.hits.Load() > 0 })
	cancel() // context cancellation alone must stop polling
	p.Close()
	client.CloseIdleConnections()
	srv.CloseClientConnections()

	waitFor(t, "goroutines to exit", func() bool { return runtime.NumGoroutine() <= before })
}

// stalling answers body, after a delay while stall is set (a service busy
// loading its models for a job, gpusched-j5m).
type stalling struct {
	stall atomic.Bool
	delay time.Duration
	body  atomic.Value // string
	hits  atomic.Int64
}

func (s *stalling) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.hits.Add(1)
	if s.stall.Load() {
		select {
		case <-time.After(s.delay):
		case <-r.Context().Done():
			return
		}
	}
	w.Write([]byte(s.body.Load().(string)))
}

func startStalling(t *testing.T, s *stalling, timeout time.Duration) (*Poller, *rec) {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	m := svc(t, srv.URL, "/v1/stats", `.running > 0`)
	m["svc"].Busy.Probe.Timeout = &config.Duration{Duration: timeout}
	r := &rec{}
	p, err := New(context.Background(), m, Options{Notify: r.notify})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p, r
}

func TestTimeoutAfterAdmittedRequestIsBusy(t *testing.T) {
	s := &stalling{delay: time.Second}
	s.body.Store(`{"running":0}`)
	p, r := startStalling(t, s, 30*time.Millisecond)
	p.SetLoaded("svc", true)
	waitFor(t, "idle polls", func() bool { return s.hits.Load() >= 2 })

	// A job is admitted, and the service stops answering in time.
	p.Admitted("svc")
	s.stall.Store(true)
	waitFor(t, "busy on timeout", func() bool { return len(r.events()) == 1 })
	if e := r.events()[0]; e != (event{"svc", true}) {
		t.Fatalf("event = %v, want busy", e)
	}
	h := s.hits.Load()
	waitFor(t, "more timeouts", func() bool { return s.hits.Load() >= h+3 })
	if ev := r.events(); len(ev) != 1 {
		t.Fatalf("events while stalled = %v", ev)
	}

	// It answers again: the job runs, then ends.
	s.body.Store(`{"running":1}`)
	s.stall.Store(false)
	h = s.hits.Load()
	waitFor(t, "answers", func() bool { return s.hits.Load() >= h+2 })
	if ev := r.events(); len(ev) != 1 {
		t.Fatalf("events while running = %v", ev)
	}
	s.body.Store(`{"running":0}`)
	waitFor(t, "idle", func() bool { return len(r.events()) == 2 })

	// Idle answered after the admission: a later timeout keeps idle.
	s.stall.Store(true)
	h = s.hits.Load()
	waitFor(t, "timeouts", func() bool { return s.hits.Load() >= h+3 })
	if ev := r.events(); len(ev) != 2 {
		t.Fatalf("timeout with no admission since idle changed state: %v", ev)
	}
}

func TestTimeoutWithoutAdmissionKeepsIdle(t *testing.T) {
	s := &stalling{delay: time.Second}
	s.body.Store(`{"running":0}`)
	p, r := startStalling(t, s, 30*time.Millisecond)
	p.SetLoaded("svc", true)
	waitFor(t, "idle polls", func() bool { return s.hits.Load() >= 2 })
	s.stall.Store(true)
	h := s.hits.Load()
	waitFor(t, "timeouts", func() bool { return s.hits.Load() >= h+3 })
	if ev := r.events(); len(ev) != 0 {
		t.Fatalf("events = %v", ev)
	}
}

func TestAdmittedBeforeFirstAnswerFailsBusy(t *testing.T) {
	// The first job is admitted before any poll has answered, and the service
	// does not answer in time.
	s := &stalling{delay: time.Second}
	s.body.Store(`{"running":0}`)
	s.stall.Store(true)
	p, r := startStalling(t, s, 30*time.Millisecond)
	p.Admitted("svc")
	p.SetLoaded("svc", true)
	waitFor(t, "busy", func() bool { return len(r.events()) == 1 && r.events()[0].busy })
	// Stopping the unit reports idle and forgets the admission.
	p.SetLoaded("svc", false)
	p.SetLoaded("svc", true)
	h := s.hits.Load()
	waitFor(t, "timeouts", func() bool { return s.hits.Load() >= h+3 })
	if ev := r.events(); len(ev) != 2 || ev[1].busy {
		t.Fatalf("events = %v, want busy then idle only", ev)
	}
}

func TestProbeTimeoutConfigured(t *testing.T) {
	// A slow answer within busy.probe.timeout is a normal answer.
	s := &stalling{delay: 60 * time.Millisecond}
	s.body.Store(`{"running":1}`)
	s.stall.Store(true)
	p, r := startStalling(t, s, 2*time.Second)
	p.SetLoaded("svc", true)
	waitFor(t, "busy", func() bool { return len(r.events()) == 1 && r.events()[0].busy })
}
