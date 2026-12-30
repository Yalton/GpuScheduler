package proxy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/models"
	"gpusched/internal/profiles"
	"gpusched/internal/sched"
)

// fakeSched records admissions and can be told to reject.
type fakeSched struct {
	mu       sync.Mutex
	reqs     []sched.Request
	released int
	waited   time.Duration
	reject   *sched.Rejection
}

func (f *fakeSched) Admit(ctx context.Context, req sched.Request) (sched.Ticket, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req)
	if f.reject != nil {
		return sched.Ticket{}, f.reject
	}
	return sched.Ticket{Waited: f.waited, Release: func() {
		f.mu.Lock()
		f.released++
		f.mu.Unlock()
	}}, nil
}

func (f *fakeSched) Status() sched.Status { return sched.Status{} }

func (f *fakeSched) snapshot() ([]sched.Request, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sched.Request(nil), f.reqs...), f.released
}

func newProxy(t *testing.T, upstream http.Handler, fs *fakeSched) *httptest.Server {
	t.Helper()
	up := httptest.NewServer(upstream)
	t.Cleanup(up.Close)
	u, _ := url.Parse(up.URL)
	svc := &config.Service{Name: "svc", Priority: config.Interactive, UpstreamURL: u}
	p := httptest.NewServer(New(svc, fs, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(p.Close)
	return p
}

func TestForwardsAndReleases(t *testing.T) {
	fs := &fakeSched{waited: 1500 * time.Millisecond}
	var gotHost, gotPrio string
	p := newProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost, gotPrio = r.Host, r.Header.Get(HeaderPriority)
		w.Header().Set("X-Upstream", "yes")
		fmt.Fprintf(w, "%s %s", r.Method, r.URL.RequestURI())
	}), fs)

	req, _ := http.NewRequest("POST", p.URL+"/v1/audio?x=1", strings.NewReader("body"))
	req.Host = "whisper.example"
	req.Header.Set(HeaderPriority, "Batch")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if string(body) != "POST /v1/audio?x=1" || resp.Header.Get("X-Upstream") != "yes" {
		t.Errorf("response = %q %v", body, resp.Header)
	}
	if got := resp.Header.Get(HeaderWaitMs); got != "1500" {
		t.Errorf("%s = %q, want 1500", HeaderWaitMs, got)
	}
	if gotHost != "whisper.example" {
		t.Errorf("upstream Host = %q, want the client's whisper.example", gotHost)
	}
	if gotPrio != "" {
		t.Errorf("%s reached the upstream", HeaderPriority)
	}
	reqs, _ := fs.snapshot()
	if len(reqs) != 1 || reqs[0].Service != "svc" || reqs[0].Priority != config.Batch || reqs[0].Upgrade {
		t.Errorf("admission requests = %+v", reqs)
	}
	waitFor(t, func() bool { _, r := fs.snapshot(); return r == 1 })
}

func TestStreamingIsFlushedAndHoldsTicket(t *testing.T) {
	fs := &fakeSched{}
	next := make(chan struct{})
	p := newProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		fmt.Fprintln(w, `{"n":1}`)
		w.(http.Flusher).Flush()
		<-next
		fmt.Fprintln(w, `{"n":2}`)
	}), fs)

	resp, err := http.Get(p.URL + "/api/generate")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	br := bufio.NewReader(resp.Body)

	line, err := br.ReadString('\n')
	if err != nil || line != "{\"n\":1}\n" {
		t.Fatalf("first chunk = %q, %v (not flushed before the upstream finished?)", line, err)
	}
	if _, released := fs.snapshot(); released != 0 {
		t.Fatal("ticket released while the response was still streaming")
	}
	close(next)
	if line, _ = br.ReadString('\n'); line != "{\"n\":2}\n" {
		t.Fatalf("second chunk = %q", line)
	}
	io.Copy(io.Discard, br)
	waitFor(t, func() bool { _, r := fs.snapshot(); return r == 1 })
}

func TestWebSocketPassthrough(t *testing.T) {
	fs := &fakeSched{}
	p := newProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "websocket" {
			http.Error(w, "want upgrade", 400)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		rw.Flush()
		io.Copy(conn, rw) // echo
	}), fs)

	conn, err := net.Dial("tcp", strings.TrimPrefix(p.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprintf(conn, "GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\n\r\n")
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	for _, msg := range []string{"ping", "second frame"} {
		fmt.Fprint(conn, msg)
		buf := make([]byte, len(msg))
		if _, err := io.ReadFull(br, buf); err != nil || string(buf) != msg {
			t.Fatalf("echo = %q, %v; want %q", buf, err, msg)
		}
	}

	// The connection is still open, but an upgrade must not hold the ticket.
	reqs, released := fs.snapshot()
	if len(reqs) != 1 || !reqs[0].Upgrade || released != 1 {
		t.Errorf("reqs = %+v released = %d; want one upgrade request, already released", reqs, released)
	}
}

func TestRejection(t *testing.T) {
	fs := &fakeSched{reject: &sched.Rejection{Status: 503, RetryAfter: 1200 * time.Millisecond, Reason: "queue timeout"}}
	called := false
	p := newProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true }), fs)

	resp, err := http.Get(p.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 503 || resp.Header.Get("Retry-After") != "2" {
		t.Errorf("status %d Retry-After %q, want 503 and 2", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if !strings.Contains(string(body), "queue timeout") {
		t.Errorf("body = %s", body)
	}
	if called {
		t.Error("rejected request reached the upstream")
	}
}

func TestUpstreamDown(t *testing.T) {
	fs := &fakeSched{}
	u, _ := url.Parse("http://127.0.0.1:1")
	svc := &config.Service{Name: "svc", Priority: config.Interactive, UpstreamURL: u}
	p := httptest.NewServer(New(svc, fs, slog.New(slog.NewTextHandler(io.Discard, nil))))
	defer p.Close()

	resp, err := http.Get(p.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 502 {
		t.Errorf("status = %d, want 502", resp.StatusCode)
	}
	waitFor(t, func() bool { _, r := fs.snapshot(); return r == 1 })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 2s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestModelExtractedAndBodyRestored(t *testing.T) {
	fs := &fakeSched{}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%d:%s", r.ContentLength, b)
	}))
	t.Cleanup(up.Close)
	u, _ := url.Parse(up.URL)
	svc := &config.Service{Name: "ollama", Priority: config.Interactive, UpstreamURL: u}
	ex, err := models.NewExtractor("json:.model")
	if err != nil {
		t.Fatal(err)
	}
	p := httptest.NewServer(New(svc, fs, slog.New(slog.NewTextHandler(io.Discard, nil)), WithModels(ex)))
	t.Cleanup(p.Close)

	for _, tc := range []struct{ body, model string }{
		{`{"model":"qwen3:14b","prompt":"hi","stream":false}`, "qwen3:14b"},
		{`not json`, ""},
		{`{"prompt":"no model"}`, ""},
	} {
		resp, err := http.Post(p.URL+"/api/generate", "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if want := fmt.Sprintf("%d:%s", len(tc.body), tc.body); string(got) != want {
			t.Errorf("upstream got %q, want %q", got, want)
		}
		reqs, _ := fs.snapshot()
		if last := reqs[len(reqs)-1]; last.Service != "ollama" || last.Model != tc.model {
			t.Errorf("body %q: admission %+v, want model %q", tc.body, last, tc.model)
		}
	}
}

func TestPassthroughSetsLight(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(up.Close)
	u, _ := url.Parse(up.URL)
	fs := &fakeSched{}
	svc := &config.Service{Name: "svc", Priority: config.Batch, UpstreamURL: u,
		Passthrough: []config.Matcher{{Method: "GET"}, {Method: "POST", Path: "/history"}}}
	p := httptest.NewServer(New(svc, fs, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(p.Close)

	for _, c := range []struct{ method, path string }{
		{"GET", "/history/1"}, {"POST", "/prompt"}, {"POST", "/history"}, {"HEAD", "/"},
	} {
		req, _ := http.NewRequest(c.method, p.URL+c.path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	reqs, released := fs.snapshot()
	var got []bool
	for _, r := range reqs {
		got = append(got, r.Light)
	}
	if want := []bool{true, false, true, false}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("Light = %v, want %v", got, want)
	}
	for deadline := time.Now().Add(2 * time.Second); released != 4 && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond) // Release runs after the response is written
		_, released = fs.snapshot()
	}
	if released != 4 {
		t.Fatalf("released %d tickets, want 4", released)
	}
}

func TestProfileSetsPeakAndBodyRestored(t *testing.T) {
	fs := &fakeSched{}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%d:%s", r.ContentLength, b)
	}))
	t.Cleanup(up.Close)
	u, _ := url.Parse(up.URL)
	svc := &config.Service{Name: "comfyui", Priority: config.Batch, UpstreamURL: u,
		Passthrough: []config.Matcher{{Method: http.MethodGet}}}
	m, err := profiles.New(&config.Profiles{Key: "json:[.prompt[]?.inputs[]? | strings]",
		Rules: []config.Profile{{Name: "qwen", VRAMMiB: 10000, Within: []string{"q.safetensors"}}}})
	if err != nil {
		t.Fatal(err)
	}
	p := httptest.NewServer(New(svc, fs, slog.New(slog.NewTextHandler(io.Discard, nil)), WithProfiles(m)))
	t.Cleanup(p.Close)

	for _, tc := range []struct {
		body string
		peak int
	}{
		{`{"prompt":{"1":{"inputs":{"unet_name":"q.safetensors"}}}}`, 10000},
		{`{"prompt":{"1":{"inputs":{"unet_name":"wan.safetensors"}}}}`, 0},
	} {
		resp, err := http.Post(p.URL+"/prompt", "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if want := fmt.Sprintf("%d:%s", len(tc.body), tc.body); string(got) != want {
			t.Errorf("upstream got %q, want %q", got, want)
		}
		reqs, _ := fs.snapshot()
		if last := reqs[len(reqs)-1]; last.PeakMiB != tc.peak {
			t.Errorf("body %q: admission %+v, want peak %d", tc.body, last, tc.peak)
		}
	}
	// A light GET is not matched.
	resp, err := http.Get(p.URL + "/queue")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if reqs, _ := fs.snapshot(); reqs[len(reqs)-1].PeakMiB != 0 || !reqs[len(reqs)-1].Light {
		t.Errorf("GET admission %+v", reqs[len(reqs)-1])
	}
}

// A passthrough match on a models service is a light request for the server,
// not for the model its body names (gpusched-4sk).
func TestPassthroughSkipsModelLookup(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(w, r.Body)
	}))
	t.Cleanup(up.Close)
	u, _ := url.Parse(up.URL)
	fs := &fakeSched{}
	svc := &config.Service{Name: "ollama", Priority: config.Interactive, UpstreamURL: u,
		Passthrough: []config.Matcher{{Method: "GET"}, {Method: "POST", Path: "/api/show"}},
		Models:      &config.Models{Key: "json:.model"}}
	ex, err := models.NewExtractor(svc.Models.Key)
	if err != nil {
		t.Fatal(err)
	}
	p := httptest.NewServer(New(svc, fs, slog.New(slog.NewTextHandler(io.Discard, nil)), WithModels(ex)))
	t.Cleanup(p.Close)
	const body = `{"model":"big:30b"}`
	for _, c := range []struct {
		path, model string
		light       bool
	}{{"/api/show", "", true}, {"/api/generate", "big:30b", false}} {
		resp, err := http.Post(p.URL+c.path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(got) != body {
			t.Errorf("%s: upstream got %q", c.path, got)
		}
		reqs, _ := fs.snapshot()
		if last := reqs[len(reqs)-1]; last.Model != c.model || last.Light != c.light {
			t.Errorf("%s: admission %+v, want model %q light %v", c.path, last, c.model, c.light)
		}
	}
}

type staticView struct{ snap sched.VRAMSnapshot }

func (v staticView) Snapshot() sched.VRAMSnapshot { return v.snap }

type funcControl struct {
	start func(context.Context) error
}

func (f funcControl) Start(ctx context.Context) error     { return f.start(ctx) }
func (f funcControl) WaitReady(ctx context.Context) error { return nil }
func (f funcControl) Unload(ctx context.Context) error    { return nil }

// gpusched-70p: when a container is stopped or recreated outside gpusched
// while gpusched still believes it is running, a failed dial marks the unit
// stopped and retries the start once within the same request instead of
// returning 502.
func TestDialFailureMarksStoppedAndRetriesStart(t *testing.T) {
	// Reserve an ephemeral port, then close it so the first dial gets
	// connection refused (simulating a container stopped outside gpusched).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	var (
		starts atomic.Int32
		srvMu  sync.Mutex
		upSrv  *http.Server
	)
	t.Cleanup(func() {
		srvMu.Lock()
		s := upSrv
		srvMu.Unlock()
		if s != nil {
			s.Close()
		}
	})

	ctl := funcControl{start: func(ctx context.Context) error {
		starts.Add(1)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			return err
		}
		s := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			fmt.Fprintf(w, "ok:%s:%s", r.Method, b)
		})}
		srvMu.Lock()
		upSrv = s
		srvMu.Unlock()
		go s.Serve(l)
		return nil
	}}

	b := sched.NewBroker(sched.Options{
		ReserveMiB: 512,
		Units:      []sched.UnitConfig{{Name: "comfyui", VRAMMiB: 4000, Grace: time.Second}},
		View:       staticView{sched.VRAMSnapshot{TotalMiB: 24000, UsedMiB: map[string]int{}}},
		Controls:   map[string]sched.Control{"comfyui": ctl},
	})
	t.Cleanup(b.Close)
	b.SetRunning("comfyui", true) // gpusched believes it is running

	u, _ := url.Parse("http://" + addr)
	svc := &config.Service{
		Name:        "comfyui",
		Priority:    config.Batch,
		Lifecycle:   config.Lifecycle{Driver: "docker", Container: "wan22-comfyui"},
		UpstreamURL: u,
		Passthrough: []config.Matcher{{Method: http.MethodGet}},
	}
	p := httptest.NewServer(New(svc, b, slog.New(slog.DiscardHandler)))
	t.Cleanup(p.Close)

	// 1. POST with JSON body: first dial fails -> marks stopped -> starts -> succeeds with intact body.
	resp, err := http.Post(p.URL+"/prompt", "application/json", strings.NewReader(`{"prompt":1}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `ok:POST:{"prompt":1}` {
		t.Fatalf("POST after external stop: status=%d body=%q, want 200 ok:POST:{\"prompt\":1}", resp.StatusCode, body)
	}
	if starts.Load() != 1 {
		t.Fatalf("starts = %d, want 1", starts.Load())
	}

	// 2. Stop upstream again while gpusched still thinks it's running; a light GET also recovers.
	srvMu.Lock()
	upSrv.Close()
	srvMu.Unlock()
	resp, err = http.Get(p.URL + "/queue")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok:GET:" {
		t.Fatalf("GET after external stop: status=%d body=%q, want 200 ok:GET:", resp.StatusCode, body)
	}
	if starts.Load() != 2 {
		t.Fatalf("starts = %d, want 2", starts.Load())
	}
}

// A non-dial upstream error (connection accepted, then dropped mid-response)
// must NOT retry, because the upstream may have already started the job.
func TestNonDialErrorDoesNotRetry(t *testing.T) {
	var hits, starts atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close() // drop after accepting: EOF, not a dial error
		}
	}))
	t.Cleanup(up.Close)

	b := sched.NewBroker(sched.Options{
		ReserveMiB: 512,
		Units:      []sched.UnitConfig{{Name: "comfyui", VRAMMiB: 4000, Grace: time.Second}},
		View:       staticView{sched.VRAMSnapshot{TotalMiB: 24000, UsedMiB: map[string]int{}}},
		Controls: map[string]sched.Control{"comfyui": funcControl{start: func(context.Context) error {
			starts.Add(1)
			return nil
		}}},
	})
	t.Cleanup(b.Close)
	b.SetRunning("comfyui", true)

	u, _ := url.Parse(up.URL)
	svc := &config.Service{Name: "comfyui", Priority: config.Batch, Lifecycle: config.Lifecycle{Driver: "docker"}, UpstreamURL: u}
	p := httptest.NewServer(New(svc, b, slog.New(slog.DiscardHandler)))
	t.Cleanup(p.Close)

	resp, err := http.Post(p.URL+"/prompt", "application/json", strings.NewReader(`{"prompt":1}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
	if hits.Load() != 1 || starts.Load() != 0 {
		t.Fatalf("hits=%d starts=%d, want 1 and 0 (no retry on non-dial error)", hits.Load(), starts.Load())
	}
}

// If the upstream stays unreachable even after retrying start once, return 502
// instead of looping.
func TestDialFailureRetriesOnlyOnce(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	var starts atomic.Int32
	b := sched.NewBroker(sched.Options{
		ReserveMiB: 512,
		Units:      []sched.UnitConfig{{Name: "comfyui", VRAMMiB: 4000, Grace: time.Second}},
		View:       staticView{sched.VRAMSnapshot{TotalMiB: 24000, UsedMiB: map[string]int{}}},
		Controls: map[string]sched.Control{"comfyui": funcControl{start: func(context.Context) error {
			starts.Add(1)
			return nil // claims started, but port stays closed
		}}},
	})
	t.Cleanup(b.Close)
	b.SetRunning("comfyui", true)

	u, _ := url.Parse("http://" + addr)
	svc := &config.Service{Name: "comfyui", Priority: config.Batch, Lifecycle: config.Lifecycle{Driver: "docker"}, UpstreamURL: u}
	p := httptest.NewServer(New(svc, b, slog.New(slog.DiscardHandler)))
	t.Cleanup(p.Close)

	resp, err := http.Get(p.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
	if starts.Load() != 1 {
		t.Fatalf("starts = %d, want 1", starts.Load())
	}
}

// gpusched-7x0: a GET poll configured in when_stopped gets a cheap synthetic
// reply when the unit is stopped without starting it; once running (or parked)
// it is forwarded to the upstream. A non-poll GET on a stopped unit with
// idle-only profiles starts with idle_mib without evicting other services, and
// a subsequent job POST raises the reservation to full peak and evicts.
func TestWhenStoppedPollAndIdleOnlyProfileStart(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "upstream:%s:%s", r.Method, r.URL.Path)
	}))
	t.Cleanup(up.Close)

	var uiStarts, otherUnloads atomic.Int32
	snapMu := sync.Mutex{}
	snap := sched.VRAMSnapshot{TotalMiB: 24000, UsedMiB: map[string]int{"other": 6000}}
	view := &dynView{mu: &snapMu, snap: &snap}

	b := sched.NewBroker(sched.Options{
		ReserveMiB: 512,
		Units: []sched.UnitConfig{
			{Name: "other", VRAMMiB: 6000, Grace: 0},
			{Name: "webui", VRAMMiB: 20000, Grace: 0},
		},
		View: view,
		Controls: map[string]sched.Control{
			"other": funcControlUnload{unload: func(context.Context) error {
				otherUnloads.Add(1)
				snapMu.Lock()
				snap.UsedMiB["other"] = 0
				snapMu.Unlock()
				return nil
			}},
			"webui": funcControl{start: func(context.Context) error {
				uiStarts.Add(1)
				snapMu.Lock()
				snap.UsedMiB["webui"] = 500
				snapMu.Unlock()
				return nil
			}},
		},
	})
	t.Cleanup(b.Close)
	b.SetRunning("other", true)

	u, _ := url.Parse(up.URL)
	profCfg := &config.Profiles{
		Jobs:    []config.Matcher{{Method: http.MethodPost, Path: "/prompt"}},
		IdleMiB: 1024,
	}
	matcher, err := profiles.New(profCfg)
	if err != nil {
		t.Fatal(err)
	}
	svc := &config.Service{
		Name:        "webui",
		Priority:    config.Batch,
		Lifecycle:   config.Lifecycle{Driver: "docker", Container: "webui"},
		UpstreamURL: u,
		Passthrough: []config.Matcher{{Method: http.MethodGet}},
		Profiles:    profCfg,
		WhenStopped: []config.StoppedResponse{{
			Method:      http.MethodGet,
			Path:        "/queue",
			Status:      http.StatusOK,
			ContentType: "application/json",
			Body:        `{"queue_running":[],"queue_pending":[]}`,
		}},
	}
	p := httptest.NewServer(New(svc, b, slog.New(slog.DiscardHandler), WithProfiles(matcher)))
	t.Cleanup(p.Close)

	// 1. Background poll GET /queue while stopped: synthetic JSON, no start, no eviction.
	resp, err := http.Get(p.URL + "/queue")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"queue_running":[],"queue_pending":[]}` {
		t.Fatalf("stopped poll: status=%d body=%q", resp.StatusCode, body)
	}
	if resp.Header.Get("Content-Type") != "application/json" || resp.Header.Get(HeaderWaitMs) != "0" {
		t.Fatalf("stopped poll headers: %v", resp.Header)
	}
	if uiStarts.Load() != 0 || otherUnloads.Load() != 0 {
		t.Fatalf("stopped poll started=%d evicted=%d, want 0 and 0", uiStarts.Load(), otherUnloads.Load())
	}

	// 2. Opening the UI (GET /) starts webui with idle_mib=1024, without evicting other (6000 MiB).
	resp, err = http.Get(p.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "upstream:GET:/" {
		t.Fatalf("GET /: status=%d body=%q", resp.StatusCode, body)
	}
	if uiStarts.Load() != 1 || otherUnloads.Load() != 0 {
		t.Fatalf("GET / started=%d evicted=%d, want 1 and 0", uiStarts.Load(), otherUnloads.Load())
	}

	// 3. Once running, GET /queue goes to the real upstream.
	resp, err = http.Get(p.URL + "/queue")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "upstream:GET:/queue" {
		t.Fatalf("running poll: status=%d body=%q, want upstream:GET:/queue", resp.StatusCode, body)
	}

	// 4. First job POST /prompt raises reservation to full 20000 MiB peak and evicts other.
	resp, err = http.Post(p.URL+"/prompt", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "upstream:POST:/prompt" {
		t.Fatalf("POST /prompt: status=%d body=%q", resp.StatusCode, body)
	}
	if otherUnloads.Load() != 1 {
		t.Fatalf("POST /prompt evicted other %d times, want 1", otherUnloads.Load())
	}
}

type dynView struct {
	mu   *sync.Mutex
	snap *sched.VRAMSnapshot
}

func (v *dynView) Snapshot() sched.VRAMSnapshot {
	v.mu.Lock()
	defer v.mu.Unlock()
	m := make(map[string]int, len(v.snap.UsedMiB))
	for k, val := range v.snap.UsedMiB {
		m[k] = val
	}
	return sched.VRAMSnapshot{TotalMiB: v.snap.TotalMiB, ForeignMiB: v.snap.ForeignMiB, UsedMiB: m}
}

type funcControlUnload struct {
	unload func(context.Context) error
}

func (f funcControlUnload) Start(context.Context) error      { return nil }
func (f funcControlUnload) WaitReady(context.Context) error  { return nil }
func (f funcControlUnload) Unload(ctx context.Context) error { return f.unload(ctx) }
