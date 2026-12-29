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
