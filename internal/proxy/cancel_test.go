package proxy

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"gpusched/internal/config"
)

// A client that goes away mid-request is not an upstream failure
// (gpusched-89e): no WARN, and no 502 written.
func TestClientCancelIsNotWarned(t *testing.T) {
	started := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer up.Close()
	u, _ := url.Parse(up.URL)
	svc := &config.Service{Name: "svc", Priority: config.Interactive, UpstreamURL: u}
	var buf syncBuf
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	fs := &fakeSched{}
	p := httptest.NewServer(New(svc, fs, log))
	defer p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", p.URL+"/query_result", nil)
	errc := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		errc <- err
	}()
	<-started
	cancel()
	<-errc
	waitFor(t, func() bool { _, r := fs.snapshot(); return r == 1 })
	waitFor(t, func() bool { return strings.Contains(buf.String(), "client gone") })
	if s := buf.String(); strings.Contains(s, "level=WARN") {
		t.Fatalf("WARN logged for client cancel: %s", s)
	}
}

type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
