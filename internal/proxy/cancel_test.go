package proxy

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/sched"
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

// blockingSched keeps every request waiting for admission until its context
// ends, like a GPU that is busy with another job.
type blockingSched struct {
	fakeSched
	waiting chan struct{}
	left    chan struct{}
}

func (b *blockingSched) Admit(ctx context.Context, _ sched.Request) (sched.Ticket, error) {
	b.waiting <- struct{}{}
	<-ctx.Done()
	close(b.left)
	return sched.Ticket{}, ctx.Err()
}

// A client that uploads audio and goes away while waiting must leave the queue
// (gpusched-7qu). Go's server watches for a closed connection only once the
// request body has been read, so the proxy must not wait with it unread.
func TestClientGoneWhileWaitingLeavesQueue(t *testing.T) {
	for name, size := range map[string]int{"no body": 0, "short clip": 64 << 10, "one minute": 2 << 20} {
		t.Run(name, func(t *testing.T) {
			bs := &blockingSched{waiting: make(chan struct{}, 1), left: make(chan struct{})}
			svc := &config.Service{Name: "svc", Priority: config.Interactive, UpstreamURL: &url.URL{Scheme: "http", Host: "127.0.0.1:1"}}
			p := httptest.NewServer(New(svc, bs, slog.New(slog.DiscardHandler)))
			defer p.CloseClientConnections()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, "POST", p.URL+"/v1/audio/transcriptions", strings.NewReader(strings.Repeat("a", size)))
			errc := make(chan error, 1)
			go func() {
				resp, err := http.DefaultClient.Do(req)
				if resp != nil {
					resp.Body.Close()
				}
				errc <- err
			}()
			<-bs.waiting
			time.Sleep(50 * time.Millisecond) // the upload is under way or done
			cancel()
			<-errc
			select {
			case <-bs.left:
			case <-time.After(3 * time.Second):
				t.Fatal("the request still waits for admission after its client went away")
			}
		})
	}
}

// Holding the body must not change what the upstream receives, whether or not
// it fits in memory.
func TestUploadReachesUpstreamUnchanged(t *testing.T) {
	for _, size := range []int{1, maxHeldBody, maxHeldBody + 1, maxHeldBody + 5000} {
		want := bytes.Repeat([]byte("0123456"), size/7+1)[:size]
		var got []byte
		var length int64
		p := newProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			length = r.ContentLength
			got, _ = io.ReadAll(r.Body)
		}), &fakeSched{})
		resp, err := http.Post(p.URL+"/v1/audio/transcriptions", "audio/wav", bytes.NewReader(want))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if length != int64(size) || !bytes.Equal(got, want) {
			t.Errorf("size %d: upstream got %d bytes, Content-Length %d", size, len(got), length)
		}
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
