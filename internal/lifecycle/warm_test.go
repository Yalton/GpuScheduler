package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"gpusched/internal/config"
)

// fakeExecDocker serves the three Engine API calls of an exec.
func fakeExecDocker(t *testing.T, exit int, output string, argv *[]string) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "docker.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /containers/{name}/exec", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("name") != "asr" {
			w.WriteHeader(http.StatusConflict)
			io.WriteString(w, `{"message":"container is not running"}`)
			return
		}
		var b struct{ Cmd []string }
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
		}
		*argv = b.Cmd
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"Id":"e1"}`)
	})
	mux.HandleFunc("POST /exec/e1/start", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, output) })
	mux.HandleFunc("GET /exec/e1/json", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"Running":false,"ExitCode":%d}`, exit)
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })
	return sock
}

func warmSvc(l config.Lifecycle, w *config.Warm) *config.Service {
	s := svcWith(l)
	s.KeepLoaded = &config.KeepLoaded{Warm: w}
	return s
}

func TestWarmDockerExec(t *testing.T) {
	want := []string{"python3", "-c", "load()"}
	run := func(container string, exit int, output string) ([]string, error) {
		var argv []string
		svc := warmSvc(config.Lifecycle{Driver: "docker", Container: container}, &config.Warm{Exec: want})
		d, err := New(svc, WithDockerSocket(fakeExecDocker(t, exit, output, &argv)))
		if err != nil {
			t.Fatal(err)
		}
		err = Warm(context.Background(), svc, d)
		return argv, err
	}
	argv, err := run("asr", 0, "fine")
	if err != nil || !reflect.DeepEqual(argv, want) {
		t.Fatalf("argv %v, err %v", argv, err)
	}
	if _, err := run("asr", 3, strings.Repeat("x", 5000)+"out of memory"); err == nil ||
		!strings.Contains(err.Error(), "exit code 3") || !strings.HasSuffix(err.Error(), "out of memory") || len(err.Error()) > 700 {
		t.Errorf("err = %v", err)
	}
	if _, err := run("gone", 0, ""); err == nil || !strings.Contains(err.Error(), "container is not running") {
		t.Errorf("err = %v", err)
	}
}

func TestWarmCompose(t *testing.T) {
	r := &fakeRunner{}
	svc := warmSvc(config.Lifecycle{Driver: "compose", File: "/c.yml", Service: "web"}, &config.Warm{Exec: []string{"load", "now"}})
	d, _ := New(svc, WithRunner(r))
	if err := Warm(context.Background(), svc, d); err != nil {
		t.Fatal(err)
	}
	if want := (call{"docker", []string{"compose", "-f", "/c.yml", "exec", "-T", "web", "load", "now"}}); !reflect.DeepEqual(r.calls, []call{want}) {
		t.Fatalf("calls %v, want %v", r.calls, want)
	}
}

func TestWarmHTTP(t *testing.T) {
	var got string
	status := http.StatusOK
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = r.Method + " " + r.URL.Path + " " + string(b)
		w.WriteHeader(status)
	}))
	t.Cleanup(up.Close)
	svc := warmSvc(config.Lifecycle{Driver: "none"}, &config.Warm{HTTP: &config.HTTPAction{Path: "/load", Body: `{"m":1}`}})
	svc.Upstream = up.URL
	d, _ := New(svc)
	if err := Warm(context.Background(), svc, d); err != nil || got != `POST /load {"m":1}` {
		t.Fatalf("got %q, err %v", got, err)
	}
	status = http.StatusInternalServerError
	if Warm(context.Background(), svc, d) == nil {
		t.Fatal("a 500 must be an error")
	}
	svc.KeepLoaded.Warm = nil
	if err := Warm(context.Background(), svc, d); err != nil {
		t.Fatalf("no warm action: %v", err)
	}
}
