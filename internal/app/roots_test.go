package app

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"gpusched/internal/config"
	"gpusched/internal/lifecycle"
)

// rootAttributor records RegisterRoot calls.
type rootAttributor struct {
	*world
	mu    sync.Mutex
	roots map[string]int
}

func (r *rootAttributor) RegisterRoot(service string, pid int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.roots[service] = pid
}

func (r *rootAttributor) UnregisterRoot(service string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.roots, service)
}

func (r *rootAttributor) get(service string) (int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	pid, ok := r.roots[service]
	return pid, ok
}

// pidfileRunner writes this test process's PID to the pidfile on "start".
type pidfileRunner struct{ pidfile string }

func (p pidfileRunner) Run(_ context.Context, _ string, args ...string) ([]byte, error) {
	if args[1] == "start" {
		return nil, os.WriteFile(p.pidfile, []byte(strconv.Itoa(os.Getpid())), 0o644)
	}
	return nil, nil
}

func TestCommandPidfileRegistersAndUnregistersRoot(t *testing.T) {
	ctx := context.Background()
	pidfile := filepath.Join(t.TempDir(), "svc.pid")
	svc := &config.Service{Name: "cmd", Lifecycle: config.Lifecycle{Driver: "command", Start: "start", Stop: "stop", Pidfile: pidfile}}
	att := &rootAttributor{world: newWorld(1000), roots: map[string]int{}}
	a := &App{log: slog.New(slog.DiscardHandler), deps: Deps{Attributor: att}}

	inner, err := lifecycle.New(svc, lifecycle.WithRunner(pidfileRunner{pidfile}))
	if err != nil {
		t.Fatal(err)
	}
	drv := a.attribute(svc, inner)
	if _, ok := att.get("cmd"); ok {
		t.Fatal("root registered before start")
	}
	if err := drv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if pid, ok := att.get("cmd"); !ok || pid != os.Getpid() {
		t.Fatalf("root after start = %d, %v; want %d", pid, ok, os.Getpid())
	}
	if running, _ := drv.IsRunning(ctx); !running {
		t.Fatal("not running with a live pidfile PID")
	}
	if err := drv.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := att.get("cmd"); ok {
		t.Fatal("root still registered after stop")
	}

	// A gpusched restart while the service runs registers the PID at once.
	att2 := &rootAttributor{world: newWorld(1000), roots: map[string]int{}}
	a2 := &App{log: slog.New(slog.DiscardHandler), deps: Deps{Attributor: att2}}
	a2.attribute(svc, inner)
	if pid, ok := att2.get("cmd"); !ok || pid != os.Getpid() {
		t.Fatalf("root at construction = %d, %v", pid, ok)
	}
}

func TestCommandWithoutPidfileWarns(t *testing.T) {
	var sb strings.Builder
	a := &App{log: slog.New(slog.NewTextHandler(&sb, nil)), deps: Deps{Attributor: &rootAttributor{world: newWorld(1), roots: map[string]int{}}}}
	svc := &config.Service{Name: "cmd", Lifecycle: config.Lifecycle{Driver: "command", Start: "s", Stop: "t"}}
	inner, _ := lifecycle.New(svc)
	if got := a.attribute(svc, inner); got != inner {
		t.Fatal("driver without pidfile was wrapped")
	}
	if !strings.Contains(sb.String(), "count as foreign") {
		t.Fatalf("no warning logged: %q", sb.String())
	}
}
