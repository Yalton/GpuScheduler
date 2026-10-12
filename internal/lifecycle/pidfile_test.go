package lifecycle

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
)

// pidRunner is a Runner whose "start" writes pid to a pidfile (after delay)
// and whose "stop" does nothing, like a daemonizing start command.
type pidRunner struct {
	mu      sync.Mutex
	pidfile string
	pid     string
	delay   time.Duration
	calls   int
}

func (r *pidRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	if len(args) == 2 && args[1] == "start" {
		write := func() { _ = os.WriteFile(r.pidfile, []byte(r.pid+"\n"), 0o644) }
		if r.delay == 0 {
			write()
		} else {
			time.AfterFunc(r.delay, write)
		}
	}
	return nil, nil
}

// fakeProc makes procRoot a temp dir with a directory per live PID.
func fakeProc(t *testing.T, pids ...int) string {
	t.Helper()
	root := t.TempDir()
	for _, p := range pids {
		if err := os.Mkdir(filepath.Join(root, strconv.Itoa(p)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	old := procRoot
	procRoot = root
	t.Cleanup(func() { procRoot = old })
	return root
}

func TestCommandPidfileStartAndStop(t *testing.T) {
	ctx := context.Background()
	proc := fakeProc(t, 4242)
	pidfile := filepath.Join(t.TempDir(), "svc.pid")
	// A stale pidfile from a previous run must not be taken for the new PID.
	if err := os.WriteFile(pidfile, []byte("999"), 0o644); err != nil {
		t.Fatal(err)
	}
	run := &pidRunner{pidfile: pidfile, pid: "4242", delay: 150 * time.Millisecond}
	d, err := New(svcWith(config.Lifecycle{Driver: "command", Start: "start", Stop: "stop", Pidfile: pidfile}), WithRunner(run))
	if err != nil {
		t.Fatal(err)
	}
	rp := d.(RootPIDer)
	if running, _ := d.IsRunning(ctx); running {
		t.Fatal("running before start (stale pidfile)")
	}
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if got := rp.RootPID(); got != 4242 {
		t.Fatalf("RootPID = %d, want 4242", got)
	}
	if running, _ := d.IsRunning(ctx); !running {
		t.Fatal("not running with a live PID")
	}
	// The process dies: IsRunning follows the pidfile, not the Start result.
	if err := os.Remove(filepath.Join(proc, "4242")); err != nil {
		t.Fatal(err)
	}
	if running, _ := d.IsRunning(ctx); running {
		t.Fatal("running after the process died")
	}
	if rp.RootPID() != 0 {
		t.Fatal("RootPID of a dead process")
	}
	if err := d.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCommandPidfileNeverAppears(t *testing.T) {
	fakeProc(t)
	oldW, oldP := pidWait, pidPoll
	pidWait, pidPoll = 100*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { pidWait, pidPoll = oldW, oldP })
	pidfile := filepath.Join(t.TempDir(), "none.pid")
	d, _ := New(svcWith(config.Lifecycle{Driver: "command", Start: "s", Stop: "t", Pidfile: pidfile}), WithRunner(&fakeRunner{}))
	err := d.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "pidfile") {
		t.Fatalf("Start = %v, want a pidfile error", err)
	}
}

func TestCommandNoPidfileKeepsOldBehaviour(t *testing.T) {
	d, _ := New(svcWith(config.Lifecycle{Driver: "command", Start: "s", Stop: "t"}), WithRunner(&fakeRunner{}))
	if d.(RootPIDer).RootPID() != 0 {
		t.Fatal("RootPID without a pidfile")
	}
}

func TestCheckSystemd(t *testing.T) {
	cfgWith := func(l config.Lifecycle) *config.Config {
		return &config.Config{Services: map[string]*config.Service{"a": {Name: "a", Lifecycle: l}}}
	}
	sysd := cfgWith(config.Lifecycle{Driver: "systemd", Unit: "u.service"})
	user := cfgWith(config.Lifecycle{Driver: "systemd", Unit: "u.service", User: true})
	docker := cfgWith(config.Lifecycle{Driver: "docker", Container: "c"})
	inside, outside := func() bool { return true }, func() bool { return false }
	ctx := context.Background()

	if err := CheckSystemd(ctx, sysd, HostCheck{InContainer: outside, Runner: &fakeRunner{err: errors.New("no")}}); err != nil {
		t.Errorf("on the host: %v", err)
	}
	if err := CheckSystemd(ctx, docker, HostCheck{InContainer: inside, Runner: &fakeRunner{err: errors.New("no")}}); err != nil {
		t.Errorf("no systemd service: %v", err)
	}
	// Bus unreachable: systemctl prints "offline" or fails to connect.
	for _, out := range []string{"offline\n", "", "Failed to connect to bus: No such file or directory\n"} {
		r := &fakeRunner{out: []byte(out), err: errors.New("exit status 1")}
		err := CheckSystemd(ctx, sysd, HostCheck{InContainer: inside, Runner: r})
		if !errors.Is(err, ErrInContainerSystemd) {
			t.Errorf("out %q: err = %v, want ErrInContainerSystemd", out, err)
		}
	}
	// --user is asked for when a unit is a user unit.
	r := &fakeRunner{out: []byte("offline"), err: errors.New("exit status 1")}
	_ = CheckSystemd(ctx, user, HostCheck{InContainer: inside, Runner: r})
	if len(r.calls) != 1 || strings.Join(r.calls[0].args, " ") != "--user is-system-running" {
		t.Errorf("calls = %+v", r.calls)
	}
	// Bus reachable (host systemd mounted in): degraded still counts as reachable.
	for _, c := range []*fakeRunner{{out: []byte("running\n")}, {out: []byte("degraded\n"), err: errors.New("exit status 1")}} {
		if err := CheckSystemd(ctx, sysd, HostCheck{InContainer: inside, Runner: c}); err != nil {
			t.Errorf("reachable bus: %v", err)
		}
	}
}
