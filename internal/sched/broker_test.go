package sched

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
)

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	at      time.Time
	f       func()
	stopped bool
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) AfterFunc(d time.Duration, f func()) func() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{at: c.now.Add(d), f: f}
	c.timers = append(c.timers, t)
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		was := !t.stopped
		t.stopped = true
		return was
	}
}

// Advance moves time forward and runs the timers that are due.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	var due []*fakeTimer
	kept := c.timers[:0]
	for _, t := range c.timers {
		switch {
		case t.stopped:
		case !t.at.After(c.now):
			due = append(due, t)
		default:
			kept = append(kept, t)
		}
	}
	c.timers = kept
	c.mu.Unlock()
	sort.Slice(due, func(i, j int) bool { return due[i].at.Before(due[j].at) })
	for _, t := range due {
		t.f()
	}
}

type fakeView struct {
	mu   sync.Mutex
	used map[string]int
}

func (v *fakeView) Snapshot() VRAMSnapshot {
	v.mu.Lock()
	defer v.mu.Unlock()
	u := map[string]int{}
	for k, x := range v.used {
		u[k] = x
	}
	return VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: foreignMiB, UsedMiB: u}
}

func (v *fakeView) set(unit string, mib int) {
	v.mu.Lock()
	v.used[unit] = mib
	v.mu.Unlock()
}

type fakeControl struct {
	unit     string
	view     *fakeView
	startErr error
	mu       sync.Mutex
	starts   int
	unloads  int
}

func (f *fakeControl) Start(context.Context) error {
	f.mu.Lock()
	f.starts++
	f.mu.Unlock()
	if f.startErr != nil {
		return f.startErr
	}
	f.view.set(f.unit, specs[f.unit].held)
	return nil
}

func (f *fakeControl) WaitReady(context.Context) error { return nil }

func (f *fakeControl) Unload(context.Context) error {
	f.mu.Lock()
	f.unloads++
	f.mu.Unlock()
	f.view.set(f.unit, 0)
	return nil
}

func (f *fakeControl) count() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts, f.unloads
}

type brokerEnv struct {
	b     *Broker
	clock *fakeClock
	view  *fakeView
	ctl   map[string]*fakeControl
}

func newBrokerEnv(t *testing.T, mod func(*UnitConfig)) *brokerEnv {
	return newBrokerEnvHooks(t, mod, Hooks{})
}

func newBrokerEnvHooks(t *testing.T, mod func(*UnitConfig), hooks Hooks) *brokerEnv {
	e := &brokerEnv{clock: &fakeClock{now: t0}, view: &fakeView{used: map[string]int{}}, ctl: map[string]*fakeControl{}}
	controls := map[string]Control{}
	units := testUnits(mod)
	for _, u := range units {
		c := &fakeControl{unit: u.Name, view: e.view}
		e.ctl[u.Name] = c
		controls[u.Name] = c
	}
	e.b = NewBroker(Options{ReserveMiB: reserveMiB, Units: units, View: e.view, Controls: controls, Clock: e.clock, Hooks: hooks})
	t.Cleanup(e.b.Close)
	return e
}

type admitResult struct {
	t   Ticket
	err error
}

func (e *brokerEnv) admitAsync(ctx context.Context, unit string, prio config.Priority) chan admitResult {
	ch := make(chan admitResult, 1)
	go func() {
		t, err := e.b.Admit(ctx, Request{Service: unit, Priority: prio})
		ch <- admitResult{t, err}
	}()
	return ch
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func wait(t *testing.T, ch chan admitResult) admitResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("Admit did not return")
		return admitResult{}
	}
}

func notYet(t *testing.T, ch chan admitResult) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("Admit returned early: %+v", r)
	case <-time.After(20 * time.Millisecond):
	}
}

func (e *brokerEnv) queueLen() int { return len(e.b.Status().Queue) }

func (e *brokerEnv) state(unit string) string {
	for _, s := range e.b.Status().Services {
		if s.Name == unit {
			return s.State
		}
	}
	return ""
}

func TestBrokerWanWaitsForWhisper(t *testing.T) {
	e := newBrokerEnv(t, nil)
	ctx := context.Background()
	w := wait(t, e.admitAsync(ctx, "whisper", config.Interactive))
	if w.err != nil {
		t.Fatal(w.err)
	}
	e.view.set("whisper", 5460)

	wan := e.admitAsync(ctx, "wan", config.Batch)
	eventually(t, "wan queued", func() bool { return e.queueLen() == 1 })
	notYet(t, wan)

	w.t.Release()
	e.view.set("whisper", 4212)
	e.clock.Advance(30 * time.Second)
	notYet(t, wan) // whisper in grace
	e.clock.Advance(30 * time.Second)
	r := wait(t, wan)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.t.Waited != time.Minute {
		t.Fatalf("waited %v, want 1m", r.t.Waited)
	}
	if _, unloads := e.ctl["whisper"].count(); unloads != 1 {
		t.Fatalf("whisper unloads = %d", unloads)
	}
	if s := e.state("wan"); s != "busy" {
		t.Fatalf("wan state %q", s)
	}
	r.t.Release()
	r.t.Release() // idempotent
	if st := e.b.Status(); st.Services[4].InFlight != 0 {
		t.Fatalf("wan in flight = %d", st.Services[4].InFlight)
	}
}

func TestBrokerCancelLeavesQueue(t *testing.T) {
	e := newBrokerEnv(t, nil)
	w := wait(t, e.admitAsync(context.Background(), "wan", config.Interactive))
	if w.err != nil {
		t.Fatal(w.err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	k := e.admitAsync(ctx, "kokoro", config.Interactive)
	eventually(t, "kokoro queued", func() bool { return e.queueLen() == 1 })
	cancel()
	r := wait(t, k)
	if !errors.Is(r.err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", r.err)
	}
	if n := e.queueLen(); n != 0 {
		t.Fatalf("queue length %d after cancel", n)
	}
	if starts, _ := e.ctl["kokoro"].count(); starts != 0 {
		t.Fatalf("kokoro started %d times", starts)
	}
}

func TestBrokerQueueTimeout(t *testing.T) {
	e := newBrokerEnv(t, func(u *UnitConfig) { u.QueueTimeout = 35 * time.Second })
	w := wait(t, e.admitAsync(context.Background(), "wan", config.Interactive))
	if w.err != nil {
		t.Fatal(w.err)
	}
	k := e.admitAsync(context.Background(), "kokoro", config.Interactive)
	eventually(t, "kokoro queued", func() bool { return e.queueLen() == 1 })
	e.clock.Advance(35 * time.Second)
	r := wait(t, k)
	var rej *Rejection
	if !errors.As(r.err, &rej) || rej.Status != http.StatusServiceUnavailable || rej.RetryAfter <= 0 {
		t.Fatalf("err = %v, want 503 with RetryAfter", r.err)
	}
}

func TestBrokerNeverFits(t *testing.T) {
	e := newBrokerEnv(t, func(u *UnitConfig) {
		if u.Name == "wan" {
			u.VRAMMiB = 24100 // above total − reserve_mib
		}
	})
	_, err := e.b.Admit(context.Background(), Request{Service: "wan"})
	var rej *Rejection
	if !errors.As(err, &rej) || rej.Status != http.StatusInsufficientStorage {
		t.Fatalf("err = %v, want 507", err)
	}
}

func TestBrokerStartFailure(t *testing.T) {
	e := newBrokerEnv(t, nil)
	e.ctl["wan"].startErr = errors.New("no such container")
	r := wait(t, e.admitAsync(context.Background(), "wan", config.Interactive))
	var rej *Rejection
	if !errors.As(r.err, &rej) || rej.Status != http.StatusBadGateway {
		t.Fatalf("err = %v, want 502", r.err)
	}
	st := e.b.Status()
	if st.GPU.HeadroomMiB != capaMiB {
		t.Fatalf("headroom %d after start failure, want %d", st.GPU.HeadroomMiB, capaMiB)
	}
	if s := e.state("wan"); s != "stopped" {
		t.Fatalf("wan state %q", s)
	}
}

func TestBrokerSetBusyAndIdleStop(t *testing.T) {
	e := newBrokerEnv(t, func(u *UnitConfig) { u.IdleStopAfter = 10 * time.Minute })
	r := wait(t, e.admitAsync(context.Background(), "speaker", config.Interactive))
	if r.err != nil {
		t.Fatal(r.err)
	}
	r.t.Release()
	e.b.SetBusy("speaker", true)
	e.clock.Advance(20 * time.Minute)
	if s := e.state("speaker"); s != "busy" {
		t.Fatalf("speaker state %q", s)
	}
	e.b.SetBusy("speaker", false)
	e.clock.Advance(10 * time.Minute)
	eventually(t, "speaker idle-stopped", func() bool { return e.state("speaker") == "stopped" })
}

func TestBrokerUpgradeDoesNotCountAsBusy(t *testing.T) {
	e := newBrokerEnv(t, func(u *UnitConfig) { u.Grace = 0 })
	r := wait(t, e.admitAsync(context.Background(), "a1111", config.Interactive))
	r.t.Release()
	tk, err := e.b.Admit(context.Background(), Request{Service: "a1111", Upgrade: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tk.Release()
	if s := e.state("a1111"); s != "idle" {
		t.Fatalf("a1111 state %q with only an upgraded connection", s)
	}
}

func TestUnitsFromConfig(t *testing.T) {
	cfg, err := config.Parse([]byte(`
services:
  whisper:
    listen: ":8001"
    upstream: "http://whisper:8000"
    lifecycle: { driver: docker, container: whisper-api }
    vram_mib: 5500
    queue_timeout: 35s
    pin: true
`))
	if err != nil {
		t.Fatal(err)
	}
	us := UnitsFromConfig(cfg)
	want := UnitConfig{Name: "whisper", Listen: ":8001", VRAMMiB: 5500, Pin: true, QueueTimeout: 35 * time.Second,
		IdleStopAfter: config.DefaultIdleStopAfter, Grace: config.DefaultBusyGrace, StartTimeout: config.DefaultStartTimeout}
	if len(us) != 1 || us[0] != want {
		t.Fatalf("units = %+v", us)
	}
}

// gpusched-ckd: a light request to a running unit returns at once, even while
// a full request for the same unit waits, and leaves the unit idle.
func TestBrokerLightPassesThrough(t *testing.T) {
	e := newBrokerEnv(t, nil)
	ctx := context.Background()
	w := wait(t, e.admitAsync(ctx, "wan", config.Batch))
	if w.err != nil {
		t.Fatal(w.err)
	}
	e.view.set("wan", 17170)
	w.t.Release()
	e.clock.Advance(2 * time.Minute) // wan idle
	a := wait(t, e.admitAsync(ctx, "a1111", config.Batch))
	if a.err != nil {
		t.Fatal(a.err)
	}
	e.view.set("a1111", 2874)
	job := e.admitAsync(ctx, "wan", config.Batch)
	eventually(t, "wan job queued", func() bool { return e.queueLen() == 1 })

	tk, err := e.b.Admit(ctx, Request{Service: "wan", Priority: config.Batch, Light: true})
	if err != nil {
		t.Fatal(err)
	}
	tk.Release()
	tk.Release()
	if st := e.state("wan"); st != "idle" {
		t.Fatalf("wan state = %s, want idle", st)
	}
	for _, s := range e.b.Status().Services {
		if s.Name == "wan" && s.InFlight != 0 {
			t.Fatalf("wan in flight = %d", s.InFlight)
		}
	}
	notYet(t, job)
	a.t.Release()
	e.clock.Advance(61 * time.Second) // a1111 grace ends: evicted, wan job fits
	if r := wait(t, job); r.err != nil {
		t.Fatal(r.err)
	}
}
