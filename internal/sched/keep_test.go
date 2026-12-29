package sched

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
)

const keepMiB = 4500 // what a whisper reload reserves; it holds 4212

func keepWhisper(u *UnitConfig) {
	if u.Name == "whisper" {
		u.Keep = &KeepConfig{Settle: 30 * time.Second, VRAMMiB: keepMiB}
		u.IdleStopAfter = 0
	}
}

func (s *sim) mustStarts(want ...string) {
	s.t.Helper()
	if !slices.Equal(s.starts, want) {
		s.t.Fatalf("%s: starts %v, want %v", s.now.Sub(t0), s.starts, want)
	}
}

func (s *sim) mustUnloads(want ...string) {
	s.t.Helper()
	if !slices.Equal(s.unloads, want) {
		s.t.Fatalf("%s: unloads %v, want %v", s.now.Sub(t0), s.unloads, want)
	}
}

// keepLoaded returns a sim whose keep_loaded whisper has been loaded.
func keepLoaded(t *testing.T) *sim {
	t.Helper()
	s := newSim(t, testUnits(keepWhisper))
	s.eval()
	s.advance(30 * time.Second)
	s.settle()
	s.mustStarts("whisper")
	return s
}

func TestKeepLoadedAtStart(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.eval()
	if got, want := s.c.NextWake(s.now), t0.Add(30*time.Second); !got.Equal(want) {
		t.Fatalf("NextWake = %v, want the settle time %v", got, want)
	}
	s.advance(29 * time.Second)
	s.mustStarts()
	s.advance(time.Second)
	s.mustStarts("whisper")
	if r := s.c.reserved(s.c.units["whisper"], s.now, s.snap()); r != keepMiB {
		t.Fatalf("a reload reserves %d, want %d", r, keepMiB)
	}
	s.settle()
	if s.c.Busy(s.now, "whisper") {
		t.Fatal("a reload must not leave the unit in grace")
	}
	s.advance(5 * time.Hour)
	s.mustStarts("whisper")
	s.mustUnloads()
}

func TestKeepLoadedReturnsAfterJob(t *testing.T) {
	s := keepLoaded(t)
	id := s.run("wan")
	s.mustUnloads("whisper")
	s.advance(10 * time.Minute)
	s.done(id)
	// wan stays loaded until its idle stop: no room, and it is not evicted.
	s.advance(29 * time.Minute)
	s.mustUnloads("whisper")
	s.advance(2 * time.Minute)
	s.mustUnloads("whisper", "wan")
	s.settle()
	s.advance(29 * time.Second)
	s.mustStarts("whisper", "wan")
	s.advance(time.Second)
	s.mustStarts("whisper", "wan", "whisper")
}

func TestKeepLoadedStaysBesideSmallJobs(t *testing.T) {
	s := keepLoaded(t)
	s.done(s.run("ace")) // 18356 + 4212 fits
	s.done(s.run("kokoro"))
	s.mustUnloads()
}

// Room for what the unit holds idle is not enough: loading takes more.
func TestReloadNeedsRoomToLoad(t *testing.T) {
	const loadMiB = 5600
	s := newSim(t, testUnits(func(u *UnitConfig) {
		keepWhisper(u)
		if u.Keep != nil {
			u.Keep.VRAMMiB = loadMiB
		}
	}))
	s.load("a1111")
	s.c.lastEndForTest("a1111") // it reserves only what it holds
	s.used["a1111"] += s.c.headroom(s.now, s.snap()) - (loadMiB - 1)
	s.starts = nil // a1111's own
	s.eval()
	s.advance(5 * time.Minute)
	s.mustStarts()
	s.used["a1111"]--
	s.eval()
	s.advance(30 * time.Second)
	s.mustStarts("whisper")
	s.mustUnloads()
}

func TestKeepLoadedNoReloadBetweenJobs(t *testing.T) {
	s := keepLoaded(t)
	id := s.run("wan")
	for range 5 {
		s.done(id)
		s.c.lastEndForTest("wan")
		if err := s.c.Unload(s.now, "wan", s.snap()); err != nil {
			t.Fatal(err)
		}
		s.eval()
		s.settle()
		s.advance(20 * time.Second) // shorter than the settle time
		id = s.run("wan")
	}
	if slices.Index(s.starts[1:], "whisper") >= 0 {
		t.Fatalf("reloaded between back-to-back jobs: %v", s.starts)
	}
}

// lastEndForTest ends a unit's grace.
func (c *Core) lastEndForTest(unit string) { c.units[unit].lastEnd = time.Time{} }

func TestKeepLoadedEvictedLast(t *testing.T) {
	s := keepLoaded(t)
	s.load("kokoro")
	s.load("speaker")
	s.load("a1111")
	s.advance(2 * time.Minute)
	// whisper is the least recently used, but the others make enough room.
	s.used["a1111"] = 6000
	s.req("ace", config.Interactive)
	if slices.Contains(s.unloads, "whisper") {
		t.Fatalf("unloads %v: whisper went before idle units", s.unloads)
	}
}

func TestReloadAbortedByJob(t *testing.T) {
	for _, prio := range []config.Priority{config.Interactive, config.Batch} {
		s := newSim(t, testUnits(keepWhisper))
		s.eval()
		s.advance(30 * time.Second)
		s.mustStarts("whisper")
		s.used["whisper"] = 1500 // half way
		id := s.req("wan", prio)
		s.mustUnloads("whisper")
		s.mustAdmitted(id, false)
		s.c.StartDone(s.now, "whisper", nil) // late: ignored
		if p := s.c.Phase("whisper"); p != Unloading {
			t.Fatalf("phase %v after a late StartDone", p)
		}
		s.settle()
		s.mustAdmitted(id, true)
	}
}

func TestSmallJobRunsDuringReload(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.eval()
	s.advance(30 * time.Second)
	s.req("kokoro", config.Interactive)
	s.mustUnloads()
	s.mustStarts("whisper", "kokoro")
}

func TestRequestJoinsReload(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.eval()
	s.advance(30 * time.Second)
	id := s.req("whisper", config.Interactive)
	s.req("wan", config.Interactive) // must not abort it now
	s.mustUnloads()
	s.ready("whisper", nil)
	s.mustAdmitted(id, true)
	s.mustStarts("whisper")
}

func TestReloadFailureBacksOff(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.eval()
	s.advance(30 * time.Second)
	s.ready("whisper", errors.New("boom"))
	s.advance(59 * time.Second)
	s.advance(time.Second) // retry allowed: settle starts
	s.mustStarts("whisper")
	s.advance(30 * time.Second)
	s.mustStarts("whisper", "whisper")
	s.ready("whisper", errors.New("boom"))
	s.advance(119 * time.Second)
	s.advance(30 * time.Second)
	s.mustStarts("whisper", "whisper")
	s.advance(31 * time.Second)
	s.mustStarts("whisper", "whisper", "whisper")
	// Requests still start it at once, whatever the backoff says.
	s.ready("whisper", errors.New("boom"))
	s.run("whisper")
}

// A busy signal seen during a start that failed must not mark the unit busy
// for its next start.
func TestFailedStartClearsBusySignal(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.req("whisper", config.Interactive)
	s.c.SetBusy(s.now, "whisper", true)
	s.ready("whisper", errors.New("boom"))
	s.advance(2 * time.Minute)
	s.settle()
	s.advance(2 * time.Minute)
	if s.c.Busy(s.now, "whisper") {
		t.Fatal("busy after a failed start")
	}
}

func TestColdRunningUnitIsWarmed(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.c.SetRunning(s.now, "whisper", true) // container up, model not loaded
	s.eval()
	s.advance(30 * time.Second)
	s.mustStarts("whisper")
	s.settle()
	s.advance(time.Hour)
	s.mustStarts("whisper")
	s.used["whisper"] = 0 // it dropped its model by itself
	s.eval()
	s.advance(30 * time.Second)
	s.mustStarts("whisper", "whisper")
}

func TestLoadedUnitIsNotReloaded(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.c.SetRunning(s.now, "whisper", true)
	s.used["whisper"] = 4212
	s.eval()
	s.advance(time.Hour)
	s.mustStarts()
}

func TestManualUnloadHoldsUntilUsed(t *testing.T) {
	s := keepLoaded(t)
	if err := s.c.Unload(s.now, "whisper", s.snap()); err != nil {
		t.Fatal(err)
	}
	s.eval()
	s.settle()
	s.advance(time.Hour)
	s.mustStarts("whisper")
	s.done(s.run("whisper"))
	s.done(s.run("wan")) // evicts it: kept again since the request
	s.advance(31 * time.Minute)
	s.settle()
	s.advance(30 * time.Second)
	s.mustStarts("whisper", "whisper", "wan", "whisper")
}

func TestManualUnloadDuringReload(t *testing.T) {
	s := newSim(t, testUnits(keepWhisper))
	s.eval()
	s.advance(30 * time.Second)
	if err := s.c.Unload(s.now, "whisper", s.snap()); err != nil {
		t.Fatal(err)
	}
	s.eval()
	s.settle()
	s.advance(time.Hour)
	s.mustStarts("whisper")
}

// A unit that holds nothing is not evicted: it would free nothing.
func TestEmptyUnitIsNotEvicted(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("whisper")
	s.used["whisper"] = 0
	s.load("a1111")
	s.advance(2 * time.Minute)
	s.used["a1111"] = 6000
	s.req("ace", config.Interactive)
	s.mustUnloads("a1111")
}

// blockingWarm is a Control whose Warm blocks until it is cancelled or let go.
type blockingWarm struct {
	*fakeControl
	mu     sync.Mutex
	events []string
	warmed chan struct{}
	err    error
}

func (w *blockingWarm) add(e string) { w.mu.Lock(); w.events = append(w.events, e); w.mu.Unlock() }
func (w *blockingWarm) log() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.events)
}

func (w *blockingWarm) Start(ctx context.Context) error {
	w.add("start")
	return w.fakeControl.Start(ctx)
}

func (w *blockingWarm) Warm(ctx context.Context) error {
	w.add("warm")
	select {
	case <-w.warmed:
		return w.err
	case <-ctx.Done():
		w.add("cancelled")
		return ctx.Err()
	}
}

func (w *blockingWarm) Unload(ctx context.Context) error {
	w.add("unload")
	return w.fakeControl.Unload(ctx)
}

func keepBroker(t *testing.T, started func(string, error)) (*brokerEnv, *blockingWarm) {
	e := newBrokerEnvHooks(t, keepWhisper, Hooks{StartDone: started})
	w := &blockingWarm{fakeControl: e.ctl["whisper"], warmed: make(chan struct{})}
	e.b.mu.Lock()
	e.b.opt.Controls["whisper"] = w
	e.b.mu.Unlock()
	e.b.Refresh()
	e.clock.Advance(30 * time.Second)
	eventually(t, "the reload to warm the unit", func() bool { return slices.Contains(w.log(), "warm") })
	return e, w
}

func TestBrokerReloadWarms(t *testing.T) {
	e, w := keepBroker(t, nil)
	ch := e.admitAsync(context.Background(), "whisper", config.Interactive)
	notYet(t, ch) // the model is not in yet
	close(w.warmed)
	if r := wait(t, ch); r.err != nil {
		t.Fatal(r.err)
	} else {
		r.t.Release()
	}
}

// A request that joined a reload is served even if warming failed: the
// service runs and will load its model for the request, as without a reload.
func TestBrokerWarmFailureStillServes(t *testing.T) {
	e, w := keepBroker(t, nil)
	ch := e.admitAsync(context.Background(), "whisper", config.Interactive)
	notYet(t, ch)
	w.err = errors.New("boom")
	close(w.warmed)
	if r := wait(t, ch); r.err != nil {
		t.Fatal(r.err)
	} else {
		r.t.Release()
	}
}

func TestBrokerJobCancelsReload(t *testing.T) {
	var mu sync.Mutex
	var failed []string
	e, w := keepBroker(t, func(unit string, err error) {
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			failed = append(failed, unit)
		}
	})
	r := wait(t, e.admitAsync(context.Background(), "wan", config.Interactive))
	if r.err != nil {
		t.Fatal(r.err)
	}
	r.t.Release()
	if got, want := w.log(), []string{"start", "warm", "cancelled", "unload"}; !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(failed) > 0 {
		t.Fatalf("a given-up reload was reported as a failed start: %v", failed)
	}
}
