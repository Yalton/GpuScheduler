package sched

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
)

type hookLog struct {
	mu        sync.Mutex
	busy      []string
	decisions []Decision
	starts    []string
	unloads   []string
}

func (h *hookLog) hooks() Hooks {
	return Hooks{
		Decision: func(d Decision) { h.mu.Lock(); h.decisions = append(h.decisions, d); h.mu.Unlock() },
		Busy: func(unit string, busy bool) {
			h.mu.Lock()
			defer h.mu.Unlock()
			if busy {
				h.busy = append(h.busy, "+"+unit)
			} else {
				h.busy = append(h.busy, "-"+unit)
			}
		},
		StartDone: func(unit string, err error) { h.mu.Lock(); h.starts = append(h.starts, unit); h.mu.Unlock() },
		UnloadDone: func(unit, reason string, err error) {
			h.mu.Lock()
			h.unloads = append(h.unloads, unit+":"+reason)
			h.mu.Unlock()
		},
	}
}

func (h *hookLog) get() ([]string, []Decision, []string, []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.busy...), append([]Decision(nil), h.decisions...),
		append([]string(nil), h.starts...), append([]string(nil), h.unloads...)
}

func TestHooksBusyTransitionsIncludeGrace(t *testing.T) {
	var h hookLog
	e := newBrokerEnvHooks(t, nil, h.hooks())
	r := wait(t, e.admitAsync(context.Background(), "kokoro", config.Interactive))
	if r.err != nil {
		t.Fatal(r.err)
	}
	busy, _, starts, _ := h.get()
	if len(busy) != 1 || busy[0] != "+kokoro" || len(starts) != 1 {
		t.Fatalf("busy = %v, starts = %v", busy, starts)
	}
	r.t.Release()
	if busy, _, _, _ := h.get(); len(busy) != 1 {
		t.Fatalf("busy ended before grace: %v", busy)
	}
	e.clock.Advance(61 * time.Second)
	if busy, _, _, _ := h.get(); len(busy) != 2 || busy[1] != "-kokoro" {
		t.Fatalf("busy = %v, want -kokoro after grace", busy)
	}

	e.b.SetBusy("whisper", true) // probe on a stopped unit: not busy
	e.b.SetRunning("whisper", true)
	e.b.SetBusy("whisper", true)
	if busy, _, _, _ := h.get(); busy[len(busy)-1] != "+whisper" {
		t.Fatalf("busy = %v, want +whisper", busy)
	}
}

func TestHooksEvictionCarriesNumbers(t *testing.T) {
	var h hookLog
	e := newBrokerEnvHooks(t, nil, h.hooks())
	for _, u := range []string{"kokoro", "whisper"} {
		e.b.SetRunning(u, true)
		e.view.set(u, specs[u].held)
	}
	r := wait(t, e.admitAsync(context.Background(), "wan", config.Batch))
	if r.err != nil {
		t.Fatal(r.err)
	}
	r.t.Release()
	_, ds, _, unloads := h.get()
	var evict *Decision
	for i, d := range ds {
		if d.Kind == DecideUnload && d.Unit == "kokoro" {
			evict = &ds[i]
		}
	}
	if evict == nil || evict.Reason != "evict" || evict.For != "wan" || evict.NeedMiB != specs["wan"].peak || evict.UsedMiB != specs["kokoro"].held {
		t.Fatalf("eviction decision = %+v", evict)
	}
	if want := totalMiB - reserveMiB - foreignMiB - specs["kokoro"].held - specs["whisper"].held; evict.HeadroomMiB != want {
		t.Errorf("headroom = %d, want %d", evict.HeadroomMiB, want)
	}
	if len(unloads) != 2 {
		t.Errorf("unloads = %v", unloads)
	}
}

func TestManualUnload(t *testing.T) {
	var h hookLog
	e := newBrokerEnvHooks(t, func(u *UnitConfig) { u.Pin = u.Name == "kokoro" }, h.hooks())
	ctx := context.Background()

	if err := e.b.Unload(ctx, "nope"); !errors.Is(err, ErrUnknownUnit) {
		t.Errorf("unknown: %v", err)
	}
	if err := e.b.Unload(ctx, "kokoro"); err != nil { // stopped: no-op
		t.Errorf("stopped: %v", err)
	}
	if _, u := e.ctl["kokoro"].count(); u != 0 {
		t.Errorf("stopped unit was unloaded")
	}

	r := wait(t, e.admitAsync(ctx, "kokoro", config.Interactive))
	if err := e.b.Unload(ctx, "kokoro"); !errors.Is(err, ErrBusy) {
		t.Errorf("busy: %v", err)
	}
	r.t.Release()
	if err := e.b.Unload(ctx, "kokoro"); !errors.Is(err, ErrBusy) {
		t.Errorf("in grace: %v", err)
	}
	e.clock.Advance(61 * time.Second)

	// Pinned units can be unloaded by hand.
	if err := e.b.Unload(ctx, "kokoro"); err != nil {
		t.Fatalf("idle: %v", err)
	}
	if _, u := e.ctl["kokoro"].count(); u != 1 || e.state("kokoro") != "stopped" {
		t.Errorf("unloads = %d, state %s", u, e.state("kokoro"))
	}
	if _, _, _, unloads := h.get(); len(unloads) != 1 || unloads[0] != "kokoro:manual" {
		t.Errorf("unload hooks = %v", unloads)
	}
}
