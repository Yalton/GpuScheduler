package sched

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"gpusched/internal/config"
)

// VRAMView is the scheduler's view of the GPU. The caller samples NVML and
// attributes memory to units; Snapshot returns the latest reading. Call
// Broker.Refresh after each new sample so a drop in foreign or unit memory
// re-evaluates the queue.
type VRAMView interface {
	Snapshot() VRAMSnapshot
}

// Control starts and unloads one unit.
type Control interface {
	// Start starts the unit (a no-op if it is already running).
	Start(ctx context.Context) error
	// WaitReady returns once the unit answers its ready check.
	WaitReady(ctx context.Context) error
	// Unload runs the unit's unload actions and returns once the VRAM is
	// released, as seen by VRAMView, or fails.
	Unload(ctx context.Context) error
}

// Parker is implemented by a Control whose Unload may free the VRAM with an
// http action and leave the unit's process running, with unload actions
// still to run (ComfyUI: /free, then stop). After a successful Unload the
// broker asks Parked; if true the unit is parked: stopped for admission, but
// a later idle stop, eviction or manual unload calls Unload again, which
// must then run the remaining actions (gpusched-v4a).
type Parker interface {
	Parked() bool
}

// Clock is time for the broker; tests use a fake.
type Clock interface {
	Now() time.Time
	// AfterFunc calls f in its own goroutine after d. stop cancels it.
	AfterFunc(d time.Duration, f func()) (stop func() bool)
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
func (realClock) AfterFunc(d time.Duration, f func()) func() bool {
	return time.AfterFunc(d, f).Stop
}

// RealClock is the wall clock.
var RealClock Clock = realClock{}

// DefaultUnloadTimeout bounds one Unload call.
const DefaultUnloadTimeout = 2 * time.Minute

// Options configures a Broker.
type Options struct {
	ReserveMiB    int
	Units         []UnitConfig
	View          VRAMView
	Controls      map[string]Control // by unit name
	Clock         Clock              // default RealClock
	UnloadTimeout time.Duration      // default DefaultUnloadTimeout
	Log           *slog.Logger
	Hooks         Hooks
}

// Hooks observe the broker (metrics, footprint learning). Every field is
// optional. They are called with the broker's lock held, so they must be
// quick and must not call the Broker.
type Hooks struct {
	// Decision sees every decision, including the 404 and 507 answered on
	// arrival (Kind DecideReject with Unit set to the requested unit).
	Decision func(d Decision)
	// Busy sees each unit's busy transitions (requests in flight, the busy
	// probe, and busy.grace after both).
	Busy func(unit string, busy bool)
	// StartDone and UnloadDone see the end of each start and unload.
	StartDone  func(unit string, err error)
	UnloadDone func(unit, reason string, err error)
}

type result struct {
	ticket Ticket
	err    error
}

type waiter struct {
	ch      chan result
	upgrade bool
}

// Broker is the Scheduler: Core plus blocking admission, a timer for queue
// timeouts, aging, grace and idle stop, and goroutines for starts and unloads.
type Broker struct {
	mu      sync.Mutex
	core    *Core
	opt     Options
	units   map[string]UnitConfig
	waiters map[uint64]*waiter
	stop    func() bool
	wakeAt  time.Time
	closed  bool
	wg      sync.WaitGroup
	busy    map[string]bool         // last busy state reported to Hooks.Busy
	unloads map[string][]chan error // Unload callers waiting, by unit
	reloads map[string]*reload      // keep_loaded reloads in progress, by unit
}

var _ Scheduler = (*Broker)(nil)

// NewBroker builds a Broker. Every unit must have a Control.
func NewBroker(opt Options) *Broker {
	if opt.Clock == nil {
		opt.Clock = RealClock
	}
	if opt.UnloadTimeout <= 0 {
		opt.UnloadTimeout = DefaultUnloadTimeout
	}
	if opt.Log == nil {
		opt.Log = slog.New(slog.DiscardHandler)
	}
	b := &Broker{
		core:    NewCore(opt.ReserveMiB, opt.Units),
		opt:     opt,
		units:   map[string]UnitConfig{},
		waiters: map[uint64]*waiter{},
		busy:    map[string]bool{},
		unloads: map[string][]chan error{},
		reloads: map[string]*reload{},
	}
	for _, u := range opt.Units {
		b.units[u.Name] = u
	}
	return b
}

// Admit blocks until the request is admitted, rejected (*Rejection) or ctx
// ends (ctx.Err(); the request leaves the queue).
func (b *Broker) Admit(ctx context.Context, req Request) (Ticket, error) {
	if err := ctx.Err(); err != nil {
		return Ticket{}, err
	}
	b.mu.Lock()
	now := b.opt.Clock.Now()
	id, rej := b.core.Enqueue(now, b.opt.View.Snapshot(), req)
	if rej != nil {
		if h := b.opt.Hooks.Decision; h != nil {
			h(Decision{Kind: DecideReject, Unit: UnitKey(req.Service, req.Model), Rejection: rej})
		}
		b.mu.Unlock()
		b.opt.Log.Info("rejected", "service", req.Service, "model", req.Model, "status", rej.Status, "reason", rej.Reason)
		return Ticket{}, rej
	}
	w := &waiter{ch: make(chan result, 1), upgrade: req.Upgrade}
	b.waiters[id] = w
	b.evaluateLocked()
	b.mu.Unlock()

	select {
	case r := <-w.ch:
		return r.ticket, r.err
	case <-ctx.Done():
	}
	b.mu.Lock()
	if b.core.Cancel(b.opt.Clock.Now(), id) {
		delete(b.waiters, id)
		b.evaluateLocked()
		b.mu.Unlock()
		return Ticket{}, ctx.Err()
	}
	b.mu.Unlock()
	// Decided just as ctx ended: give back an admission nobody will use.
	if r := <-w.ch; r.err == nil {
		r.ticket.Release()
	}
	return Ticket{}, ctx.Err()
}

// Status reports the GPU, units and queue.
func (b *Broker) Status() Status {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.core.Status(b.opt.Clock.Now(), b.opt.View.Snapshot())
}

// Refresh re-evaluates after a new VRAM sample (for example, foreign VRAM
// dropped).
func (b *Broker) Refresh() { b.locked(func(time.Time) {}) }

// SetBusy is the external busy signal for a unit (busy.probe, bead .5).
func (b *Broker) SetBusy(unit string, busy bool) {
	b.locked(func(now time.Time) { b.core.SetBusy(now, unit, busy) })
}

// SetLearnedPeak sets a unit's learned peak in MiB (bead .7).
func (b *Broker) SetLearnedPeak(unit string, mib int) {
	b.locked(func(time.Time) { b.core.SetLearnedPeak(unit, mib) })
}

// SetRunning reconciles whether a unit is running (startup and periodic
// reconciliation, bead .8).
func (b *Broker) SetRunning(unit string, running bool) {
	b.locked(func(now time.Time) { b.core.SetRunning(now, unit, running) })
}

// SetParked reconciles whether a stopped unit is parked (its process still
// runs after an http unload action). See Parker.
func (b *Broker) SetParked(unit string, parked bool) {
	b.locked(func(time.Time) { b.core.SetParked(unit, parked) })
}

// AddUnit adds a unit at run time with its Control (internal/models: a model
// first seen in a request or in /api/ps). It returns false, and changes
// nothing, if the unit exists.
func (b *Broker) AddUnit(u UnitConfig, ctl Control) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.core.AddUnit(u) {
		return false
	}
	b.units[u.Name] = u
	controls := make(map[string]Control, len(b.opt.Controls)+1)
	for k, v := range b.opt.Controls {
		controls[k] = v
	}
	controls[u.Name] = ctl
	b.opt.Controls = controls
	return true
}

// HasUnit reports whether a unit exists.
func (b *Broker) HasUnit(name string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.core.HasUnit(name)
}

// Stopped reports whether unit is stopped and not parked (its process is not
// running).
func (b *Broker) Stopped(unit string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.core.Stopped(unit)
}

// Unload unloads a unit by hand (admin API) and waits until the unload has
// finished. It fails with ErrUnknownUnit, ErrBusy or ErrNotLoaded (starting),
// returns nil at once for a stopped unit that is not parked, and joins an unload already in
// progress.
func (b *Broker) Unload(ctx context.Context, unit string) error {
	b.mu.Lock()
	snap := b.opt.View.Snapshot()
	if b.core.Phase(unit) != Unloading { // else join the unload in progress
		err := b.core.Unload(b.opt.Clock.Now(), unit, snap)
		if err != nil || b.core.Phase(unit) == Stopped {
			b.mu.Unlock()
			return err
		}
	}
	ch := make(chan error, 1)
	b.unloads[unit] = append(b.unloads[unit], ch)
	b.evaluateLocked()
	b.mu.Unlock()
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops the timer and waits for start and unload goroutines.
func (b *Broker) Close() {
	b.mu.Lock()
	b.closed = true
	if b.stop != nil {
		b.stop()
	}
	for _, r := range b.reloads {
		r.cancel() // nobody waits for them
	}
	b.mu.Unlock()
	b.wg.Wait()
}

func (b *Broker) locked(f func(now time.Time)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	f(b.opt.Clock.Now())
	b.evaluateLocked()
}

func (b *Broker) evaluateLocked() {
	now := b.opt.Clock.Now()
	for _, d := range b.core.Evaluate(now, b.opt.View.Snapshot()) {
		switch d.Kind {
		case DecideAdmit:
			if w := b.waiters[d.ID]; w != nil {
				delete(b.waiters, d.ID)
				t := Ticket{Waited: d.Waited, Release: func() {}} // light: nothing to release
				if !d.Light {
					t = b.ticket(d.Unit, w.upgrade, d.Waited)
				}
				w.ch <- result{ticket: t}
			}
		case DecideReject:
			if w := b.waiters[d.ID]; w != nil {
				delete(b.waiters, d.ID)
				b.opt.Log.Info("rejected", "unit", d.Unit, "status", d.Rejection.Status, "reason", d.Rejection.Reason)
				w.ch <- result{err: d.Rejection}
			}
		case DecideStart:
			b.opt.Log.Info("start", "unit", d.Unit, "reason", d.Reason, "need_mib", d.NeedMiB, "headroom_mib", d.HeadroomMiB)
			if d.Reason == ReasonKeep {
				b.startReloadLocked(d.Unit)
			} else {
				b.spawn(func() { b.runStart(d.Unit) })
			}
		case DecideEndGrace:
			b.opt.Log.Info("grace ended", "unit", d.Unit, "for", d.For, "used_mib", d.UsedMiB,
				"need_mib", d.NeedMiB, "headroom_mib", d.HeadroomMiB)
		case DecideUnload:
			b.opt.Log.Info("unload", "unit", d.Unit, "reason", d.Reason, "used_mib", d.UsedMiB,
				"for", d.For, "need_mib", d.NeedMiB, "headroom_mib", d.HeadroomMiB)
			b.spawn(func() { b.runUnload(d.Unit, d.Reason) })
		}
		if d.Kind == DecideAdmit && d.Light {
			b.opt.Log.Debug("passthrough", "unit", d.Unit)
		} else if d.Kind == DecideAdmit {
			b.opt.Log.Info("admit", "unit", d.Unit, "waited_ms", d.Waited.Milliseconds(),
				"need_mib", d.NeedMiB, "headroom_mib", d.HeadroomMiB)
		}
		if h := b.opt.Hooks.Decision; h != nil {
			h(d)
		}
	}
	b.reportBusyLocked(now)
	b.rearmLocked(now)
}

// reportBusyLocked calls Hooks.Busy for every unit whose busy state changed.
func (b *Broker) reportBusyLocked(now time.Time) {
	h := b.opt.Hooks.Busy
	if h == nil {
		return
	}
	for name := range b.units {
		if busy := b.core.Busy(now, name); busy != b.busy[name] {
			b.busy[name] = busy
			h(name, busy)
		}
	}
}

func (b *Broker) spawn(f func()) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		f()
	}()
}

func (b *Broker) rearmLocked(now time.Time) {
	next := b.core.NextWake(now)
	if b.closed || next.Equal(b.wakeAt) {
		return
	}
	if b.stop != nil {
		b.stop()
		b.stop = nil
	}
	b.wakeAt = next
	if next.IsZero() {
		return
	}
	b.stop = b.opt.Clock.AfterFunc(next.Sub(now), func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.wakeAt.Equal(next) {
			b.wakeAt, b.stop = time.Time{}, nil
		}
		b.evaluateLocked()
	})
}

func (b *Broker) ticket(unit string, upgrade bool, waited time.Duration) Ticket {
	var once sync.Once
	return Ticket{Waited: waited, Release: func() {
		once.Do(func() {
			b.locked(func(now time.Time) { b.core.Release(now, unit, upgrade) })
		})
	}}
}

// control returns a unit's Control and config; AddUnit may run concurrently.
func (b *Broker) control(unit string) (Control, UnitConfig) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.opt.Controls[unit], b.units[unit]
}

func startTimeout(cfg UnitConfig) time.Duration {
	if cfg.StartTimeout <= 0 {
		return config.DefaultStartTimeout
	}
	return cfg.StartTimeout
}

func startAndWait(ctx context.Context, ctl Control, unit string) error {
	if ctl == nil {
		return errNoControl(unit)
	}
	if err := ctl.Start(ctx); err != nil {
		return err
	}
	return ctl.WaitReady(ctx)
}

func (b *Broker) runStart(unit string) {
	ctl, cfg := b.control(unit)
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout(cfg))
	defer cancel()
	err := startAndWait(ctx, ctl, unit)
	if err != nil {
		b.opt.Log.Warn("start failed", "unit", unit, "err", err)
	} else {
		b.opt.Log.Info("started", "unit", unit)
	}
	b.locked(func(now time.Time) {
		b.core.StartDone(now, unit, err)
		if h := b.opt.Hooks.StartDone; h != nil {
			h(unit, err)
		}
	})
}

func (b *Broker) runUnload(unit, reason string) {
	b.abortReload(unit)
	ctl, _ := b.control(unit)
	ctx, cancel := context.WithTimeout(context.Background(), b.opt.UnloadTimeout)
	defer cancel()
	err := errNoControl(unit)
	parked := false
	if ctl != nil {
		err = ctl.Unload(ctx)
		if p, ok := ctl.(Parker); ok && err == nil {
			parked = p.Parked()
		}
	}
	if err != nil {
		b.opt.Log.Warn("unload failed", "unit", unit, "reason", reason, "err", err)
	} else {
		b.opt.Log.Info("unloaded", "unit", unit, "reason", reason, "used_mib", b.opt.View.Snapshot().UsedMiB[unit], "parked", parked)
	}
	b.locked(func(now time.Time) {
		b.core.UnloadDone(now, unit, err)
		if parked {
			b.core.SetParked(unit, true)
		}
		if h := b.opt.Hooks.UnloadDone; h != nil {
			h(unit, reason, err)
		}
		for _, ch := range b.unloads[unit] {
			ch <- err
		}
		delete(b.unloads, unit)
	})
}

type noControlError string

func (e noControlError) Error() string { return "no control for unit " + string(e) }

func errNoControl(unit string) error { return noControlError(unit) }
