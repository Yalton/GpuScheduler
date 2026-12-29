package sched

import (
	"time"

	"gpusched/internal/config"
)

// ReasonKeep is the Reason of a DecideStart that no request asked for: a
// keep_loaded unit is loaded again.
const ReasonKeep = "keep_loaded"

// A failed reload is tried again after KeepRetryMin, doubling up to
// KeepRetryMax.
const (
	KeepRetryMin = time.Minute
	KeepRetryMax = 30 * time.Minute
)

// KeepConfig is a unit's keep_loaded setting.
type KeepConfig struct {
	Settle  time.Duration // how long there must be room, with nothing queued
	VRAMMiB int           // what a reload reserves; 0 = the unit's peak
}

func keepConfig(s *config.Service) *KeepConfig {
	if s.KeepLoaded == nil || s.Models != nil {
		return nil
	}
	return &KeepConfig{Settle: dur(s.KeepLoaded.Settle), VRAMMiB: s.KeepLoaded.VRAMMiB}
}

// keepState is the keep_loaded side of a unit. A service may load its model
// only on the first request, so "running" and "loaded" differ: warm says the
// model is in, as far as the scheduler can tell.
type keepState struct {
	warm bool
	// hot: warm, and seen holding VRAM. A hot unit that holds nothing any
	// more has dropped its model by itself.
	hot bool
	// reloading: the start in progress is a reload. It stays set while an
	// aborted reload is being unloaded.
	reloading bool
	held      bool      // unloaded by hand: stays out until its next request
	due       time.Time // when to reload, if it stays possible; zero = it is not
	fails     int
	retryAt   time.Time
}

func (k *keepState) loaded()   { k.warm, k.fails, k.retryAt = true, 0, time.Time{} }
func (k *keepState) unloaded() { k.warm, k.hot = false, false }

func (k *keepState) failed(now time.Time) {
	k.warm = false
	k.retryAt = now.Add(min(KeepRetryMin<<min(k.fails, 10), KeepRetryMax))
	k.fails++
}

func (k *keepState) wakes(cfg *KeepConfig) []time.Time {
	if cfg == nil {
		return nil
	}
	return []time.Time{k.due, k.retryAt}
}

// observeKeep updates warm from what the unit holds: half of what it holds when
// loaded counts as loaded, whoever loaded it.
func (u *unitState) observeKeep(usedMiB, wantMiB int) {
	k := &u.keep
	switch {
	case u.phase != Loaded:
	case usedMiB > 0 && 2*usedMiB >= wantMiB:
		k.warm, k.hot = true, true
	case usedMiB == 0 && k.hot && !u.active():
		k.unloaded()
	}
}

// abortable: a reload in progress that no request waits for.
func (u *unitState) abortable() bool {
	return u.phase == Starting && u.keep.reloading && len(u.waiters) == 0 && u.inFlight == 0
}

// evictGain is what unloading o gives back: what it holds, or for a reload in
// progress its reservation.
func (c *Core) evictGain(o *unitState, now time.Time, s VRAMSnapshot) int {
	if o.abortable() {
		return c.reserved(o, now, s)
	}
	return used(o, s)
}

// reload starts keep_loaded units that are not loaded. It takes only free
// VRAM: it never evicts a unit or ends a grace. It waits until nothing is
// queued and no unit is starting or unloading, and until that and the room
// have lasted for the settle time, so back-to-back jobs do not make the unit
// go in and out. A job that arrives during the reload aborts it if it needs
// the room (evictable).
func (c *Core) reload(now time.Time, s VRAMSnapshot) {
	quiet := len(c.queue) == 0
	for _, n := range c.order {
		if p := c.units[n].phase; p == Starting || p == Unloading {
			quiet = false
		}
	}
	for _, n := range c.order {
		u := c.units[n]
		k := &u.keep
		if u.cfg.Keep == nil {
			continue
		}
		want := c.jobPeakMiB(u, u.cfg.Keep.VRAMMiB, s)
		u.observeKeep(used(u, s), want)
		need, room := max(0, want-used(u, s)), c.headroom(now, s)
		out := u.phase == Stopped || (u.phase == Loaded && !k.warm && !u.busy(now))
		if !quiet || !out || k.held || now.Before(k.retryAt) || need > room {
			k.due = time.Time{}
			continue
		}
		if k.due.IsZero() {
			k.due = now.Add(u.cfg.Keep.Settle)
		}
		if now.Before(k.due) {
			continue
		}
		k.due = time.Time{}
		k.reloading = true
		u.phase = Starting
		u.jobPeak = u.cfg.Keep.VRAMMiB
		quiet = false // one at a time
		c.out = append(c.out, Decision{Kind: DecideStart, Unit: n, Reason: ReasonKeep, NeedMiB: need, HeadroomMiB: room})
	}
}

// KeepFailed reports that a unit started for a reload but its model could not
// be loaded. The unit stays as it is and the reload is tried again later.
// Call it right after StartDone.
func (c *Core) KeepFailed(now time.Time, unit string) {
	if u := c.units[unit]; u != nil {
		u.keep.failed(now)
	}
}
