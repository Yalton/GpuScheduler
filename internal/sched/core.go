package sched

import (
	"errors"
	"fmt"
	"net/http"
	"sort"
	"time"

	"gpusched/internal/config"
)

// AgeToInteractive is how long a batch request waits before it is ordered as
// interactive (design section 5, fairness).
const AgeToInteractive = 10 * time.Minute

// EvictRetryAfter is how long a unit whose unload failed is left out of
// eviction candidates ("skipped for this round", design section 5).
const EvictRetryAfter = 30 * time.Second

// MaxRetryAfter caps the Retry-After of a queue timeout (gpusched-5lk).
const MaxRetryAfter = 10 * time.Minute

// NeverFitsHold is how long a queued request must stay unable to ever fit,
// with no unload in progress, before it is answered 507 (gpusched-3rl). VRAM
// that an unloaded Ollama model's runner still holds for about a second lands
// on the pinned service unit, so a request that is about to fit can look as
// if it never will.
const NeverFitsHold = 5 * time.Second

// UnfreeableHold is how long a queued head request must stay blocked solely by
// unfreeable VRAM (residual VRAM on stopped non-parked units, or pinned-unit
// usage above its capped peak) with no active/starting/unloading/backoff unit
// in the way before tryHead discounts that unfreeable excess (gpusched-of5).
// Strictly greater than both NeverFitsHold (5 s) and app.DefaultReconcileEvery
// (5 s), so true 507 rejections fire first, departing Ollama runners (~1 s)
// finish freeing memory, and externally started containers are reconciled as
// Loaded before the hold expires.
const UnfreeableHold = 6 * time.Second

// MaxUnfreeableDiscount caps how much unfreeable excess tryHead will ever
// discount after UnfreeableHold (matching app.releasedBelow's 1 GiB residual
// ceiling). Larger unfreeable allocations (e.g. a slow departing Ollama model
// or an externally started container that missed a reconcile tick) represent
// real occupied VRAM and must keep blocking admission rather than risking OOM.
const MaxUnfreeableDiscount = 1024

// jobHistory is how many finished job durations the rolling mean covers.
const jobHistory = 8

// VRAMSnapshot is one reading of the GPU, attributed to units.
type VRAMSnapshot struct {
	TotalMiB   int
	ForeignMiB int
	UsedMiB    map[string]int // by unit name; missing = 0
}

// Phase is a unit's lifecycle state as the scheduler sees it.
type Phase int

const (
	Stopped Phase = iota
	Starting
	Loaded
	Unloading
)

func (p Phase) String() string {
	return [...]string{"stopped", "starting", "loaded", "unloading"}[p]
}

// DecisionKind says what the caller of Core.Evaluate must do.
type DecisionKind int

const (
	// DecideAdmit: the request may go to the upstream now.
	DecideAdmit DecisionKind = iota
	// DecideReject: answer the request with Rejection.
	DecideReject
	// DecideStart: start the unit and wait until it is ready, then call
	// Core.StartDone.
	DecideStart
	// DecideUnload: unload the unit, then call Core.UnloadDone.
	DecideUnload
	// DecideEndGrace: for information only. The unit's busy.grace was ended
	// to make room for an interactive request (For); it now reserves only
	// what it holds (gpusched-26j).
	DecideEndGrace
)

func (k DecisionKind) String() string {
	return [...]string{"admit", "reject", "start", "unload", "end_grace"}[k]
}

// Decision is one output of the core.
type Decision struct {
	Kind      DecisionKind
	ID        uint64 // request, for admit and reject
	Unit      string
	Rejection *Rejection // for reject
	Waited    time.Duration
	Reason    string // for unload: "evict", "idle" or "manual"; for start: ReasonKeep, or ""
	// Light marks an admission of a light request to a running unit: no
	// reservation, not in flight, nothing to release.
	Light bool
	// Upgrade marks an admission of a WebSocket or other upgraded connection:
	// it needs the unit running but is not a job.
	Upgrade bool

	// The VRAM numbers behind the decision, for logs (0 when not known, e.g.
	// an admission after a start). For admit and start: NeedMiB is what the
	// request adds to the reservations and HeadroomMiB the headroom before
	// it. For an eviction: For is the unit the room is made for, NeedMiB its
	// need, HeadroomMiB the headroom it lacks it against, and UsedMiB what
	// the evicted unit holds.
	NeedMiB     int
	HeadroomMiB int
	UsedMiB     int
	For         string
}

type unitState struct {
	cfg        UnitConfig
	phase      Phase
	learned    int
	inFlight   int
	extBusy    bool
	lastEnd    time.Time // end of the last request or busy period (grace runs from here)
	lastUsed   time.Time // LRU key and idle clock
	skipUntil  time.Time // eviction skipped after a failed unload
	backfilled bool      // admitted by backfill and still busy
	// jobPeak: the peak of the jobs admitted since the unit was last idle,
	// when every one of them matched a profile; 0 means the unit's own peak.
	// Only meaningful while the unit is starting or busy (effPeak).
	jobPeak   int
	jobStarts []time.Time     // admit times of the jobs in flight, oldest first
	jobDurs   []time.Duration // last jobHistory job durations, admit to release
	// parked: stopped as far as admission goes, but an http unload action
	// freed the VRAM and left the process running with what it still holds
	// (ComfyUI's /free leaves a CUDA context of about 526 MiB). Its remaining
	// unload actions (stop) run on idle stop, eviction or a manual unload
	// (gpusched-v4a). Only meaningful while phase is Stopped.
	parked  bool
	waiters []*queued // admitted, waiting for the unit to be ready
	keep    keepState // keep_loaded
}

type queued struct {
	id      uint64
	unit    string
	service string
	model   string
	prio    config.Priority
	upgrade bool
	light   bool
	peak    int // profile peak (Request.PeakMiB); 0 = the unit's peak
	arrived time.Time
	expires time.Time
	// neverSince: since when the request has been unable to ever fit with no
	// unload in progress (zero = it can fit, or an unload is running).
	neverSince time.Time
	// stuckSince: since when this head request has been blocked solely by
	// unfreeable VRAM (stopped non-parked units or pinned usage above
	// pinnedUsed) with no other unit active, starting, unloading, in grace, or
	// in eviction backoff (gpusched-of5). stuckMiB records the unfreeable
	// excess at that point so any subsequent growth restarts the hold.
	stuckSince time.Time
	stuckMiB   int
}

func (q *queued) clearStuck() {
	q.stuckSince = time.Time{}
	q.stuckMiB = 0
}

// Core is the scheduler's decision logic: no goroutines, no I/O, no clock.
// Every method takes the current time; Evaluate also takes a VRAM snapshot.
// Methods that change state record decisions; Evaluate returns them together
// with its own.
type Core struct {
	reserveMiB int
	units      map[string]*unitState
	order      []string // config order, LRU tie-break
	queue      []*queued
	nextID     uint64
	out        []Decision
}

// NewCore builds a core for one GPU.
func NewCore(reserveMiB int, units []UnitConfig) *Core {
	c := &Core{reserveMiB: reserveMiB, units: map[string]*unitState{}}
	for _, u := range units {
		c.units[u.Name] = &unitState{cfg: u}
		c.order = append(c.order, u.Name)
	}
	return c
}

// AddUnit adds a unit at run time (a model first seen in a request or in
// /api/ps). It returns false if a unit with that name exists.
func (c *Core) AddUnit(u UnitConfig) bool {
	if c.units[u.Name] != nil {
		return false
	}
	c.units[u.Name] = &unitState{cfg: u}
	c.order = append(c.order, u.Name)
	return true
}

// HasUnit reports whether name is a configured unit.
func (c *Core) HasUnit(name string) bool { return c.units[name] != nil }

// Enqueue adds a request. Its unit is "service/model" if that unit exists,
// otherwise the service. It answers 507 at once when the unit can never
// fit: its configured vram_mib is above total − reserve_mib, which no amount
// of unloading can provide. A peak that is only above the current capacity
// (total − reserve_mib − foreign) waits for the whole GPU instead.
func (c *Core) Enqueue(now time.Time, s VRAMSnapshot, req Request) (uint64, *Rejection) {
	unit := UnitKey(req.Service, req.Model)
	if c.units[unit] == nil {
		unit = req.Service // no model units yet: the service is the unit
	}
	u := c.units[unit]
	if u == nil {
		return 0, &Rejection{Status: http.StatusNotFound, Reason: fmt.Sprintf("unknown service %q", req.Service)}
	}
	prio := req.Priority
	if rej := c.neverFits(u, req.Upgrade, req.Light, req.PeakMiB, s); rej != nil {
		return 0, rej
	}
	if prio != config.Batch {
		prio = config.Interactive
	}
	c.nextID++
	c.queue = append(c.queue, &queued{
		id: c.nextID, unit: unit, service: req.Service, model: req.Model, prio: prio, upgrade: req.Upgrade,
		light: req.Light && !req.Upgrade, peak: max(0, req.PeakMiB), arrived: now, expires: queueExpiry(now, u.cfg.QueueTimeout),
	})
	return c.nextID, nil
}

// Cancel withdraws a request that has not been admitted to the upstream yet
// (still queued, or admitted and waiting for its unit to start). It returns
// false if the request is unknown or already decided.
func (c *Core) Cancel(now time.Time, id uint64) bool {
	for i, q := range c.queue {
		if q.id == id {
			c.queue = append(c.queue[:i], c.queue[i+1:]...)
			return true
		}
	}
	for _, n := range c.order {
		u := c.units[n]
		for i, q := range u.waiters {
			if q.id == id {
				u.waiters = append(u.waiters[:i], u.waiters[i+1:]...)
				c.endRequest(u, q.upgrade, now, false)
				return true
			}
		}
	}
	return false
}

// endRequest ends a request. Only a job that ran (done) adds to the job
// durations; a cancelled one does not. Upgrades are not jobs (gpusched-5lk).
func (c *Core) endRequest(u *unitState, upgrade bool, now time.Time, done bool) {
	u.lastUsed = now
	if upgrade {
		return
	}
	if u.inFlight > 0 {
		u.inFlight--
	}
	if len(u.jobStarts) > 0 {
		if done {
			u.jobDurs = append(u.jobDurs, now.Sub(u.jobStarts[0]))
			if len(u.jobDurs) > jobHistory {
				u.jobDurs = u.jobDurs[1:]
			}
		}
		u.jobStarts = u.jobStarts[1:]
	}
	if u.inFlight == 0 {
		u.lastEnd = now
	}
}

// Release ends an admitted request.
func (c *Core) Release(now time.Time, unit string, upgrade bool) {
	if u := c.units[unit]; u != nil {
		c.endRequest(u, upgrade, now, true)
	}
}

// StartDone reports the end of a start: err == nil once the unit is ready.
// The requests waiting for it are admitted, or rejected with 502 and the
// start reservation released.
func (c *Core) StartDone(now time.Time, unit string, err error) {
	u := c.units[unit]
	if u == nil || u.phase != Starting {
		return
	}
	waiters := u.waiters
	u.waiters = nil
	reload := u.keep.reloading
	u.keep.reloading = false
	if err != nil {
		u.phase = Stopped
		u.extBusy = false // a busy signal from before the failure is void
		u.keep.unloaded()
		if reload {
			u.keep.failed(now)
		}
		for _, q := range waiters {
			if !q.upgrade && u.inFlight > 0 {
				u.inFlight--
				if len(u.jobStarts) > 0 {
					u.jobStarts = u.jobStarts[1:]
				}
			}
			c.out = append(c.out, Decision{Kind: DecideReject, ID: q.id, Unit: unit, Waited: now.Sub(q.arrived),
				Rejection: &Rejection{Status: http.StatusBadGateway, Reason: fmt.Sprintf("starting %s failed: %v", unit, err)}})
		}
		return
	}
	u.phase = Loaded
	u.parked = false
	if reload {
		u.keep.loaded()
	}
	if !reload || len(waiters) > 0 { // a reload is not a use: no grace after it
		u.lastUsed = now
		if u.inFlight == 0 {
			u.lastEnd = now
		}
	}
	for _, q := range waiters {
		c.out = append(c.out, Decision{Kind: DecideAdmit, ID: q.id, Unit: unit, Waited: now.Sub(q.arrived), Upgrade: q.upgrade})
	}
}

// UnloadDone reports the end of an unload. On success the unit is stopped
// (parked if the caller then calls SetParked); the caller's VRAM view must
// already show the released memory. On failure the unit goes back to what it
// was, loaded or parked, and is skipped as an eviction candidate (and, if
// parked, for idle stop) for EvictRetryAfter.
func (c *Core) UnloadDone(now time.Time, unit string, err error) {
	u := c.units[unit]
	if u == nil || u.phase != Unloading {
		return
	}
	u.keep.reloading = false
	if err != nil {
		u.phase = Loaded
		if u.parked {
			u.phase = Stopped
		}
		u.skipUntil = now.Add(EvictRetryAfter)
		return
	}
	u.phase = Stopped
	u.parked = false
	u.extBusy = false
	u.keep.unloaded()
}

// SetParked marks a stopped unit as parked (its process still runs after an
// http unload action, and its remaining unload actions are still to run) or
// clears the mark. It is ignored unless the unit is stopped: a parked unit
// being unloaded stays parked until its unload ends.
func (c *Core) SetParked(unit string, parked bool) {
	u := c.units[unit]
	if u == nil || u.phase != Stopped {
		return
	}
	u.parked = parked
}

// SetBusy is the external busy signal (busy.probe, bead .5). Grace runs from
// the moment it turns false.
func (c *Core) SetBusy(now time.Time, unit string, busy bool) {
	u := c.units[unit]
	if u == nil || u.extBusy == busy {
		return
	}
	u.extBusy = busy
	u.lastUsed = now
	if !busy {
		u.lastEnd = now
	}
}

// SetLearnedPeak sets the learned peak (footprint learning, bead .7).
func (c *Core) SetLearnedPeak(unit string, mib int) {
	if u := c.units[unit]; u != nil {
		u.learned = mib
	}
}

// SetRunning reconciles the phase with reality (startup, or a unit started or
// stopped outside gpusched). It does nothing to a unit that is starting or
// unloading.
func (c *Core) SetRunning(now time.Time, unit string, running bool) {
	u := c.units[unit]
	if u == nil || u.phase == Starting || u.phase == Unloading {
		return
	}
	switch {
	case running && u.phase == Stopped:
		u.phase = Loaded
		u.parked = false
		u.lastUsed = now
		u.keep.held = false
	case !running && u.phase == Loaded:
		u.phase = Stopped
		u.inFlight, u.extBusy = 0, false
		u.jobStarts = nil
		u.keep.unloaded()
	case !running && u.phase == Stopped && u.parked:
		u.parked = false
	}
}

// Errors from Core.Unload.
var (
	ErrUnknownUnit = errors.New("unknown unit")
	ErrBusy        = errors.New("unit is busy")
	ErrNotLoaded   = errors.New("unit is starting or unloading")
)

// Unload asks for a manual unload of a loaded, not busy unit (admin API). It
// returns nil and decides nothing if the unit is already stopped, unless it
// is parked: then its remaining unload actions run. Pinned units may be
// unloaded by hand, and a reload nobody waits for is given up. A keep_loaded
// unit then stays out until its next request. The DecideUnload decision comes out of the next Evaluate.
func (c *Core) Unload(now time.Time, unit string, s VRAMSnapshot) error {
	u := c.units[unit]
	switch {
	case u == nil:
		return ErrUnknownUnit
	case u.phase == Stopped && u.parked:
		u.phase = Unloading
		u.keep.held = true
		c.out = append(c.out, Decision{Kind: DecideUnload, Unit: unit, Reason: "manual", UsedMiB: used(u, s)})
		return nil
	case u.phase == Stopped:
		u.keep.held = true
		return nil
	case u.abortable():
	case u.phase != Loaded:
		return ErrNotLoaded
	case u.busy(now):
		return ErrBusy
	}
	u.phase = Unloading
	u.keep.held = true
	c.out = append(c.out, Decision{Kind: DecideUnload, Unit: unit, Reason: "manual", UsedMiB: used(u, s)})
	return nil
}

// Busy reports whether a unit is busy now: requests in flight, the external
// busy signal, or within busy.grace after either.
func (c *Core) Busy(now time.Time, unit string) bool {
	u := c.units[unit]
	return u != nil && u.busy(now)
}

// Phase returns a unit's phase.
func (c *Core) Phase(unit string) Phase {
	if u := c.units[unit]; u != nil {
		return u.phase
	}
	return Stopped
}

// Stopped reports whether a unit is stopped and not parked (its process is not
// running).
func (c *Core) Stopped(unit string) bool {
	u := c.units[unit]
	return u != nil && u.phase == Stopped && !u.parked
}

// Evaluate runs the queue and the idle timers and returns every decision made
// since the last call.
func (c *Core) Evaluate(now time.Time, s VRAMSnapshot) []Decision {
	for _, n := range c.order {
		if u := c.units[n]; u.backfilled && u.phase != Starting && !u.busy(now) {
			u.backfilled = false
		}
	}

	// Light requests to a running unit pass straight through: no reservation,
	// not in flight. One for a unit that is stopped, starting or unloading
	// stays in the queue and is admitted like any other request (it has to
	// start the unit, after the unload if one is in progress).
	kept := c.queue[:0]
	for _, q := range c.queue {
		if u := c.units[q.unit]; q.light && (u.phase == Loaded || (u.phase == Stopped && u.parked)) {
			c.out = append(c.out, Decision{Kind: DecideAdmit, ID: q.id, Unit: q.unit, Waited: now.Sub(q.arrived), Light: true})
			continue
		}
		kept = append(kept, q)
	}
	c.queue = kept

	// Requests that can no longer fit, because pinned units now hold more
	// (gpusched-3is): 507, not a wait for the queue timeout. Only once that
	// has held for NeverFitsHold with no unload in progress, since memory on
	// its way back can briefly sit on a pinned unit (gpusched-3rl).
	unloading := false
	for _, n := range c.order {
		if c.units[n].phase == Unloading {
			unloading = true
		}
	}
	kept = c.queue[:0]
	for _, q := range c.queue {
		rej := c.neverFits(c.units[q.unit], q.upgrade, q.light, q.peak, s)
		switch {
		case rej == nil || unloading:
			q.neverSince = time.Time{}
		case q.neverSince.IsZero():
			q.neverSince = now
		case !now.Before(q.neverSince.Add(NeverFitsHold)):
			c.out = append(c.out, Decision{Kind: DecideReject, ID: q.id, Unit: q.unit, Waited: now.Sub(q.arrived), Rejection: rej})
			continue
		}
		kept = append(kept, q)
	}
	c.queue = kept

	// Queue timeouts. The estimates look at the queue as it was before any of
	// these requests left it.
	all := append([]*queued(nil), c.queue...)
	kept = c.queue[:0]
	for _, q := range c.queue {
		if !q.expires.IsZero() && !now.Before(q.expires) {
			u := c.units[q.unit]
			c.out = append(c.out, Decision{Kind: DecideReject, ID: q.id, Unit: q.unit, Waited: now.Sub(q.arrived),
				Rejection: &Rejection{Status: http.StatusServiceUnavailable, RetryAfter: c.waitEstimate(u, q, all, now),
					Reason: fmt.Sprintf("%s: no VRAM within the queue timeout of %s", q.unit, u.cfg.QueueTimeout)}})
			continue
		}
		kept = append(kept, q)
	}
	c.queue = kept

	// Queue order: interactive (including aged batch) before batch, FIFO.
	sort.SliceStable(c.queue, func(i, j int) bool {
		ci, cj := c.queue[i].class(now), c.queue[j].class(now)
		if ci != cj {
			return ci == config.Interactive
		}
		return c.queue[i].id < c.queue[j].id
	})

	var head *queued
	kept = c.queue[:0]
	for _, q := range c.queue {
		u := c.units[q.unit]
		if head == nil {
			if c.tryHead(q, u, now, s) {
				continue
			}
			head = q
			kept = append(kept, q)
			continue
		}
		q.clearStuck()
		if c.tryBackfill(q, u, head, now, s) {
			continue
		}
		kept = append(kept, q)
	}
	c.queue = kept

	// Idle stop, also of a parked unit (its idle clock kept running from its
	// last use).
	for _, n := range c.order {
		u := c.units[n]
		if !c.idleStoppable(u, now) || u.cfg.Pin || u.cfg.IdleStopAfter <= 0 || u.busy(now) || c.hasQueued(n) {
			continue
		}
		if !now.Before(lastActive(u).Add(u.cfg.IdleStopAfter)) {
			u.phase = Unloading
			c.out = append(c.out, Decision{Kind: DecideUnload, Unit: n, Reason: "idle", UsedMiB: used(u, s)})
		}
	}

	c.reload(now, s)

	out := c.out
	c.out = nil
	return out
}

// idleStoppable: loaded, or parked and not skipped after a failed unload.
func (c *Core) idleStoppable(u *unitState, now time.Time) bool {
	return u.phase == Loaded || (u.phase == Stopped && u.parked && !now.Before(u.skipUntil))
}

func lastActive(u *unitState) time.Time {
	if u.lastEnd.After(u.lastUsed) {
		return u.lastEnd
	}
	return u.lastUsed
}

func (c *Core) hasQueued(unit string) bool {
	for _, q := range c.queue {
		if q.unit == unit {
			return true
		}
	}
	return false
}
