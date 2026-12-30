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

// capacity is what all units together may use.
func (c *Core) capacity(s VRAMSnapshot) int { return s.TotalMiB - c.reserveMiB - s.ForeignMiB }

func used(u *unitState, s VRAMSnapshot) int { return s.UsedMiB[u.cfg.Name] }

// peak is max(learned, vram_mib), capped at the whole GPU. A unit with
// neither has an unknown peak and is treated as needing the whole GPU, so it
// runs only with everything else unloaded (design section 6). So is a unit
// whose peak is above the whole GPU: foreign VRAM moves (an Ollama runner
// holds more than /api/ps reports, other processes come and go), so a peak
// that does not fit right now is not proof that it never will
// (gpusched-72u.9).
//
// The whole GPU is the capacity less what pinned units hold (pinnedUsed),
// since nothing can unload them; otherwise a unit capped at the capacity
// waited forever next to the pinned ollama unit's ~450 MiB server overhead
// (gpusched-3rl). Not for a unit that neverFits: it waits at the capacity
// (it cannot be admitted) until the pinned units shrink or it gets 507.
func (c *Core) peak(u *unitState, s VRAMSnapshot) int {
	return c.capPeak(u, max(u.learned, u.cfg.VRAMMiB), s)
}

// capPeak applies peak's caps to p (0 = unknown).
func (c *Core) capPeak(u *unitState, p int, s VRAMSnapshot) int {
	capa := c.capacity(s)
	if pinned := c.pinnedUsed(u, s); u.cfg.VRAMMiB <= s.TotalMiB-c.reserveMiB-pinned {
		capa -= pinned
	}
	if p == 0 || (p > capa && capa > 0) {
		return capa
	}
	return p
}

// unfreeableExcess is VRAM held by other units that neither capPeak nor
// eviction can account for: non-pinned stopped (non-parked) units, plus any
// pinned-unit usage above what pinnedUsed capped (gpusched-of5).
func (c *Core) unfreeableExcess(u *unitState, s VRAMSnapshot) int {
	stopped, actualPinned := 0, 0
	for _, name := range c.order {
		o := c.units[name]
		if o == u {
			continue
		}
		if o.cfg.Pin {
			actualPinned += used(o, s)
		} else if o.phase == Stopped && !o.parked {
			stopped += used(o, s)
		}
	}
	return stopped + max(0, actualPinned-c.pinnedUsed(u, s))
}

// hasActiveBlocker reports whether any unit other than u is currently running,
// starting (non-abortable), unloading, protected by busy.grace against prio,
// or waiting out a failed-unload backoff with VRAM still held.
func (c *Core) hasActiveBlocker(u *unitState, now time.Time, prio config.Priority, s VRAMSnapshot) bool {
	for _, name := range c.order {
		o := c.units[name]
		if o == u {
			continue
		}
		switch {
		case o.phase == Unloading:
			return true
		case o.phase == Starting && !o.abortable():
			return true
		case o.phase == Loaded && o.active():
			return true
		case o.phase == Loaded && o.busy(now) && prio == config.Batch:
			return true
		case !o.cfg.Pin && now.Before(o.skipUntil) && used(o, s) > 0:
			return true
		}
	}
	return false
}

func (u *unitState) busy(now time.Time) bool {
	return u.active() || ((u.phase == Loaded || u.phase == Starting) && now.Before(u.lastEnd.Add(u.cfg.Grace)))
}

// active: a job is running, by gpusched's count (requests in flight) or by
// the busy probe. Unlike busy, it ignores busy.grace.
func (u *unitState) active() bool {
	if u.phase != Loaded && u.phase != Starting {
		return false
	}
	return u.inFlight > 0 || u.extBusy
}

// mergePeak combines two job peaks where 0 stands for the unit's own peak:
// a unit running both kinds of job needs its own peak.
func mergePeak(a, b int) int {
	if a == 0 || b == 0 {
		return 0
	}
	return max(a, b)
}

// jobPeakMiB is a job peak (0 = the unit's own peak) as a capped number.
func (c *Core) jobPeakMiB(u *unitState, jp int, s VRAMSnapshot) int {
	if jp == 0 {
		return c.peak(u, s)
	}
	return c.capPeak(u, jp, s)
}

// effPeak is what a starting or busy unit reserves at least: the peak of
// the jobs it runs (profiles, design section 4), else its own peak.
func (c *Core) effPeak(u *unitState, s VRAMSnapshot) int {
	return c.jobPeakMiB(u, u.jobPeak, s)
}

// reserved: max(effPeak, used) for a busy or starting unit, and for a reload
// until its unload has ended (it may still be allocating); used otherwise.
func (c *Core) reserved(u *unitState, now time.Time, s VRAMSnapshot) int {
	if u.phase == Starting || u.keep.reloading || u.busy(now) {
		return max(c.effPeak(u, s), used(u, s))
	}
	return used(u, s)
}

func (c *Core) headroom(now time.Time, s VRAMSnapshot) int {
	h := c.capacity(s)
	for _, n := range c.order {
		h -= c.reserved(c.units[n], now, s)
	}
	return h
}

// need is what admitting a request to u adds to the reservations.
//
// A busy unit already reserves max(effPeak, used). A job whose peak is above
// the unit's current job peak (a Wan job behind a Qwen-Image job in
// ComfyUI's queue) needs the difference.
func (c *Core) need(u *unitState, q *queued, now time.Time, s VRAMSnapshot) int {
	if u.phase == Starting || u.busy(now) {
		if q.upgrade || q.light {
			return 0
		}
		cur := max(c.effPeak(u, s), used(u, s))
		nxt := max(c.jobPeakMiB(u, mergePeak(u.jobPeak, q.peak), s), used(u, s))
		return max(0, nxt-cur)
	}
	if u.phase == Loaded && q.upgrade {
		return 0 // an upgraded connection only needs the unit running
	}
	return max(0, c.jobPeakMiB(u, q.peak, s)-used(u, s))
}

// evictable reports whether u may be unloaded to make room for a request of
// class prio. busy.grace protects a unit only from batch requests (and from
// idle stop): an interactive request may evict a unit that is in grace but has
// nothing in flight and no busy signal (gpusched-26j). A unit that is active
// is never evicted.
func (c *Core) evictable(u *unitState, now time.Time, prio config.Priority) bool {
	if u.phase == Stopped && u.parked {
		return !u.cfg.Pin && !now.Before(u.skipUntil)
	}
	if u.abortable() {
		return !u.cfg.Pin // nobody waits for it: any job goes first
	}
	if u.phase != Loaded || u.cfg.Pin || now.Before(u.skipUntil) || u.active() {
		return false
	}
	return prio == config.Interactive || !u.busy(now)
}

func (q *queued) class(now time.Time) config.Priority {
	if q.prio == config.Batch && now.Sub(q.arrived) < AgeToInteractive {
		return config.Batch
	}
	return config.Interactive
}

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

// pinnedUsed is the VRAM that pinned units other than u hold. Nothing can
// unload them to make room (gpusched-3is). Each counts at most its own peak,
// max(learned, vram_mib), when it has one: what it holds above that is
// transient (an unloaded Ollama model's runner frees its memory about a
// second after /api/ps stops listing it, and until then it is attributed to
// the pinned ollama unit, gpusched-3rl). Normal headroom still counts all of
// it, so a request only waits a moment for it.
func (c *Core) pinnedUsed(u *unitState, s VRAMSnapshot) int {
	n := 0
	for _, name := range c.order {
		if o := c.units[name]; o != u && o.cfg.Pin {
			v := used(o, s)
			if p := max(o.learned, o.cfg.VRAMMiB); p > 0 {
				v = min(v, p)
			}
			n += v
		}
	}
	return n
}

// neverFits is the 507 for a unit whose configured vram_mib is above what is
// left for services even after every unpinned unit unloads: total − reserve −
// the VRAM pinned units hold. Foreign VRAM is not counted, because it moves.
// A light or upgraded request to a loaded unit needs no room and is never
// refused.
func (c *Core) neverFits(u *unitState, upgrade, light bool, profile int, s VRAMSnapshot) *Rejection {
	if (upgrade || light) && u.phase == Loaded {
		return nil
	}
	pinned := c.pinnedUsed(u, s)
	p, most := u.cfg.VRAMMiB, s.TotalMiB-c.reserveMiB-pinned
	if profile > 0 {
		p = profile
	}
	if p <= most {
		return nil
	}
	return &Rejection{Status: http.StatusInsufficientStorage, Reason: fmt.Sprintf(
		"%s needs %d MiB at peak (vram_mib), but the GPU has at most %d MiB for it (total %d − reserve %d − pinned services %d; foreign now %d)",
		u.cfg.Name, p, most, s.TotalMiB, c.reserveMiB, pinned, s.ForeignMiB)}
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

// meanJob is the rolling mean of u's job durations; false with no history.
func (u *unitState) meanJob() (time.Duration, bool) {
	if len(u.jobDurs) == 0 {
		return 0, false
	}
	var sum time.Duration
	for _, d := range u.jobDurs {
		sum += d
	}
	return sum / time.Duration(len(u.jobDurs)), true
}

// estimate is the expected time until a request for u, behind the queued
// requests in ahead, could run: the longest remaining time among the jobs
// running on other, unpinned units (the mean job time minus the time a job
// has run, at least 1 s), plus the mean job time of every request ahead
// (they run one after another). ok is false when a unit it needs has no job
// history yet.
func (c *Core) estimate(u *unitState, ahead []*queued, now time.Time) (est time.Duration, ok bool) {
	var blocked time.Duration
	for _, n := range c.order {
		o := c.units[n]
		if o == u || o.cfg.Pin || !o.active() {
			continue
		}
		mean, has := o.meanJob()
		if !has {
			return 0, false
		}
		rem := mean // a busy signal with no tracked job: assume a fresh one
		if len(o.jobStarts) > 0 {
			rem = 0
			for _, st := range o.jobStarts {
				rem = max(rem, mean-now.Sub(st))
			}
		}
		blocked = max(blocked, max(rem, time.Second))
	}
	est = blocked
	for _, a := range ahead {
		mean, has := c.units[a.unit].meanJob()
		if !has {
			return 0, false
		}
		est += mean
	}
	return est, true
}

// waitEstimate is the Retry-After for the queue timeout of q: estimate for the
// requests ahead of it in its class, at most MaxRetryAfter. It falls back to
// the unit's queue timeout when there is no job history to go on, or nothing
// known to wait for (gpusched-5lk).
func (c *Core) waitEstimate(u *unitState, q *queued, all []*queued, now time.Time) time.Duration {
	est, ok := c.estimate(u, ahead(all, q.class(now), q.id, now), now)
	if !ok || est <= 0 {
		est = u.cfg.QueueTimeout
	}
	if est <= 0 {
		est = time.Second
	}
	return min(max(est, time.Second), MaxRetryAfter)
}

// ahead lists the queued jobs of class that arrived before id (id 0: all of
// them). Light and upgrade requests start no job.
func ahead(queue []*queued, class config.Priority, id uint64, now time.Time) []*queued {
	var out []*queued
	for _, a := range queue {
		if a.light || a.upgrade || a.class(now) != class || (id != 0 && a.id >= id) {
			continue
		}
		out = append(out, a)
	}
	return out
}

func (c *Core) admit(q *queued, u *unitState, now time.Time, need, room int) {
	if !q.upgrade && !q.light {
		if u.phase == Starting || u.busy(now) {
			u.jobPeak = mergePeak(u.jobPeak, q.peak)
		} else {
			u.jobPeak = q.peak
		}
	} else if u.phase == Stopped {
		// A light or upgraded request that starts the unit: its own peak, or
		// the idle peak it was given (profiles.idle_mib).
		u.jobPeak = q.peak
	}
	if !q.upgrade {
		u.inFlight++
		u.jobStarts = append(u.jobStarts, now)
	}
	u.lastUsed = now
	u.keep.held = false
	switch u.phase {
	case Stopped:
		u.phase = Starting
		u.waiters = append(u.waiters, q)
		c.out = append(c.out, Decision{Kind: DecideStart, Unit: u.cfg.Name, NeedMiB: need, HeadroomMiB: room})
	case Starting:
		u.waiters = append(u.waiters, q)
	default:
		c.out = append(c.out, Decision{Kind: DecideAdmit, ID: q.id, Unit: u.cfg.Name, Waited: now.Sub(q.arrived), Upgrade: q.upgrade, NeedMiB: need, HeadroomMiB: room})
	}
}

// tryHead admits the head if it fits, or starts the evictions that make it
// fit. It returns true if the request was admitted.
//
// busy.grace protects a unit only against batch requests (gpusched-26j). For
// an interactive head, a unit that is only in grace (nothing in flight, no
// busy signal) counts as idle: its grace is ended, least recently used first,
// so it reserves what it holds rather than its peak, and if that is not
// enough it may be evicted like any idle unit. Grace is ended only when that,
// together with every possible eviction, makes the head fit.
func (c *Core) tryHead(q *queued, u *unitState, now time.Time, s VRAMSnapshot) bool {
	if u.phase == Unloading {
		q.clearStuck()
		return false
	}
	need, realRoom := c.need(u, q, now, s), c.headroom(now, s)
	room := realRoom
	if u.phase == Loaded && need == 0 {
		// If foreign VRAM grew while u was already loaded so that u alone
		// exceeds capacity less capped pinned usage, headroom is negative
		// solely by u's own excess. Discount that excess so u still evicts
		// other idle units and waits for busy ones (and for departing models
		// on pinned units), but does not deadlock once it is the sole consumer
		// (gpusched-of5).
		capa := c.capacity(s)
		if pinned := c.pinnedUsed(u, s); u.cfg.VRAMMiB <= s.TotalMiB-c.reserveMiB-pinned {
			capa -= pinned
		}
		if capa > 0 && used(u, s) > capa {
			room += used(u, s) - capa
		}
	}
	if need <= room {
		q.clearStuck()
		c.admit(q, u, now, need, realRoom)
		return true
	}
	// Memory already on its way back from unloads in progress.
	pending := 0
	for _, n := range c.order {
		if o := c.units[n]; o.phase == Unloading {
			pending += c.reserved(o, now, s)
		}
	}
	if need <= room+pending {
		q.clearStuck()
		return false // wait for those unloads
	}
	prio := q.class(now)
	inGrace := map[*unitState]bool{}
	var grace, cands []*unitState
	graceGain, evictGain := 0, 0
	for _, n := range c.order {
		o := c.units[n]
		if o == u {
			continue
		}
		if prio == config.Interactive && o.phase == Loaded && !o.active() && o.busy(now) {
			inGrace[o] = true
			grace = append(grace, o)
			graceGain += c.reserved(o, now, s) - used(o, s)
		}
		// A unit that holds nothing frees nothing: leave it alone.
		if g := c.evictGain(o, now, s); g > 0 && c.evictable(o, now, prio) {
			cands = append(cands, o)
			evictGain += g
		}
	}
	if need > room+pending+graceGain+evictGain {
		// If nothing else can free memory or is running, and only steady-state
		// unfreeable VRAM (residual on stopped non-parked units, or pinned
		// usage above pinnedUsed) separates u from fitting, hold for
		// UnfreeableHold before discounting it so transient departing models
		// and the reconcile window are never bypassed (gpusched-of5).
		unfreeable := c.unfreeableExcess(u, s)
		if pending > 0 || unfreeable <= 0 || unfreeable > MaxUnfreeableDiscount ||
			c.hasActiveBlocker(u, now, prio, s) ||
			c.neverFits(u, q.upgrade, q.light, q.peak, s) != nil ||
			need > room+graceGain+evictGain+unfreeable {
			q.clearStuck()
			return false
		}
		if q.stuckSince.IsZero() || unfreeable > q.stuckMiB {
			q.stuckSince = now
			q.stuckMiB = unfreeable
			return false
		}
		if unfreeable < q.stuckMiB {
			q.stuckMiB = unfreeable
		}
		if now.Before(q.stuckSince.Add(UnfreeableHold)) {
			return false
		}
		room += unfreeable
	} else {
		q.clearStuck()
	}
	lru := func(us []*unitState) {
		sort.SliceStable(us, func(i, j int) bool { return us[i].lastUsed.Before(us[j].lastUsed) })
	}
	lru(grace)
	for _, o := range grace {
		if need <= room+pending {
			break
		}
		if c.reserved(o, now, s) <= used(o, s) {
			continue // ending its grace frees nothing; it may still be evicted
		}
		delta := c.reserved(o, now, s) - used(o, s)
		c.out = append(c.out, Decision{Kind: DecideEndGrace, Unit: o.cfg.Name, For: u.cfg.Name,
			NeedMiB: need, HeadroomMiB: realRoom, UsedMiB: used(o, s)})
		room += delta
		realRoom += delta
		o.lastEnd = time.Time{} // grace over: reserves used(o) from now on
	}
	if need <= room {
		c.admit(q, u, now, need, realRoom)
		return true
	}
	if need <= room+pending {
		return false // wait for those unloads
	}
	// Units past their grace go first, then keep_loaded units, then units
	// whose grace was just ended (someone may be between two requests), each
	// least recently used first.
	lru(cands)
	rank := func(o *unitState) int {
		switch {
		case inGrace[o]:
			return 2
		case o.cfg.Keep != nil:
			return 1
		}
		return 0
	}
	sort.SliceStable(cands, func(i, j int) bool { return rank(cands[i]) < rank(cands[j]) })
	gain, pick := 0, 0
	for pick < len(cands) && need > room+pending+gain {
		gain += c.evictGain(cands[pick], now, s)
		pick++
	}
	if pick > 0 {
		q.clearStuck()
	}
	for _, o := range cands[:pick] {
		o.phase = Unloading
		o.lastEnd = time.Time{} // a failed unload leaves it idle, not back in grace
		c.out = append(c.out, Decision{Kind: DecideUnload, Unit: o.cfg.Name, Reason: "evict",
			For: u.cfg.Name, NeedMiB: need, HeadroomMiB: realRoom, UsedMiB: used(o, s)})
	}
	return false
}

// tryBackfill admits q ahead of a blocked head when (1) q fits now without
// evicting anything, and (2) the head would still fit once every busy unit and
// eviction candidate released its memory, with q's unit (and every other unit
// admitted by backfill that is still busy) held at its full reservation.
func (c *Core) tryBackfill(q *queued, u *unitState, head *queued, now time.Time, s VRAMSnapshot) bool {
	if u.phase == Unloading {
		return false
	}
	need, room := c.need(u, q, now, s), c.headroom(now, s)
	if need > room {
		return false
	}
	h := c.units[head.unit]
	if u == h {
		return false
	}
	held := c.jobPeakMiB(h, head.peak, s)
	for _, n := range c.order {
		o := c.units[n]
		if o == h {
			continue
		}
		switch {
		case o == u:
			jp := q.peak
			if o.phase == Starting || o.busy(now) {
				jp = mergePeak(o.jobPeak, q.peak)
			}
			held += max(c.jobPeakMiB(o, jp, s), used(o, s))
		case o.backfilled && (o.phase == Starting || o.busy(now)):
			held += max(c.effPeak(o, s), used(o, s))
		case o.cfg.Pin || o.phase == Stopped:
			held += used(o, s)
		}
	}
	if held > c.capacity(s) {
		return false
	}
	c.admit(q, u, now, need, room)
	u.backfilled = true
	return true
}

// NextWake is the next time Evaluate may decide something without any other
// event: a queue timeout, a never-fits hold ending, a batch request aging, a grace period or eviction
// skip ending, an idle stop, or a keep_loaded reload falling due. Zero if none.
func (c *Core) NextWake(now time.Time) time.Time {
	var next time.Time
	consider := func(t time.Time) {
		if t.After(now) && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	for _, q := range c.queue {
		if !q.expires.IsZero() {
			consider(q.expires)
		}
		if !q.neverSince.IsZero() {
			consider(q.neverSince.Add(NeverFitsHold))
		}
		if !q.stuckSince.IsZero() {
			consider(q.stuckSince.Add(UnfreeableHold))
		}
		if q.prio == config.Batch {
			consider(q.arrived.Add(AgeToInteractive))
		}
	}
	for _, n := range c.order {
		u := c.units[n]
		for _, t := range u.keep.wakes(u.cfg.Keep) {
			consider(t)
		}
		if u.phase == Stopped && u.parked {
			consider(u.skipUntil)
			if u.cfg.IdleStopAfter > 0 && !u.cfg.Pin {
				consider(lastActive(u).Add(u.cfg.IdleStopAfter))
			}
			continue
		}
		if u.phase != Loaded {
			continue
		}
		consider(u.lastEnd.Add(u.cfg.Grace))
		consider(u.skipUntil)
		if u.cfg.IdleStopAfter > 0 && !u.cfg.Pin {
			consider(lastActive(u).Add(u.cfg.IdleStopAfter))
		}
	}
	return next
}

// Status reports the GPU, the units and the queue in queue order.
func (c *Core) Status(now time.Time, s VRAMSnapshot) Status {
	st := Status{
		GPU: &GPUStatus{
			TotalMiB:    s.TotalMiB,
			ForeignMiB:  s.ForeignMiB,
			ReserveMiB:  c.reserveMiB,
			HeadroomMiB: c.headroom(now, s),
			UsedMiB:     s.ForeignMiB,
		},
		Services: []ServiceStatus{},
		Queue:    []QueuedRequest{},
	}
	for _, n := range c.order {
		u := c.units[n]
		state := u.phase.String()
		if u.phase == Stopped && u.parked {
			state = "parked"
		}
		if u.phase == Loaded {
			state = "idle"
			if u.busy(now) {
				state = "busy"
			}
		}
		st.GPU.UsedMiB += used(u, s)
		jobPeak := 0
		if u.jobPeak > 0 && (u.phase == Starting || u.busy(now)) {
			jobPeak = c.effPeak(u, s)
		}
		st.Services = append(st.Services, ServiceStatus{
			Name:         n,
			Listen:       u.cfg.Listen,
			State:        state,
			UsedMiB:      used(u, s),
			PeakMiB:      c.peak(u, s),
			LearnedMiB:   u.learned,
			JobPeakMiB:   jobPeak,
			ReservedMiB:  c.reserved(u, now, s),
			InFlight:     u.inFlight,
			Pinned:       u.cfg.Pin,
			KeepLoaded:   u.cfg.Keep != nil,
			WaitEstimate: c.statusWait(u, now),
		})
	}
	queue := append([]*queued(nil), c.queue...)
	sort.SliceStable(queue, func(i, j int) bool {
		ci, cj := queue[i].class(now), queue[j].class(now)
		if ci != cj {
			return ci == config.Interactive
		}
		return queue[i].id < queue[j].id
	})
	for _, q := range queue {
		st.Queue = append(st.Queue, QueuedRequest{Service: q.service, Model: q.model, Priority: q.class(now), Age: now.Sub(q.arrived)})
	}
	return st
}

// statusWait is the wait estimate for a new interactive request to u: zero if
// nothing runs elsewhere and nothing is queued, or if there is no job history
// to estimate from.
func (c *Core) statusWait(u *unitState, now time.Time) time.Duration {
	est, ok := c.estimate(u, ahead(c.queue, config.Interactive, 0, now), now)
	if !ok {
		return 0
	}
	return min(est, MaxRetryAfter)
}
