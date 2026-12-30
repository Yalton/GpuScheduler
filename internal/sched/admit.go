package sched

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"gpusched/internal/config"
)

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
		g := c.evictGain(o, now, s)
		// A unit that holds nothing frees nothing, unless it is a child model
		// whose pinned parent server still holds runner VRAM (gpusched-2st).
		if (g > 0 || c.hasParentVRAM(o, s)) && c.evictable(o, now, prio) {
			cands = append(cands, o)
			evictGain += g
		}
	}
	plan := c.parentEvictPlan(u, now, prio, s, cands)
	if len(plan.evictBonus) < len(cands) {
		filtered := cands[:0]
		for _, o := range cands {
			if c.evictGain(o, now, s) > 0 || plan.evictBonus[parentService(o.cfg.Name)] > 0 {
				filtered = append(filtered, o)
			}
		}
		cands = filtered
	}
	pending += plan.pendingBonus
	if need <= room+pending {
		q.clearStuck()
		return false // wait for those unloads
	}
	if need > room+pending+graceGain+evictGain+plan.evictTotal {
		// If nothing else can free memory or is running, and only steady-state
		// unfreeable VRAM (residual on stopped non-parked units, or pinned
		// usage above pinnedUsed) separates u from fitting, hold for
		// UnfreeableHold before discounting it so transient departing models
		// and the reconcile window are never bypassed (gpusched-of5).
		unfreeable := c.unfreeableExcess(u, s)
		if pending > 0 || unfreeable <= 0 || unfreeable > MaxUnfreeableDiscount ||
			c.hasActiveBlocker(u, now, prio, s) ||
			c.neverFits(u, q.upgrade, q.light, q.peak, s) != nil ||
			need > room+graceGain+evictGain+plan.evictTotal+unfreeable {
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
	if c.pickEvictions(u, now, s, need, room, realRoom, pending, cands, inGrace, plan) > 0 {
		q.clearStuck()
	}
	return false
}

func (c *Core) pickEvictions(u *unitState, now time.Time, s VRAMSnapshot, need, room, realRoom, pending int, cands []*unitState, inGrace map[*unitState]bool, plan parentPlan) int {
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].lastUsed.Before(cands[j].lastUsed) })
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
		o := cands[pick]
		gain += c.evictGain(o, now, s)
		if pName := parentService(o.cfg.Name); plan.candCount[pName] > 0 {
			plan.candCount[pName]--
			if plan.candCount[pName] == 0 {
				gain += plan.evictBonus[pName]
			}
		}
		pick++
	}
	for _, o := range cands[:pick] {
		o.phase = Unloading
		o.lastEnd = time.Time{} // a failed unload leaves it idle, not back in grace
		c.out = append(c.out, Decision{Kind: DecideUnload, Unit: o.cfg.Name, Reason: "evict",
			For: u.cfg.Name, NeedMiB: need, HeadroomMiB: realRoom, UsedMiB: used(o, s)})
	}
	return pick
}

func parentService(unit string) string {
	svc, _, ok := strings.Cut(unit, "/")
	if !ok {
		return ""
	}
	return svc
}

func (c *Core) hasParentVRAM(o *unitState, s VRAMSnapshot) bool {
	pName := parentService(o.cfg.Name)
	if pName == "" {
		return false
	}
	p := c.units[pName]
	return p != nil && p.cfg.Pin && used(p, s) > 0
}

type parentPlan struct {
	pendingBonus int
	evictBonus   map[string]int
	evictTotal   int
	candCount    map[string]int
}

// parentEvictPlan accounts for runner VRAM sitting on a pinned multi-model
// service unit (e.g. Ollama runner overhead beyond /api/ps size_vram). When
// every non-stopped child model of that parent is either an eviction candidate
// or already unloading, unloading them releases the parent's runner VRAM too
// (gpusched-2st).
func (c *Core) parentEvictPlan(u *unitState, now time.Time, prio config.Priority, s VRAMSnapshot, cands []*unitState) parentPlan {
	plan := parentPlan{evictBonus: map[string]int{}, candCount: map[string]int{}}
	candSet := make(map[*unitState]bool, len(cands))
	for _, o := range cands {
		candSet[o] = true
	}
	blocked := map[string]bool{}
	candCount := map[string]int{}
	unloadCount := map[string]int{}
	for _, n := range c.order {
		o := c.units[n]
		pName := parentService(o.cfg.Name)
		if pName == "" {
			continue
		}
		p := c.units[pName]
		if p == nil || !p.cfg.Pin || p == u || used(p, s) <= 0 || p.active() || (prio == config.Batch && p.busy(now)) {
			continue
		}
		if candSet[o] {
			candCount[pName]++
		} else if o.phase == Unloading {
			unloadCount[pName]++
		} else if o.phase != Stopped || o.parked {
			blocked[pName] = true
		}
	}
	for _, n := range c.order {
		p := c.units[n]
		if !p.cfg.Pin || blocked[n] {
			continue
		}
		switch {
		case candCount[n] > 0:
			v := used(p, s)
			plan.evictBonus[n] = v
			plan.evictTotal += v
			plan.candCount[n] = candCount[n]
		case unloadCount[n] > 0:
			plan.pendingBonus += used(p, s)
		}
	}
	return plan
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
