package sched

import (
	"sort"
	"time"

	"gpusched/internal/config"
)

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
