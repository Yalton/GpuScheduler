package sched

import (
	"context"
	"time"
)

// Warmer is implemented by a Control whose unit may load its model only on
// the first request. After Start and WaitReady of a keep_loaded reload the
// broker calls Warm, which returns once the model is loaded.
type Warmer interface {
	Warm(ctx context.Context) error
}

// WarmTimeout bounds one Warm call. A request that arrives during a reload
// waits for it, so a stuck one must end.
const WarmTimeout = 5 * time.Minute

// reload is a keep_loaded reload in progress. An unload of the same unit
// cancels it and waits for done, so its Start never lands after the stop.
type reload struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// startReloadLocked runs a DecideStart whose Reason is ReasonKeep.
func (b *Broker) startReloadLocked(unit string) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout(b.units[unit]))
	r := &reload{ctx: ctx, cancel: cancel, done: make(chan struct{})}
	if b.closed {
		cancel()
	}
	b.reloads[unit] = r
	b.spawn(func() { b.runReload(unit, r) })
}

// abortReload gives up a reload of unit, if one is in progress, and waits
// until it has ended.
func (b *Broker) abortReload(unit string) {
	b.mu.Lock()
	r := b.reloads[unit]
	b.mu.Unlock()
	if r != nil {
		r.cancel()
		<-r.done
	}
}

func (b *Broker) runReload(unit string, r *reload) {
	defer close(r.done)
	defer r.cancel()
	ctl, _ := b.control(unit)
	begin := b.opt.Clock.Now()
	err := startAndWait(r.ctx, ctl, unit)
	var warmErr error
	if w, ok := ctl.(Warmer); ok && err == nil {
		ctx, cancel := context.WithTimeout(r.ctx, WarmTimeout)
		warmErr = w.Warm(ctx)
		cancel()
	}
	b.locked(func(now time.Time) {
		delete(b.reloads, unit)
		if b.core.Phase(unit) != Starting {
			b.opt.Log.Info("reload given up", "unit", unit)
			return // aborted for a job; the unload reports the rest
		}
		switch {
		case err != nil:
			b.opt.Log.Warn("reload failed", "unit", unit, "err", err)
		case warmErr != nil:
			b.opt.Log.Warn("reload: started, but loading the model failed", "unit", unit, "err", warmErr)
		default:
			b.opt.Log.Info("reloaded", "unit", unit, "took_ms", now.Sub(begin).Milliseconds(),
				"used_mib", b.opt.View.Snapshot().UsedMiB[unit])
		}
		b.core.StartDone(now, unit, err)
		if warmErr != nil {
			b.core.KeepFailed(now, unit)
		}
		if h := b.opt.Hooks.StartDone; h != nil {
			h(unit, err)
		}
	})
}
