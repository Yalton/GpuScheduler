package app

import (
	"context"
	"sync"

	"gpusched/internal/config"
	"gpusched/internal/lifecycle"
)

// control is the sched.Control of one service unit, over its lifecycle
// driver.
type control struct {
	a   *App
	svc *config.Service
	drv lifecycle.Driver

	mu sync.Mutex
	// soft is set when an unload freed the VRAM with an http action and the
	// service is still running (ComfyUI's /free). Reconciliation then reports
	// the unit stopped, as the scheduler does after the unload, until it is
	// started again, its process goes away, or it holds more than softMiB +
	// softSlackMiB (something loaded it outside gpusched).
	soft    bool
	softMiB int
	// next is the first unload action still to run after a soft unload (0:
	// none). With soft and next > 0 the unit is parked (sched.Parker): the
	// next Unload runs svc.Unload[next:], which stops it (gpusched-v4a).
	next int
	// gen counts starts and unloads. Reconciliation drops its IsRunning
	// answer if gen moved while it asked, so a stale answer cannot undo a
	// start or unload that finished meanwhile.
	gen uint64
}

const softSlackMiB = 512

func (c *control) Start(ctx context.Context) error {
	err := c.drv.Start(ctx)
	c.mu.Lock()
	c.gen++
	if err == nil {
		c.soft, c.next = false, 0
	}
	c.mu.Unlock()
	return err
}

func (c *control) WaitReady(ctx context.Context) error {
	if err := lifecycle.WaitReady(ctx, c.svc); err != nil {
		return err
	}
	c.a.poller.SetLoaded(c.svc.Name, true)
	return nil
}

// Warm implements sched.Warmer with the service's keep_loaded.warm action.
func (c *control) Warm(ctx context.Context) error { return lifecycle.Warm(ctx, c.svc, c.drv) }

// Unload runs the service's unload actions; each one is confirmed by the VRAM
// view (view.waitReleased), so when it returns nil the scheduler already sees
// the memory gone. For a parked unit it runs only the actions left after the
// one that freed the VRAM (stop). The busy probe is paused before a stop
// action, so a deliberate stop does not log probe failures (gpusched-1e1).
func (c *control) Unload(ctx context.Context) error {
	name := c.svc.Name
	before := c.a.view.Snapshot().UsedMiB[name]
	c.mu.Lock()
	from := 0
	if c.soft {
		from = c.next
	}
	c.mu.Unlock()
	u := &lifecycle.Unloader{
		Driver: pauseThenStop{Driver: c.drv, pause: func() { c.a.poller.SetLoaded(name, false) }},
		Release: func(ctx context.Context) error {
			return c.a.view.waitReleased(ctx, c.a.ctx.Done(), name, before)
		},
	}
	res, err := u.UnloadFrom(ctx, c.svc, from)
	if err != nil {
		c.mu.Lock()
		c.gen++
		c.mu.Unlock()
		return err
	}
	after := c.a.view.Snapshot().UsedMiB[name]
	c.a.log.Info("unload confirmed", "unit", name, "action", res.Kind, "action_index", res.Index,
		"used_before_mib", before, "used_after_mib", after)
	c.mu.Lock()
	c.gen++
	c.soft, c.softMiB, c.next = res.Kind != "stop", after, 0
	if c.soft && res.Index+1 < len(c.svc.Unload) {
		c.next = res.Index + 1
	}
	parked := c.next > 0
	c.mu.Unlock()
	if parked {
		c.a.log.Info("parked", "unit", name, "used_mib", after, "next_action_index", res.Index+1)
	}
	c.a.poller.SetLoaded(name, false)
	return nil
}

// Parked implements sched.Parker: the last unload freed the VRAM with an http
// action, the service still runs, and unload actions remain.
func (c *control) Parked() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.soft && c.next > 0
}

// pauseThenStop pauses the unit's busy probe before stopping it.
type pauseThenStop struct {
	lifecycle.Driver
	pause func()
}

func (d pauseThenStop) Stop(ctx context.Context) error {
	d.pause()
	return d.Driver.Stop(ctx)
}

// reconcile asks the driver whether the unit is running and tells the
// broker: IsRunning, corrected by a soft unload (reported as stopped, and
// parked if unload actions remain), or, if the driver cannot tell, whether
// the unit holds VRAM. The broker is told under c.mu, so a start or unload
// that finishes while the driver is being asked (gen moved) discards the
// answer instead of being undone by it.
func (c *control) reconcile(ctx context.Context, usedMiB int, set func(running, parked bool)) error {
	c.mu.Lock()
	gen := c.gen
	c.mu.Unlock()
	running, err := c.drv.IsRunning(ctx)
	if err != nil {
		running = usedMiB > 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != gen {
		return err
	}
	parked := false
	if c.soft {
		switch {
		case !running && err == nil:
			c.soft, c.next = false, 0 // the process is gone
		case !running: // the driver cannot tell and nothing is held: keep
			parked = c.next > 0
		case usedMiB <= c.softMiB+softSlackMiB:
			running, parked = false, c.next > 0
		default:
			c.soft, c.next = false, 0 // loaded outside gpusched
		}
	}
	set(running, parked)
	return err
}
