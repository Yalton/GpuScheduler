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
	// started again or holds more than softMiB + softSlackMiB (something
	// loaded it outside gpusched).
	soft    bool
	softMiB int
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
		c.soft = false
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

// Unload runs the service's unload actions; each one is confirmed by the VRAM
// view (view.waitReleased), so when it returns nil the scheduler already sees
// the memory gone.
func (c *control) Unload(ctx context.Context) error {
	name := c.svc.Name
	before := c.a.view.Snapshot().UsedMiB[name]
	u := &lifecycle.Unloader{
		Driver: c.drv,
		Release: func(ctx context.Context) error {
			return c.a.view.waitReleased(ctx, c.a.ctx.Done(), name, before)
		},
	}
	res, err := u.Unload(ctx, c.svc)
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
	c.soft, c.softMiB = res.Kind != "stop", after
	c.mu.Unlock()
	c.a.poller.SetLoaded(name, false)
	return nil
}

// reconcile asks the driver whether the unit is running and tells the
// broker: IsRunning, corrected by a soft unload, or, if the driver cannot
// tell, whether the unit holds VRAM. The broker is told under c.mu, so a
// start or unload that finishes while the driver is being asked (gen moved)
// discards the answer instead of being undone by it.
func (c *control) reconcile(ctx context.Context, usedMiB int, set func(running bool)) error {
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
	if c.soft && running {
		if usedMiB <= c.softMiB+softSlackMiB {
			running = false
		} else {
			c.soft = false
		}
	}
	set(running)
	return err
}
