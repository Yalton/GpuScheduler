package app

import (
	"context"

	"gpusched/internal/config"
	"gpusched/internal/lifecycle"
)

// RootRegistry is implemented by attributors that map a command-driver
// service to a root PID (*attrib.Resolver does).
type RootRegistry interface {
	RegisterRoot(service string, pid int)
	UnregisterRoot(service string)
}

// attribute wraps a command driver that knows its root PID (lifecycle.pidfile)
// so the PID is registered with the attributor after Start and dropped after
// Stop. A command service without a pidfile is logged once: its VRAM counts
// as foreign. Other drivers are returned unchanged.
func (a *App) attribute(svc *config.Service, drv lifecycle.Driver) lifecycle.Driver {
	if svc.Lifecycle.Driver == "command" && svc.Lifecycle.Pidfile == "" {
		a.log.Warn("command service has no lifecycle.pidfile: its VRAM will count as foreign", "service", svc.Name)
		return drv
	}
	pd, ok := drv.(lifecycle.RootPIDer)
	reg, ok2 := a.deps.Attributor.(RootRegistry)
	if !ok || !ok2 {
		return drv
	}
	d := &rootDriver{Driver: drv, pd: pd, reg: reg, name: svc.Name}
	d.register() // already running when gpusched started
	return d
}

type rootDriver struct {
	lifecycle.Driver
	pd   lifecycle.RootPIDer
	reg  RootRegistry
	name string
}

func (d *rootDriver) register() {
	if pid := d.pd.RootPID(); pid != 0 {
		d.reg.RegisterRoot(d.name, pid)
	}
}

func (d *rootDriver) Start(ctx context.Context) error {
	err := d.Driver.Start(ctx)
	if err == nil {
		d.reg.UnregisterRoot(d.name) // a previous run's PID
		d.register()
	}
	return err
}

func (d *rootDriver) Stop(ctx context.Context) error {
	err := d.Driver.Stop(ctx)
	if err == nil {
		d.reg.UnregisterRoot(d.name)
	}
	return err
}
