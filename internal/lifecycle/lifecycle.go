// Package lifecycle starts and stops GPU services (drivers docker, compose,
// systemd, command and none), waits for them to become ready, and runs their
// unload actions. It does not import the GPU or scheduler packages: the
// scheduler passes a release callback that waits for NVML.
package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"text/template"
	"time"

	"gpusched/internal/config"
)

// Driver controls one service.
type Driver interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	IsRunning(ctx context.Context) (bool, error)
}

// Runner runs an external command and returns its combined output.
type Runner interface {
	Run(ctx context.Context, name string, args ...string) ([]byte, error)
}

// ExecRunner is the production Runner (exec.CommandContext).
type ExecRunner struct{}

func (ExecRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, name, args...).CombinedOutput()
}

// DefaultDockerSocket is the Docker Engine socket used when none is given.
const DefaultDockerSocket = "/var/run/docker.sock"

// DefaultReleaseTimeout is how long Unload waits for the release callback
// after each action.
const DefaultReleaseTimeout = 30 * time.Second

type options struct {
	runner Runner
	socket string
}

// Option configures New.
type Option func(*options)

// WithRunner replaces the command runner (tests).
func WithRunner(r Runner) Option { return func(o *options) { o.runner = r } }

// WithDockerSocket sets the Docker Engine unix socket path.
func WithDockerSocket(path string) Option { return func(o *options) { o.socket = path } }

// New builds the Driver for svc.Lifecycle.
func New(svc *config.Service, opts ...Option) (Driver, error) {
	o := options{runner: ExecRunner{}, socket: DefaultDockerSocket}
	for _, f := range opts {
		f(&o)
	}
	l := svc.Lifecycle
	switch l.Driver {
	case "docker":
		return newDocker(l.Container, o.socket), nil
	case "compose":
		return &composeDriver{file: l.File, service: l.Service, run: o.runner}, nil
	case "systemd":
		return &systemdDriver{unit: l.Unit, user: l.User, run: o.runner}, nil
	case "command":
		return &commandDriver{start: l.Start, stop: l.Stop, pidfile: l.Pidfile, run: o.runner}, nil
	case "none":
		return noneDriver{}, nil
	}
	return nil, fmt.Errorf("service %s: unknown lifecycle driver %q", svc.Name, l.Driver)
}

// ErrNoStop is returned by Stop for driver none.
var ErrNoStop = errors.New("lifecycle: driver none cannot be stopped")

type noneDriver struct{}

func (noneDriver) Start(context.Context) error             { return nil }
func (noneDriver) Stop(context.Context) error              { return ErrNoStop }
func (noneDriver) IsRunning(context.Context) (bool, error) { return true, nil }

// compose

type composeDriver struct {
	file, service string
	run           Runner
}

func (d *composeDriver) Start(ctx context.Context) error {
	return runCheck(ctx, d.run, "docker", "compose", "-f", d.file, "up", "-d", d.service)
}

func (d *composeDriver) Stop(ctx context.Context) error {
	return runCheck(ctx, d.run, "docker", "compose", "-f", d.file, "stop", d.service)
}

func (d *composeDriver) IsRunning(ctx context.Context) (bool, error) {
	out, err := d.run.Run(ctx, "docker", "compose", "-f", d.file, "ps", "-q", "--status", "running", d.service)
	if err != nil {
		return false, cmdErr("docker compose ps", out, err)
	}
	return len(bytes.TrimSpace(out)) > 0, nil
}

// systemd

type systemdDriver struct {
	unit string
	user bool
	run  Runner
}

func (d *systemdDriver) args(verb string, rest ...string) []string {
	var a []string
	if d.user {
		a = append(a, "--user")
	}
	a = append(a, verb)
	a = append(a, rest...)
	return a
}

func (d *systemdDriver) Start(ctx context.Context) error {
	return runCheck(ctx, d.run, "systemctl", d.args("start", d.unit)...)
}

func (d *systemdDriver) Stop(ctx context.Context) error {
	return runCheck(ctx, d.run, "systemctl", d.args("stop", d.unit)...)
}

// IsRunning uses `systemctl is-active`, which exits non-zero for any state
// but "active"; a non-zero exit with output is "not running", not a failure.
func (d *systemdDriver) IsRunning(ctx context.Context) (bool, error) {
	out, err := d.run.Run(ctx, "systemctl", d.args("is-active", d.unit)...)
	state := strings.TrimSpace(string(out))
	if state == "active" {
		return true, nil
	}
	if err != nil && state == "" {
		return false, cmdErr("systemctl is-active", out, err)
	}
	return false, nil
}

// command

// pidWait and pidPoll bound how long Start waits for the pidfile to appear
// (the start command may daemonize and write it a moment later).
var (
	pidWait = 10 * time.Second
	pidPoll = 100 * time.Millisecond
)

// procRoot is where /proc is read from (tests point it at a fixture).
var procRoot = "/proc"

// RootPIDer is implemented by drivers that know the PID of the service's root
// process, so VRAM can be attributed to it.
type RootPIDer interface {
	// RootPID returns the live root PID, or 0 if there is none.
	RootPID() int
}

// commandDriver has no status query of its own. With a pidfile, IsRunning
// asks whether the PID in it is alive; without one it reports whether the
// last Start succeeded and no Stop has succeeded since.
type commandDriver struct {
	start, stop, pidfile string
	run                  Runner
	running              atomic.Bool
}

func (d *commandDriver) Start(ctx context.Context) error {
	if d.pidfile != "" {
		// A stale pidfile would be read as the new process's PID.
		if err := os.Remove(d.pidfile); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove stale pidfile: %w", err)
		}
	}
	if err := runCheck(ctx, d.run, "sh", "-c", d.start); err != nil {
		return err
	}
	d.running.Store(true)
	if d.pidfile == "" {
		return nil
	}
	deadline := time.Now().Add(pidWait)
	for d.RootPID() == 0 {
		if time.Now().After(deadline) {
			return fmt.Errorf("start command ran but pidfile %s has no live PID after %s", d.pidfile, pidWait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pidPoll):
		}
	}
	return nil
}

// RootPID reads the pidfile and returns its PID if /proc/<pid> exists, else 0.
func (d *commandDriver) RootPID() int {
	if d.pidfile == "" {
		return 0
	}
	b, err := os.ReadFile(d.pidfile)
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 0 {
		return 0
	}
	if _, err := os.Stat(filepath.Join(procRoot, strconv.Itoa(pid))); err != nil {
		return 0
	}
	return pid
}

func (d *commandDriver) Stop(ctx context.Context) error {
	if err := runCheck(ctx, d.run, "sh", "-c", d.stop); err != nil {
		return err
	}
	d.running.Store(false)
	return nil
}

func (d *commandDriver) IsRunning(context.Context) (bool, error) {
	if d.pidfile != "" {
		return d.RootPID() != 0, nil
	}
	return d.running.Load(), nil
}

func runCheck(ctx context.Context, r Runner, name string, args ...string) error {
	out, err := r.Run(ctx, name, args...)
	if err != nil {
		return cmdErr(name+" "+strings.Join(args, " "), out, err)
	}
	return nil
}

func cmdErr(what string, out []byte, err error) error {
	if s := strings.TrimSpace(string(out)); s != "" {
		return fmt.Errorf("%s: %w: %s", what, err, s)
	}
	return fmt.Errorf("%s: %w", what, err)
}

// WaitReady blocks until svc is ready or its start_timeout passes. With a
// ready block it polls GET upstream+ready.path for 200; without one it waits
// for a TCP connection to the upstream.
func WaitReady(ctx context.Context, svc *config.Service) error {
	timeout := config.DefaultStartTimeout
	if svc.StartTimeout != nil {
		timeout = svc.StartTimeout.Duration
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var probe func(context.Context) error
	if svc.Ready != nil {
		target := upstreamBase(svc) + svc.Ready.Path
		client := &http.Client{Timeout: 5 * time.Second}
		probe = func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
			if err != nil {
				return err
			}
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("GET %s: status %d", target, resp.StatusCode)
			}
			return nil
		}
	} else {
		addr, err := upstreamAddr(svc)
		if err != nil {
			return err
		}
		probe = func(ctx context.Context) error {
			d := net.Dialer{Timeout: 2 * time.Second}
			c, err := d.DialContext(ctx, "tcp", addr)
			if err != nil {
				return err
			}
			return c.Close()
		}
	}

	var last error
	for {
		if last = probe(ctx); last == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("service %s not ready after %s: %w", svc.Name, timeout, last)
		case <-time.After(readyInterval):
		}
	}
}

var readyInterval = 500 * time.Millisecond

func upstreamBase(svc *config.Service) string { return strings.TrimRight(svc.Upstream, "/") }

func upstreamAddr(svc *config.Service) (string, error) {
	u := svc.UpstreamURL
	if u == nil {
		var err error
		if u, err = url.Parse(svc.Upstream); err != nil {
			return "", err
		}
	}
	if u.Port() != "" {
		return u.Host, nil
	}
	port := "80"
	if u.Scheme == "https" {
		port = "443"
	}
	return net.JoinHostPort(u.Hostname(), port), nil
}

// ReleaseFunc waits until the service's VRAM is confirmed free (the scheduler
// backs it with NVML). It must return nil only on confirmation. Unload
// bounds each call with ReleaseTimeout.
type ReleaseFunc func(ctx context.Context) error

// UnloadResult says which action freed the VRAM.
type UnloadResult struct {
	Index int    // index into the action list that was run
	Kind  string // "http" or "stop"
}

// Unloader runs unload actions for a service.
type Unloader struct {
	Driver         Driver       // used by the stop action
	Release        ReleaseFunc  // required
	Client         *http.Client // optional
	ReleaseTimeout time.Duration
}

// UnloadData is the template data for http action bodies.
type UnloadData struct{ Model string }

// Unload runs svc.Unload in order (default: stop), calling Release after each
// action and stopping at the first that confirms. It returns an error if no
// action freed the VRAM.
func (u *Unloader) Unload(ctx context.Context, svc *config.Service) (UnloadResult, error) {
	actions := svc.Unload
	if len(actions) == 0 {
		if svc.Lifecycle.Driver == "none" {
			return UnloadResult{}, fmt.Errorf("service %s: driver none and no unload actions", svc.Name)
		}
		actions = []config.Action{{Stop: true}}
	}
	return u.run(ctx, svc, actions, UnloadData{})
}

// UnloadFrom runs svc.Unload from index from onwards, like Unload: the rest
// of the actions after an http action that freed the VRAM but left the
// service running (gpusched-v4a). The result's Index counts from the start
// of svc.Unload.
func (u *Unloader) UnloadFrom(ctx context.Context, svc *config.Service, from int) (UnloadResult, error) {
	if from <= 0 {
		return u.Unload(ctx, svc)
	}
	if from >= len(svc.Unload) {
		return UnloadResult{}, fmt.Errorf("service %s: no unload actions after index %d", svc.Name, from-1)
	}
	res, err := u.run(ctx, svc, svc.Unload[from:], UnloadData{})
	if err == nil {
		res.Index += from
	}
	return res, err
}

// UnloadModel unloads one model of a multi-model service with
// svc.Models.Unload, templating {{.Model}} into its body.
func (u *Unloader) UnloadModel(ctx context.Context, svc *config.Service, model string) (UnloadResult, error) {
	if svc.Models == nil {
		return UnloadResult{}, fmt.Errorf("service %s: no models block", svc.Name)
	}
	return u.run(ctx, svc, []config.Action{svc.Models.Unload}, UnloadData{Model: model})
}

func (u *Unloader) run(ctx context.Context, svc *config.Service, actions []config.Action, data UnloadData) (UnloadResult, error) {
	timeout := u.ReleaseTimeout
	if timeout <= 0 {
		timeout = DefaultReleaseTimeout
	}
	var errs []error
	for i, a := range actions {
		kind := "http"
		var err error
		switch {
		case a.Stop:
			kind = "stop"
			if u.Driver == nil {
				err = errors.New("no driver for stop")
			} else {
				err = u.Driver.Stop(ctx)
			}
		case a.HTTP != nil:
			err = u.doHTTP(ctx, svc, a.HTTP, data)
		default:
			err = errors.New("empty action")
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("unload[%d] %s: %w", i, kind, err))
			if ctx.Err() != nil {
				return UnloadResult{}, errors.Join(errs...)
			}
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, timeout)
		err = u.Release(rctx)
		cancel()
		if err == nil {
			return UnloadResult{Index: i, Kind: kind}, nil
		}
		errs = append(errs, fmt.Errorf("unload[%d] %s: VRAM not released: %w", i, kind, err))
		if ctx.Err() != nil {
			break
		}
	}
	return UnloadResult{}, fmt.Errorf("service %s: unload did not free VRAM: %w", svc.Name, errors.Join(errs...))
}

func (u *Unloader) doHTTP(ctx context.Context, svc *config.Service, h *config.HTTPAction, data UnloadData) error {
	var body bytes.Buffer
	if h.Body != "" {
		t, err := template.New("body").Option("missingkey=error").Parse(h.Body)
		if err != nil {
			return fmt.Errorf("body template: %w", err)
		}
		if err := t.Execute(&body, data); err != nil {
			return fmt.Errorf("body template: %w", err)
		}
	}
	method := h.Method
	if method == "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, upstreamBase(svc)+h.Path, &body)
	if err != nil {
		return err
	}
	if body.Len() > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	client := u.Client
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("%s %s: status %d", method, h.Path, resp.StatusCode)
	}
	return nil
}
