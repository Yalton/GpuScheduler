// Package app wires gpusched together (docs/design.md section 3): the NVML
// sampler and VRAM attribution feed the scheduler's VRAM view; each service
// gets a sched.Control over its lifecycle driver; busy probes, Ollama model
// trackers and footprint learning report to the broker; a reconciliation loop
// keeps the broker in step with what is really running; and the admin
// listener serves /status, /metrics and manual start and unload.
//
// cmd/gpusched only parses flags, opens the GPU and binds listeners, so the
// whole wiring runs in tests against a fake GPU and fake drivers.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"gpusched/internal/admin"
	"gpusched/internal/attrib"
	"gpusched/internal/busy"
	"gpusched/internal/config"
	"gpusched/internal/gpu"
	"gpusched/internal/learn"
	"gpusched/internal/lifecycle"
	"gpusched/internal/models"
	"gpusched/internal/profiles"
	"gpusched/internal/proxy"
	"gpusched/internal/sched"
)

// DefaultReconcileEvery is how often reconciliation runs (design section 3).
const DefaultReconcileEvery = 5 * time.Second

// Attributor splits a GPU sample between services. *attrib.Resolver
// implements it.
type Attributor interface {
	Attribute(ctx context.Context, smp gpu.Sample) attrib.Attribution
}

// Deps are the parts of the outside world App uses. GPU is required.
type Deps struct {
	GPU gpu.GPU
	// Attributor defaults to attrib.New(cfg, attrib.Options{}).
	Attributor Attributor
	// NewDriver defaults to lifecycle.New.
	NewDriver func(*config.Service) (lifecycle.Driver, error)
	// Log defaults to a discarding logger.
	Log *slog.Logger
	// ReconcileEvery defaults to DefaultReconcileEvery.
	ReconcileEvery time.Duration
}

// App is a wired gpusched. Build it with New, call Start, serve AdminHandler
// and ServiceHandlers, and Close it on shutdown.
type App struct {
	cfg  *config.Config
	deps Deps
	log  *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	sampler  *gpu.Sampler
	view     *view
	broker   *sched.Broker
	learner  *learn.Learner
	poller   *busy.Poller
	trackers map[string]*models.Tracker // by service
	controls map[string]*control        // by service
	metrics  *metrics
	jobs     *jobQueue
	seeds    peakSeeds

	busyUnits int // units busy now; guarded by the broker's lock (hooks)
	closeOnce sync.Once

	adminH   http.Handler
	services map[string]http.Handler
}

// New wires everything but starts nothing.
func New(cfg *config.Config, deps Deps) (*App, error) {
	if deps.GPU == nil {
		return nil, errors.New("app: no GPU")
	}
	if deps.Log == nil {
		deps.Log = slog.New(slog.DiscardHandler)
	}
	if deps.Attributor == nil {
		deps.Attributor = attrib.New(cfg, attrib.Options{})
	}
	if deps.NewDriver == nil {
		deps.NewDriver = func(s *config.Service) (lifecycle.Driver, error) { return lifecycle.New(s) }
	}
	if deps.ReconcileEvery <= 0 {
		deps.ReconcileEvery = DefaultReconcileEvery
	}
	a := &App{
		cfg: cfg, deps: deps, log: deps.Log,
		sampler:  gpu.NewSampler(deps.GPU, cfg.GPU.SampleHz),
		trackers: map[string]*models.Tracker{},
		controls: map[string]*control{},
		services: map[string]http.Handler{},
		seeds:    peakSeeds{size: map[string]int{}, estimate: map[string]int{}},
	}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	a.jobs = newJobQueue()

	// Model trackers and the view that merges their /api/ps sizes.
	var trackers []*models.Tracker
	ctls := map[string]sched.Control{}
	for _, name := range cfg.ServiceNames() {
		svc := cfg.Services[name]
		if svc.Models == nil {
			continue
		}
		tr, err := models.New(svc, models.Options{
			Log: a.log,
			OnPoll: func(l models.Loaded) {
				a.seedLoaded(name, l)
				a.view.remerge()
				// A model's size_vram is what it learns from (gpusched-m83):
				// record it now, not only at the next NVML sample.
				a.learner.Observe(l.At, a.view.Learnable())
				a.broker.Refresh()
			},
			OnUnit: a.seedEstimate,
		})
		if err != nil {
			a.cancel()
			return nil, err
		}
		a.trackers[name] = tr
		trackers = append(trackers, tr)
		for unit, c := range tr.Controls() {
			ctls[unit] = c
		}
	}
	a.view = newView(trackers)

	// One Control per service unit.
	for _, name := range cfg.ServiceNames() {
		svc := cfg.Services[name]
		drv, err := deps.NewDriver(svc)
		if err != nil {
			a.cancel()
			return nil, err
		}
		drv = a.attribute(svc, drv)
		c := &control{a: a, svc: svc, drv: drv}
		a.controls[name] = c
		ctls[name] = c
	}

	a.metrics = newMetrics(func() sched.Status { return a.broker.Status() })
	a.broker = sched.NewBroker(sched.Options{
		ReserveMiB: cfg.GPU.ReserveMiB,
		Units:      sched.UnitsFromConfig(cfg),
		View:       a.view,
		Controls:   ctls,
		Log:        a.log,
		Hooks: sched.Hooks{
			Decision:   a.onDecision,
			Busy:       a.onBusy,
			StartDone:  a.metrics.startDone,
			UnloadDone: a.metrics.unloadDone,
		},
	})
	for _, tr := range trackers {
		tr.Attach(a.broker)
	}

	a.learner = learn.New(learn.Options{
		StatePath: cfg.StateFile,
		OnPeak: func(unit string, mib int) {
			a.log.Info("learned peak", "unit", unit, "peak_mib", mib)
			a.seedPeak(unit, mib)
		},
		Logf: func(format string, args ...any) { a.log.Warn(fmt.Sprintf(format, args...)) },
	})

	var err error
	a.poller, err = busy.New(a.ctx, cfg.Services, busy.Options{Notify: a.broker.SetBusy, Logger: a.log})
	if err != nil {
		a.cancel()
		a.broker.Close()
		return nil, err
	}

	a.adminH = admin.New(admin.Options{Scheduler: a.broker, Unloader: a.broker, Metrics: a.metrics.handler()})
	for _, name := range cfg.ServiceNames() {
		var opts []proxy.Option
		var s sched.Scheduler = a.broker
		if tr := a.trackers[name]; tr != nil {
			opts = append(opts, proxy.WithModels(tr))
			s = pollOnRelease{Scheduler: a.broker, tr: tr}
		}
		if pc := cfg.Services[name].Profiles; pc != nil {
			m, err := profiles.New(pc)
			if err != nil {
				a.cancel()
				a.broker.Close()
				return nil, fmt.Errorf("service %s: %w", name, err)
			}
			opts = append(opts, proxy.WithProfiles(m))
		}
		a.services[name] = proxy.New(cfg.Services[name], s, a.log, opts...)
	}
	return a, nil
}

// AdminHandler serves the admin listener.
func (a *App) AdminHandler() http.Handler { return a.adminH }

// ServiceHandlers returns the proxy of each service, by service name.
func (a *App) ServiceHandlers() map[string]http.Handler { return a.services }

// Broker is the scheduler (tests, and the admin handler).
func (a *App) Broker() *sched.Broker { return a.broker }

// Start reads the GPU once, reconciles once, and then runs the sampler, the
// model trackers and the reconciliation loop until Close. It fails if the
// first GPU reading fails.
func (a *App) Start() error {
	smp, err := a.sampler.SampleNow()
	if err != nil {
		return fmt.Errorf("first GPU reading: %w", err)
	}
	a.onSample(smp)
	for _, tr := range a.trackers {
		if _, err := tr.Poll(a.ctx); err != nil {
			a.log.Warn("models probe failed", "err", err)
		}
	}
	a.reconcile()
	st := a.broker.Status()
	a.log.Info("reconciled", "gpu_total_mib", st.GPU.TotalMiB, "foreign_mib", st.GPU.ForeignMiB,
		"headroom_mib", st.GPU.HeadroomMiB, "units", unitStateMap(st))

	a.sampler.OnSample = a.onSample
	a.goRun(a.sampler.Run)
	for _, tr := range a.trackers {
		a.goRun(tr.Run)
	}
	a.goRun(a.reconcileLoop)
	a.goRun(a.jobs.run)
	return nil
}

// Close stops everything, saves the learned footprints, and waits for starts
// and unloads in progress (bounded by their own timeouts).
func (a *App) Close() { a.closeOnce.Do(a.close) }

func (a *App) close() {
	a.cancel()
	a.poller.Close()
	a.wg.Wait()
	a.jobs.drain()
	if err := a.learner.Close(); err != nil {
		a.log.Warn("saving state", "err", err)
	}
	a.broker.Close()
}

func (a *App) goRun(f func(context.Context)) {
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		f(a.ctx)
	}()
}

// onSample attributes a sample, publishes it to the scheduler and the
// learner, and re-evaluates the queue.
func (a *App) onSample(smp gpu.Sample) {
	ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
	at := a.deps.Attributor.Attribute(ctx, smp)
	cancel()
	if at.Err != nil {
		a.log.Debug("attribution incomplete", "err", at.Err)
	}
	a.view.setSample(sched.VRAMSnapshot{TotalMiB: smp.Memory.TotalMiB, ForeignMiB: at.ForeignMiB, UsedMiB: at.ServiceMiB})
	a.learner.Observe(smp.Time, a.view.Learnable())
	a.broker.Refresh()
}

// onDecision is the broker's decision hook (called under the broker's lock):
// metrics, and admissions for the busy probe, so that a probe that cannot
// answer while a job starts does not make the unit look idle (gpusched-j5m).
func (a *App) onDecision(d sched.Decision) {
	a.metrics.decision(d)
	if d.Kind == sched.DecideAdmit && !d.Light && !d.Upgrade && a.poller != nil {
		a.poller.Admitted(d.Unit)
	}
}

// onBusy is the broker's busy hook (called under the broker's lock): sample
// fast while anything is busy, and hand job boundaries to the learner off the
// lock, since the learner may call back into the broker (OnPeak).
func (a *App) onBusy(unit string, busy bool) {
	if busy {
		a.busyUnits++
	} else {
		a.busyUnits--
	}
	a.sampler.SetFast(a.busyUnits > 0)
	a.jobs.push(func() {
		if busy {
			a.learner.JobStarted(unit)
		} else {
			a.learner.JobEnded(unit)
		}
	})
}

func (a *App) reconcileLoop(ctx context.Context) {
	t := time.NewTicker(a.deps.ReconcileEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			a.reconcile()
		}
	}
}

// reconcile brings the broker in line with reality: which services are
// running (driver IsRunning, or holding VRAM if the driver cannot tell), busy
// polling for the loaded ones, and learned peaks for units added since the
// state file was read. Ollama's /api/ps is polled by each tracker on its own.
func (a *App) reconcile() {
	ctx, cancel := context.WithTimeout(a.ctx, 10*time.Second)
	defer cancel()
	snap := a.view.Snapshot()
	for _, name := range a.cfg.ServiceNames() {
		err := a.controls[name].reconcile(ctx, snap.UsedMiB[name], func(running, parked bool) {
			a.broker.SetRunning(name, running)
			a.broker.SetParked(name, parked)
		})
		if err != nil && ctx.Err() == nil {
			a.log.Warn("reconcile: cannot tell if running", "service", name, "err", err, "holds_mib", snap.UsedMiB[name])
		}
	}
	for _, s := range a.broker.Status().Services {
		switch s.State {
		case "idle", "busy":
			a.poller.SetLoaded(s.Name, true)
		case "stopped", "parked":
			a.poller.SetLoaded(s.Name, false)
		}
		if s.LearnedMiB == 0 {
			a.seedPeak(s.Name, a.learner.Peak(s.Name)) // units added since the state file was read
		}
	}
}

// peakSeeds are what a unit's learned peak starts from before footprint
// learning has seen a job of it (gpusched-wxt): the largest size_vram that
// /api/ps reported for a model unit, and the first estimate (models.tags file
// size) of a model never loaded.
type peakSeeds struct {
	mu       sync.Mutex
	size     map[string]int // by unit
	estimate map[string]int // by unit
}

// seedPeak sets unit's learned peak in the broker to max(learned, the
// largest size_vram seen), where learned is the learner's peak, or, if both
// are 0, to the estimate. The estimate is only a first guess: it gives way to
// measurements even if it was higher. seeds.mu is held across the broker call
// so that concurrent seeds of one unit land in order (lock order: tracker,
// seeds, broker).
func (a *App) seedPeak(unit string, learned int) {
	a.seeds.mu.Lock()
	defer a.seeds.mu.Unlock()
	v := max(learned, a.seeds.size[unit])
	if v == 0 {
		v = a.seeds.estimate[unit]
	}
	if v > 0 {
		a.broker.SetLearnedPeak(unit, v)
	}
}

// seedEstimate is models.Options.OnUnit: a model unit was just added.
func (a *App) seedEstimate(unit string, estimateMiB int) {
	if estimateMiB > 0 {
		a.seeds.mu.Lock()
		a.seeds.estimate[unit] = estimateMiB
		a.seeds.mu.Unlock()
	}
	a.seedPeak(unit, a.learner.Peak(unit))
}

// seedLoaded raises the seed of each model in a /api/ps reading to its
// size_vram.
func (a *App) seedLoaded(service string, l models.Loaded) {
	for m, mib := range l.Models {
		unit := sched.UnitKey(service, m)
		a.seeds.mu.Lock()
		raised := mib > a.seeds.size[unit]
		if raised {
			a.seeds.size[unit] = mib
		}
		a.seeds.mu.Unlock()
		if raised {
			a.seedPeak(unit, a.learner.Peak(unit))
		}
	}
}

// pollOnRelease is the scheduler a models service's proxy uses: when a model
// request ends, its tracker probes /api/ps at once instead of up to an
// interval later, so a model the request loaded gets its size_vram (and
// leaves the loading state) right away (gpusched-3ab).
type pollOnRelease struct {
	sched.Scheduler
	tr *models.Tracker
}

func (p pollOnRelease) Admit(ctx context.Context, req sched.Request) (sched.Ticket, error) {
	t, err := p.Scheduler.Admit(ctx, req)
	if err == nil && req.Model != "" {
		release := t.Release
		t.Release = func() {
			release()
			p.tr.PollSoon()
		}
	}
	return t, err
}

func unitStateMap(st sched.Status) map[string]string {
	m := map[string]string{}
	for _, s := range st.Services {
		m[s.Name] = s.State
	}
	return m
}

// jobQueue runs functions in order on its own goroutine.
type jobQueue struct {
	mu    sync.Mutex
	items []func()
	kick  chan struct{}
}

func newJobQueue() *jobQueue { return &jobQueue{kick: make(chan struct{}, 1)} }

func (q *jobQueue) push(f func()) {
	q.mu.Lock()
	q.items = append(q.items, f)
	q.mu.Unlock()
	select {
	case q.kick <- struct{}{}:
	default:
	}
}

func (q *jobQueue) run(ctx context.Context) {
	for {
		q.drain()
		select {
		case <-ctx.Done():
			return
		case <-q.kick:
		}
	}
}

func (q *jobQueue) drain() {
	for {
		q.mu.Lock()
		items := q.items
		q.items = nil
		q.mu.Unlock()
		if len(items) == 0 {
			return
		}
		for _, f := range items {
			f()
		}
	}
}
