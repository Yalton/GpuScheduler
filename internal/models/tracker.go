package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/itchyny/gojq"

	"gpusched/internal/config"
	"gpusched/internal/lifecycle"
	"gpusched/internal/sched"
)

// DefaultMaxUnits caps the model units a Tracker adds at run time, so a
// client sending arbitrary model names cannot grow the scheduler without
// bound. Past the cap, unknown models go to the service unit.
const DefaultMaxUnits = 256

// Units is what a Tracker needs from the scheduler. *sched.Broker implements
// it.
type Units interface {
	AddUnit(u sched.UnitConfig, ctl sched.Control) bool
	SetRunning(unit string, running bool)
}

// Loaded is one reading of the models the server has loaded: model name (as
// the unit spells it) to VRAM in MiB, from size_vram in /api/ps (0 if the
// probe reply has no size for it).
type Loaded struct {
	At     time.Time
	Models map[string]int
}

// Options configures a Tracker. Every field is optional.
type Options struct {
	Client *http.Client
	Log    *slog.Logger
	// MaxUnits caps run-time model units (default DefaultMaxUnits).
	MaxUnits int
	// ReleasePoll is how often an unload re-reads the probe to confirm the
	// model is gone (default 500ms).
	ReleasePoll time.Duration
	// StartGrace is how long after its (no-op) start a model may be missing
	// from the probe, while the server is still loading it, before
	// reconciliation marks it stopped (default the service's start_timeout).
	StartGrace time.Duration
	// OnPoll is called after each successful probe, e.g. to call
	// Broker.Refresh so new sizes re-evaluate the queue.
	OnPoll func(Loaded)
}

// Tracker runs model mode for one service with a models block.
type Tracker struct {
	svc   *config.Service
	ex    *Extractor
	probe *gojq.Code // nil without models.loaded
	opt   Options

	mu       sync.Mutex
	units    Units
	known    map[string]bool      // model names that have a unit
	added    int                  // units added at run time
	expected map[string]time.Time // started, not yet seen in the probe
	loaded   Loaded
}

// New builds a Tracker for svc, which must have a models block. Units for the
// models in models.vram_mib are expected to exist already
// (sched.UnitsFromConfig); give the broker their Controls() and then Attach it.
func New(svc *config.Service, opt Options) (*Tracker, error) {
	if svc.Models == nil {
		return nil, fmt.Errorf("service %s: no models block", svc.Name)
	}
	ex, err := NewExtractor(svc.Models.Key)
	if err != nil {
		return nil, fmt.Errorf("service %s: %w", svc.Name, err)
	}
	t := &Tracker{svc: svc, ex: ex, known: map[string]bool{}, expected: map[string]time.Time{}}
	if l := svc.Models.Loaded; l != nil {
		q, err := gojq.Parse(l.Probe.Expr)
		if err != nil {
			return nil, fmt.Errorf("service %s: models.loaded.probe.expr: %w", svc.Name, err)
		}
		if t.probe, err = gojq.Compile(q); err != nil {
			return nil, fmt.Errorf("service %s: models.loaded.probe.expr: %w", svc.Name, err)
		}
	}
	if opt.Client == nil {
		opt.Client = &http.Client{Timeout: 10 * time.Second}
	}
	if opt.Log == nil {
		opt.Log = slog.New(slog.DiscardHandler)
	}
	opt.Log = opt.Log.With("service", svc.Name)
	if opt.MaxUnits <= 0 {
		opt.MaxUnits = DefaultMaxUnits
	}
	if opt.ReleasePoll <= 0 {
		opt.ReleasePoll = 500 * time.Millisecond
	}
	if opt.StartGrace <= 0 {
		opt.StartGrace = config.DefaultStartTimeout
		if svc.StartTimeout != nil {
			opt.StartGrace = svc.StartTimeout.Duration
		}
	}
	t.opt = opt
	for m := range svc.Models.VRAMMiB {
		t.known[m] = true
	}
	return t, nil
}

// Controls returns a Control for every configured model unit, keyed by unit
// name, for sched.Options.Controls.
func (t *Tracker) Controls() map[string]sched.Control {
	out := map[string]sched.Control{}
	for m := range t.svc.Models.VRAMMiB {
		out[sched.UnitKey(t.svc.Name, m)] = t.Control(m)
	}
	return out
}

// Control is the Control of one model unit: Start and WaitReady are no-ops
// (the server is always up and loads the model on the first request), and
// Unload runs models.unload with {{.Model}} and waits until the probe no
// longer lists the model.
func (t *Tracker) Control(model string) sched.Control { return &modelControl{t: t, model: model} }

// Attach connects the scheduler. Until then, Model only extracts names and
// Poll only records what is loaded.
func (t *Tracker) Attach(u Units) {
	t.mu.Lock()
	t.units = u
	t.mu.Unlock()
}

// Model implements proxy.ModelResolver: the model r is for, spelled as its
// unit is, adding a unit for a model seen for the first time. "" means the
// service unit.
func (t *Tracker) Model(r *http.Request) string {
	name := t.ex.Model(r)
	if name == "" {
		return ""
	}
	return t.ensure(name)
}

// ensure returns the unit spelling of name, adding a unit if there is none
// and the cap allows. Lock order: t.mu, then the broker's.
func (t *Tracker) ensure(name string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if m := t.resolveLocked(name); m != "" {
		return m
	}
	if t.units == nil || t.added >= t.opt.MaxUnits {
		return name // no unit: the scheduler falls back to the service unit
	}
	u := sched.ModelUnit(t.svc, name)
	t.units.AddUnit(u, t.Control(name))
	t.known[name] = true
	t.added++
	t.opt.Log.Info("model unit added", "model", name)
	return name
}

// resolveLocked matches Ollama's implicit ":latest" tag: "llama3" and
// "llama3:latest" are the same model.
func (t *Tracker) resolveLocked(name string) string {
	if t.known[name] {
		return name
	}
	if alt := toggleLatest(name); alt != "" && t.known[alt] {
		return alt
	}
	return ""
}

func toggleLatest(name string) string {
	if base, ok := strings.CutSuffix(name, ":latest"); ok {
		return base
	}
	last := name[strings.LastIndex(name, "/")+1:]
	if strings.Contains(last, ":") {
		return ""
	}
	return name + ":latest"
}

// Loaded returns the latest probe reading.
func (t *Tracker) Loaded() Loaded {
	t.mu.Lock()
	defer t.mu.Unlock()
	return copyLoaded(t.loaded)
}

func copyLoaded(l Loaded) Loaded {
	m := make(map[string]int, len(l.Models))
	for k, v := range l.Models {
		m[k] = v
	}
	return Loaded{At: l.At, Models: m}
}

// Poll reads models.loaded.probe once and reconciles: models it lists get a
// unit (if new) and are marked running; known models it does not list are
// marked stopped, except ones started less than StartGrace ago that the
// server may still be loading.
func (t *Tracker) Poll(ctx context.Context) (Loaded, error) {
	if t.probe == nil {
		return Loaded{}, errors.New("no models.loaded probe")
	}
	names, sizes, err := t.read(ctx)
	if err != nil {
		return Loaded{}, err
	}
	now := time.Now()
	present := map[string]bool{}
	l := Loaded{At: now, Models: map[string]int{}}
	for _, n := range names {
		m := t.ensure(n)
		present[m] = true
		l.Models[m] = sizes[n]
	}

	t.mu.Lock()
	t.loaded = l
	units := t.units
	var running, stopped []string
	for m := range t.known {
		switch {
		case present[m]:
			delete(t.expected, m)
			running = append(running, m)
		case now.Sub(t.expected[m]) < t.opt.StartGrace:
		default:
			delete(t.expected, m)
			stopped = append(stopped, m)
		}
	}
	t.mu.Unlock()

	if units != nil {
		for _, m := range running {
			units.SetRunning(sched.UnitKey(t.svc.Name, m), true)
		}
		for _, m := range stopped {
			units.SetRunning(sched.UnitKey(t.svc.Name, m), false)
		}
	}
	if t.opt.OnPoll != nil {
		t.opt.OnPoll(copyLoaded(l))
	}
	return copyLoaded(l), nil
}

// Run polls every models.loaded.probe.interval until ctx ends. Without a
// loaded probe it returns at once.
func (t *Tracker) Run(ctx context.Context) {
	if t.probe == nil {
		return
	}
	every := 5 * time.Second
	if iv := t.svc.Models.Loaded.Probe.Interval; iv != nil && iv.Duration > 0 {
		every = iv.Duration
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		if _, err := t.Poll(ctx); err != nil && ctx.Err() == nil {
			t.opt.Log.Warn("models probe failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// read fetches the probe and returns the model names (the configured expr)
// and size_vram in MiB by name (Ollama's /api/ps shape:
// {"models":[{"name","model","size_vram"}]}; absent sizes are 0).
func (t *Tracker) read(ctx context.Context) ([]string, map[string]int, error) {
	target := strings.TrimRight(t.svc.Upstream, "/") + t.svc.Models.Loaded.Probe.Path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := t.opt.Client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes))
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("GET %s: status %d", target, resp.StatusCode)
	}
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, nil, fmt.Errorf("GET %s: %w", target, err)
	}
	var names []string
	iter := t.probe.Run(v)
	for {
		out, ok := iter.Next()
		if !ok {
			break
		}
		switch x := out.(type) {
		case error:
			return nil, nil, fmt.Errorf("models.loaded.probe.expr: %w", x)
		case string:
			names = append(names, x)
		case []any:
			for _, e := range x {
				s, ok := e.(string)
				if !ok {
					return nil, nil, fmt.Errorf("models.loaded.probe.expr: got %T in list, want string", e)
				}
				names = append(names, s)
			}
		case nil:
		default:
			return nil, nil, fmt.Errorf("models.loaded.probe.expr: got %T, want a list of names", out)
		}
	}

	var ps struct {
		Models []struct {
			Name     string `json:"name"`
			Model    string `json:"model"`
			SizeVRAM int64  `json:"size_vram"`
		} `json:"models"`
	}
	sizes := map[string]int{}
	if json.Unmarshal(body, &ps) == nil {
		for _, m := range ps.Models {
			mib := int((m.SizeVRAM + (1 << 20) - 1) >> 20)
			for _, n := range []string{m.Name, m.Model} {
				if n != "" {
					sizes[n] = mib
				}
			}
		}
	}
	return names, sizes, nil
}

// Attribute merges the latest probe reading into a VRAM snapshot for
// sched.VRAMView (this is how bead .8 must wire it; see gpusched-nqb).
//
// Each loaded model's unit gets its size_vram, replacing anything NVML
// attribution gave it. The server process holds that same memory, and NVML
// has it either under the service unit (if attribution maps the server to
// the service) or, as today for driver none, in foreign. So the models' total
// is taken back first from the service unit and the rest from foreign, each
// clamped at 0, so nothing is counted twice. What remains on the service unit
// or in foreign is the server's own overhead (CUDA context) and is correct
// there. The input snapshot is not modified.
func (t *Tracker) Attribute(s sched.VRAMSnapshot) sched.VRAMSnapshot {
	l := t.Loaded()
	out := sched.VRAMSnapshot{TotalMiB: s.TotalMiB, ForeignMiB: s.ForeignMiB, UsedMiB: make(map[string]int, len(s.UsedMiB)+len(l.Models))}
	for k, v := range s.UsedMiB {
		out.UsedMiB[k] = v
	}
	total := 0
	for m, mib := range l.Models {
		key := sched.UnitKey(t.svc.Name, m)
		total += mib - min(out.UsedMiB[key], mib) // NVML may already have some on the unit
		out.UsedMiB[key] = mib
	}
	if total <= 0 {
		return out
	}
	d := min(total, out.UsedMiB[t.svc.Name])
	out.UsedMiB[t.svc.Name] -= d
	total -= d
	out.ForeignMiB -= min(total, out.ForeignMiB)
	return out
}

func (t *Tracker) started(model string) {
	t.mu.Lock()
	t.expected[model] = time.Now()
	t.mu.Unlock()
}

// gone polls the probe until model is no longer listed.
func (t *Tracker) gone(model string) lifecycle.ReleaseFunc {
	return func(ctx context.Context) error {
		if t.probe == nil {
			return nil // nothing to confirm with; the unload call succeeded
		}
		for {
			l, err := t.Poll(ctx)
			if err == nil {
				if _, ok := l.Models[model]; !ok {
					return nil
				}
			}
			select {
			case <-ctx.Done():
				if err == nil {
					err = fmt.Errorf("model %s still loaded", model)
				}
				return fmt.Errorf("%w: %w", ctx.Err(), err)
			case <-time.After(t.opt.ReleasePoll):
			}
		}
	}
}

type modelControl struct {
	t     *Tracker
	model string
}

func (c *modelControl) Start(context.Context) error {
	c.t.started(c.model)
	return nil
}

func (c *modelControl) WaitReady(context.Context) error { return nil }

func (c *modelControl) Unload(ctx context.Context) error {
	u := &lifecycle.Unloader{Release: c.t.gone(c.model), Client: c.t.opt.Client}
	_, err := u.UnloadModel(ctx, c.t.svc, c.model)
	return err
}
