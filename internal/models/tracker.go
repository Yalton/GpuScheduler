package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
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

// EstimateMiB is the first peak estimate of a model that has never been
// loaded, from its file size in /api/tags: the weights plus 20%, plus 1 GiB
// for the context (gpusched-wxt). It is replaced by the model's size_vram as
// soon as /api/ps lists it. With models.show, EstimateFromShow is used
// instead when the reply has the model's architecture (gpusched-c8d).
func EstimateMiB(fileBytes int64) int {
	if fileBytes <= 0 {
		return 0
	}
	return int((fileBytes*6/5+(1<<20)-1)>>20) + 1024
}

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
	// OnUnit is called when a model unit is added at run time, with its unit
	// name and a first peak estimate in MiB from models.tags (0 if none), so
	// the caller can seed its learned peak before the request is admitted
	// (gpusched-wxt). It is called before the unit resolves for any request,
	// without the Tracker's lock held.
	OnUnit func(unit string, estimateMiB int)
	// TagsRefresh is the least time between two fetches of models.tags
	// (default 2s). A request for a model missing from the list waits for
	// the next allowed fetch, so a model pulled a moment ago is not mistaken
	// for a typo.
	TagsRefresh time.Duration
	// FastPoll is the probe interval while a started model is not listed yet
	// (default 1s, never above models.loaded.probe.interval).
	FastPoll time.Duration
	// MinPollGap is the least time between two probes asked for by PollSoon
	// or a start (default 250ms).
	MinPollGap time.Duration
}

// Tracker runs model mode for one service with a models block.
type Tracker struct {
	svc   *config.Service
	ex    *Extractor
	probe *gojq.Code // nil without models.loaded
	opt   Options

	mu       sync.Mutex
	units    Units
	known    map[string]bool       // model names that have a unit
	added    int                   // units added at run time
	expected map[string]expectedAt // started, not yet seen in the probe
	loaded   Loaded
	// rest is the server VRAM that the last Attribute could not give to a
	// listed model (left on the service unit or in foreign). A start records
	// it, so that growth past it while the model loads is the model's
	// (gpusched-3ab).
	rest int
	// departed are models the probe stopped listing whose memory may still
	// be held (Ollama drops a model from /api/ps about a second before its
	// runner frees it). While any is unsettled, the service unit is not
	// learned from (gpusched-m83).
	departed map[string]departure
	tags     map[string]int64 // installed models (models.tags) -> file bytes
	tagsAt   time.Time        // when tags was fetched

	addMu  sync.Mutex    // one unit added at a time; see ensure
	tagsMu sync.Mutex    // one models.tags fetch at a time; taken before mu
	kick   chan struct{} // PollSoon
}

// expectedAt is a model that was started and is not listed by the probe yet.
type expectedAt struct {
	at   time.Time
	base int // Tracker.rest at the start
}

// departure is a model that the probe listed and then no longer did.
type departure struct {
	at   time.Time
	mib  int // its last size_vram
	base int // Tracker.rest while it was still listed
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
	t := &Tracker{svc: svc, ex: ex, known: map[string]bool{}, expected: map[string]expectedAt{}, departed: map[string]departure{}, kick: make(chan struct{}, 1)}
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
	if opt.TagsRefresh <= 0 {
		opt.TagsRefresh = 2 * time.Second
	}
	if opt.FastPoll <= 0 {
		opt.FastPoll = time.Second
	}
	if opt.MinPollGap <= 0 {
		opt.MinPollGap = 250 * time.Millisecond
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
	m, _ := t.Lookup(r)
	return m
}

// Lookup implements proxy.ModelLookup: Model, and whether r names a model
// the server does not have. Such a model (a typo, or one not pulled) gets no
// unit; the request goes to the service unit with no reservation, and the
// server answers 404 at once instead of after the GPU was cleared for it
// (gpusched-741). Without models.tags every model counts as installed.
func (t *Tracker) Lookup(r *http.Request) (model string, unknown bool) {
	name := t.ex.Model(r)
	if name == "" {
		return "", false
	}
	if !t.installed(r.Context(), name) {
		t.opt.Log.Info("model not installed: passing the request through unreserved", "model", name)
		return "", true
	}
	return t.ensureEstimated(r.Context(), name, true), false
}

// installed reports whether name is loaded now or is in models.tags. A model
// in models.vram_mib is checked too: it may have been removed from the server
// (muse-glimmer on mlbox). The list is cached; a miss fetches it again, at
// most once per TagsRefresh (waiting for that if needed). If the list cannot
// be fetched, the model counts as installed, which is the behaviour without
// models.tags.
func (t *Tracker) installed(ctx context.Context, name string) bool {
	if t.svc.Models.Tags == "" {
		return true
	}
	arrived := time.Now()
	t.mu.Lock()
	_, loaded := t.loaded.Models[t.resolveLocked(name)]
	ok := loaded || t.taggedLocked(name) != ""
	t.mu.Unlock()
	if ok {
		return true
	}

	t.tagsMu.Lock()
	defer t.tagsMu.Unlock()
	t.mu.Lock()
	ok, at := t.taggedLocked(name) != "", t.tagsAt
	t.mu.Unlock()
	if ok {
		return true
	}
	if at.After(arrived) {
		return false // fetched after this request arrived, by a concurrent miss
	}
	if wait := time.Until(at.Add(t.opt.TagsRefresh)); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false // the client left; nothing to schedule
		case <-timer.C:
		}
	}
	tags, err := t.fetchTags(ctx)
	if err != nil {
		t.opt.Log.Warn("models.tags failed: treating the model as installed", "model", name, "err", err)
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tags, t.tagsAt = tags, time.Now()
	return t.taggedLocked(name) != ""
}

// taggedLocked returns the spelling of name in the cached models.tags list,
// or "".
func (t *Tracker) taggedLocked(name string) string {
	if _, ok := t.tags[name]; ok {
		return name
	}
	if alt := toggleLatest(name); alt != "" {
		if _, ok := t.tags[alt]; ok {
			return alt
		}
	}
	return ""
}

// fetchTags reads models.tags: {"models":[{"name","model","size"}]}.
func (t *Tracker) fetchTags(ctx context.Context) (map[string]int64, error) {
	body, err := t.get(ctx, t.svc.Models.Tags)
	if err != nil {
		return nil, err
	}
	var list struct {
		Models []struct {
			Name  string `json:"name"`
			Model string `json:"model"`
			Size  int64  `json:"size"`
		} `json:"models"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("models.tags: %w", err)
	}
	out := make(map[string]int64, 2*len(list.Models))
	for _, m := range list.Models {
		for _, n := range []string{m.Name, m.Model} {
			if n != "" {
				out[n] = m.Size
			}
		}
	}
	return out, nil
}

// fetchShow posts {"model": name} to models.show and returns the reply.
func (t *Tracker) fetchShow(ctx context.Context, name string) ([]byte, error) {
	body, err := json.Marshal(map[string]string{"model": name})
	if err != nil {
		return nil, err
	}
	target := strings.TrimRight(t.svc.Upstream, "/") + t.svc.Models.Show
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return t.do(req)
}

// estimate is the first peak estimate of a model never loaded, whose
// models.tags spelling is tag and file size fileBytes: EstimateFromShow when
// models.show answers with the model's architecture, else EstimateMiB.
func (t *Tracker) estimate(ctx context.Context, tag string, fileBytes int64) (mib int, from string) {
	m := t.svc.Models
	if m.Show != "" && fileBytes > 0 {
		ctx, cancel := context.WithTimeout(ctx, showTimeout)
		body, err := t.fetchShow(ctx, tag)
		cancel()
		if err == nil {
			if mib, ok := EstimateFromShow(fileBytes, body, m.ContextLength, m.KVCacheType); ok {
				return mib, "show"
			}
		} else {
			t.opt.Log.Warn("models.show failed: estimating from the file size alone", "model", tag, "err", err)
		}
	}
	return EstimateMiB(fileBytes), "tags"
}

// showTimeout bounds the models.show call that a request for a model never
// loaded waits for.
const showTimeout = 5 * time.Second

// ensure returns the unit spelling of name, adding a unit if there is none
// and the cap allows. It is safe for concurrent use.
func (t *Tracker) ensure(name string) string {
	return t.ensureEstimated(context.Background(), name, false)
}

// ensureEstimated is ensure; with estimate, a unit added for a model in
// models.tags gets a first peak estimate, through models.show if set (a model
// the probe lists needs none: its size_vram is known).
func (t *Tracker) ensureEstimated(ctx context.Context, name string, estimate bool) string {
	t.mu.Lock()
	m := t.resolveLocked(name)
	t.mu.Unlock()
	if m != "" {
		return m
	}

	// Adding a unit calls the broker (AddUnit, and SetLearnedPeak through
	// OnUnit), which may read the VRAM view and so Attribute: do it without
	// t.mu, but under addMu so the unit is known, and its estimate set, before
	// any other request for the model resolves to it. Lock order: addMu, the
	// broker's, t.mu.
	t.addMu.Lock()
	defer t.addMu.Unlock()
	t.mu.Lock()
	if m := t.resolveLocked(name); m != "" {
		t.mu.Unlock()
		return m
	}
	units := t.units
	if units == nil || t.added >= t.opt.MaxUnits {
		t.mu.Unlock()
		return name // no unit: the scheduler falls back to the service unit
	}
	t.added++
	tag := t.taggedLocked(name)
	file := t.tags[tag]
	t.mu.Unlock()
	est, from := 0, ""
	if tag != "" {
		if estimate {
			est, from = t.estimate(ctx, tag, file)
		} else {
			est, from = EstimateMiB(file), "tags"
		}
	}

	u := sched.ModelUnit(t.svc, name)
	units.AddUnit(u, t.Control(name))
	if t.opt.OnUnit != nil {
		t.opt.OnUnit(u.Name, est)
	}
	t.mu.Lock()
	t.known[name] = true
	t.mu.Unlock()
	t.opt.Log.Info("model unit added", "model", name, "estimate_mib", est, "estimate_from", from)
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
	if t.departed == nil {
		t.departed = map[string]departure{}
	}
	for m, mib := range t.loaded.Models {
		if !present[m] {
			t.departed[m] = departure{at: now, mib: mib, base: t.rest}
		}
	}
	for m := range present {
		delete(t.departed, m)
	}
	t.loaded = l
	units := t.units
	var running, stopped []string
	for m := range t.known {
		switch {
		case present[m]:
			delete(t.expected, m)
			running = append(running, m)
		case now.Sub(t.expected[m].at) < t.opt.StartGrace:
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

// Run polls every models.loaded.probe.interval until ctx ends, every
// FastPoll while a started model is not listed yet, and soon after PollSoon
// (gpusched-3ab). Without a loaded probe it returns at once.
func (t *Tracker) Run(ctx context.Context) {
	if t.probe == nil {
		return
	}
	every := 5 * time.Second
	if iv := t.svc.Models.Loaded.Probe.Interval; iv != nil && iv.Duration > 0 {
		every = iv.Duration
	}
	for {
		last := time.Now()
		if _, err := t.Poll(ctx); err != nil && ctx.Err() == nil {
			t.opt.Log.Warn("models probe failed", "err", err)
		}
		wait := every
		if t.loading() {
			wait = min(every, t.opt.FastPoll)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		case <-t.kick:
			timer.Stop()
			// Debounce: a burst of kicks makes one probe.
			if d := time.Until(last.Add(t.opt.MinPollGap)); d > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(d):
				}
			}
		}
	}
}

// PollSoon asks Run to probe now (debounced by MinPollGap): a model request
// just finished, so the model it loaded is listed by now (gpusched-3ab).
func (t *Tracker) PollSoon() {
	select {
	case t.kick <- struct{}{}:
	default:
	}
}

// loading reports whether a started model is not listed yet.
func (t *Tracker) loading() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.expected) > 0
}

// get fetches an upstream path and returns the body of a 200 reply.
func (t *Tracker) get(ctx context.Context, path string) ([]byte, error) {
	target := strings.TrimRight(t.svc.Upstream, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	return t.do(req)
}

// do sends req upstream and returns the body of a 200 reply.
func (t *Tracker) do(req *http.Request) ([]byte, error) {
	resp, err := t.opt.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s %s: status %d", req.Method, req.URL, resp.StatusCode)
	}
	return body, nil
}

// read fetches the probe and returns the model names (the configured expr)
// and size_vram in MiB by name (Ollama's /api/ps shape:
// {"models":[{"name","model","size_vram"}]}; absent sizes are 0).
func (t *Tracker) read(ctx context.Context) ([]string, map[string]int, error) {
	path := t.svc.Models.Loaded.Probe.Path
	body, err := t.get(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, nil, fmt.Errorf("GET %s: %w", path, err)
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
// sched.VRAMView (internal/app's view).
//
// Each loaded model's unit gets its size_vram, replacing anything NVML
// attribution gave it. The server process holds that same memory, and NVML
// has it either under the service unit (when lifecycle.container or .unit
// maps the server to the service, gpusched-nqb) or, without that hint, in
// foreign. So the models' total is taken back first from the service unit
// and the rest from foreign, each clamped at 0, so nothing is counted twice.
// What remains on the service unit or in foreign is the server's own overhead
// (CUDA contexts, about 450 MiB per runner on mlbox) and is correct there.
//
// A model that was started but is not listed yet is loading: whatever the
// server's remainder has grown by since its start is moved to its unit, so
// it is not counted both as foreign (or the service's) and in the model's
// reservation until the next probe (gpusched-3ab). With several loading, the
// most recently started takes the growth since its own start first.
//
// The input snapshot is not modified.
func (t *Tracker) Attribute(s sched.VRAMSnapshot) sched.VRAMSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	l := t.loaded
	out := sched.VRAMSnapshot{TotalMiB: s.TotalMiB, ForeignMiB: s.ForeignMiB, UsedMiB: make(map[string]int, len(s.UsedMiB)+len(l.Models)+len(t.expected))}
	for k, v := range s.UsedMiB {
		out.UsedMiB[k] = v
	}
	total := 0
	for m, mib := range l.Models {
		key := sched.UnitKey(t.svc.Name, m)
		total += mib - min(out.UsedMiB[key], mib) // NVML may already have some on the unit
		out.UsedMiB[key] = mib
	}
	take := func(n int) {
		d := min(n, out.UsedMiB[t.svc.Name])
		out.UsedMiB[t.svc.Name] -= d
		out.ForeignMiB -= min(n-d, out.ForeignMiB)
	}
	if total > 0 {
		take(total)
	}

	rest := out.UsedMiB[t.svc.Name] + out.ForeignMiB
	t.rest = rest
	now := time.Now()
	for m, d := range t.departed {
		if rest <= d.base+departSlackMiB || now.Sub(d.at) > t.opt.StartGrace {
			delete(t.departed, m) // its memory is gone (or never will be)
		}
	}
	type loading struct {
		model string
		e     expectedAt
	}
	var ls []loading
	for m, e := range t.expected {
		if _, listed := l.Models[m]; !listed {
			ls = append(ls, loading{m, e})
		}
	}
	sort.Slice(ls, func(i, j int) bool { return ls[i].e.at.After(ls[j].e.at) })
	for _, x := range ls {
		grown := rest - x.e.base
		if grown <= 0 {
			continue
		}
		take(grown)
		rest -= grown
		out.UsedMiB[sched.UnitKey(t.svc.Name, x.model)] += grown
	}
	return out
}

// departSlackMiB is how far above its value while the model was still listed
// the server's remainder may stay for a departed model's memory to count as
// freed: runners of different models differ a little in overhead.
const departSlackMiB = 256

// ForLearning turns used, the per-unit VRAM of a snapshot this tracker has
// attributed (a copy the caller owns), into what footprint learning may
// record for this service's units, in place (gpusched-m83):
//
//   - A model unit gets exactly its size_vram while the probe lists it, and is
//     left out otherwise. What Attribute moves to a loading model (the
//     server's growth since its start) is right for admission but can
//     include the runner's CUDA context, or the memory of a model the server
//     is swapping out at the same time, so it is never learned.
//   - The service unit is left out while a model is loading, or while a model
//     that the probe stopped listing may still hold its memory (until the
//     server's remainder is back to what it was with the model listed, or
//     StartGrace has passed): that memory sits on the service unit meanwhile
//     and is not the server's own.
func (t *Tracker) ForLearning(used map[string]int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for m := range t.known {
		key := sched.UnitKey(t.svc.Name, m)
		if mib, listed := t.loaded.Models[m]; listed {
			used[key] = mib
		} else {
			delete(used, key)
		}
	}
	loading := false
	for m := range t.expected {
		if _, listed := t.loaded.Models[m]; !listed {
			loading = true
		}
	}
	if loading || len(t.departed) > 0 {
		delete(used, t.svc.Name)
	}
}

// started records a model start (a cold load is about to begin) and asks Run
// to probe right away and then every FastPoll until the model is listed.
func (t *Tracker) started(model string) {
	t.mu.Lock()
	t.expected[model] = expectedAt{at: time.Now(), base: t.rest}
	t.mu.Unlock()
	t.PollSoon()
}

// unloaded drops model from expected once an unload succeeds so a model that
// never appeared in /api/ps does not keep attributing server or foreign VRAM
// growth to its stopped unit until StartGrace expires (gpusched-of5).
func (t *Tracker) unloaded(model string) {
	t.mu.Lock()
	_, wasExpected := t.expected[model]
	delete(t.expected, model)
	l := copyLoaded(t.loaded)
	t.mu.Unlock()
	if wasExpected && t.opt.OnPoll != nil {
		t.opt.OnPoll(l)
	}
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
	if err == nil {
		c.t.unloaded(c.model)
	}
	return err
}
