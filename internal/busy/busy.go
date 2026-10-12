// Package busy polls busy.probe endpoints (docs/design.md section 4). For each
// service that configures a probe, a Poller fetches upstream+probe.path every
// probe.interval while the service is loaded, evaluates the jq expression on
// the JSON reply, and reports busy transitions through a callback. Wire the
// callback to sched.Broker.SetBusy; in-flight counting and busy.grace live in
// the scheduler, not here.
//
// A probe that fails or times out keeps the last state, except after a
// request was admitted to the unit (Poller.Admitted) since the last
// successful probe that said idle: then the unit counts as busy, because the
// job may be running while the service is too busy to answer (ACE-Step loads
// its models for the first job, gpusched-j5m).
package busy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itchyny/gojq"

	"gpusched/internal/config"
)

// Options configures New. Notify is required.
type Options struct {
	// Notify is called when a unit's busy state changes. It runs on the
	// polling goroutine (or the SetLoaded caller for the stop transition),
	// never concurrently for one unit, and must not call SetLoaded for the
	// same unit.
	Notify func(unit string, busy bool)
	Client *http.Client // default: http.DefaultClient
	Logger *slog.Logger // default: slog.Default()
}

type probe struct {
	unit     string
	url      string
	interval time.Duration
	timeout  time.Duration
	code     *gojq.Code

	// admitted counts requests admitted to the unit; idleAt is its value
	// when the last successful probe that said idle was sent.
	admitted atomic.Uint64
	idleAt   uint64 // only touched by run, or by SetLoaded after run exits

	mu      sync.Mutex // serialises SetLoaded for this unit
	cancel  context.CancelFunc
	done    chan struct{}
	lastRep bool // last state reported through Notify
}

// Poller owns one poll loop per probed service.
type Poller struct {
	opt    Options
	ctx    context.Context
	probes map[string]*probe
	wg     sync.WaitGroup
}

// New compiles every busy.probe.expr and returns a Poller. Services without a
// probe are ignored. Errors name the service. Cancelling ctx stops all
// polling; call Close to wait for the goroutines to exit.
func New(ctx context.Context, services map[string]*config.Service, opt Options) (*Poller, error) {
	if opt.Notify == nil {
		return nil, fmt.Errorf("busy: Notify is required")
	}
	if opt.Client == nil {
		opt.Client = http.DefaultClient
	}
	if opt.Logger == nil {
		opt.Logger = slog.Default()
	}
	p := &Poller{opt: opt, ctx: ctx, probes: map[string]*probe{}}
	for name, s := range services {
		if s == nil || s.Busy.Probe == nil {
			continue
		}
		pr := s.Busy.Probe
		q, err := gojq.Parse(pr.Expr)
		if err != nil {
			return nil, fmt.Errorf("service %s: busy.probe.expr: %v", name, err)
		}
		code, err := gojq.Compile(q)
		if err != nil {
			return nil, fmt.Errorf("service %s: busy.probe.expr: %v", name, err)
		}
		u, err := probeURL(s.UpstreamURL, pr.Path)
		if err != nil {
			return nil, fmt.Errorf("service %s: busy.probe.path: %v", name, err)
		}
		iv := time.Second
		if pr.Interval != nil && pr.Interval.Duration > 0 {
			iv = pr.Interval.Duration
		}
		to := config.DefaultProbeTimeout
		if pr.Timeout != nil && pr.Timeout.Duration > 0 {
			to = pr.Timeout.Duration
		}
		p.probes[name] = &probe{unit: name, url: u, interval: iv, timeout: to, code: code}
	}
	return p, nil
}

func probeURL(upstream *url.URL, path string) (string, error) {
	if upstream == nil {
		return "", fmt.Errorf("service has no parsed upstream URL")
	}
	ref, err := url.Parse(path)
	if err != nil {
		return "", err
	}
	u := *upstream
	u.Path = strings.TrimRight(upstream.Path, "/") + ref.Path
	u.RawPath = ""
	u.RawQuery = ref.RawQuery
	return u.String(), nil
}

// Probed reports whether unit has a busy.probe.
func (p *Poller) Probed(unit string) bool { _, ok := p.probes[unit]; return ok }

// Admitted records that a request was admitted to unit (the scheduler's
// admit decisions, not passthrough). Until a probe sent after it answers
// idle, a failed probe reports the unit busy. It is cheap and safe to call
// with the scheduler's lock held. Units without a probe are ignored.
func (p *Poller) Admitted(unit string) {
	if pr := p.probes[unit]; pr != nil {
		pr.admitted.Add(1)
	}
}

// SetLoaded starts polling unit when loaded is true and stops it when false.
// Both are idempotent. Stopping waits for the poll goroutine to exit, and if
// the unit was last reported busy it reports busy=false. Units without a probe
// are ignored.
func (p *Poller) SetLoaded(unit string, loaded bool) {
	pr := p.probes[unit]
	if pr == nil {
		return
	}
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if loaded {
		if pr.cancel != nil || p.ctx.Err() != nil {
			return
		}
		ctx, cancel := context.WithCancel(p.ctx)
		pr.cancel = cancel
		pr.done = make(chan struct{})
		pr.lastRep = false
		p.wg.Add(1)
		go p.run(ctx, pr, pr.done)
		return
	}
	if pr.cancel == nil {
		return
	}
	pr.cancel()
	<-pr.done
	pr.cancel, pr.done = nil, nil
	pr.idleAt = pr.admitted.Load() // a stopped unit runs no job
	if pr.lastRep {
		pr.lastRep = false
		p.opt.Notify(unit, false)
	}
}

// Close stops all polling and waits for the goroutines. It does not report
// transitions.
func (p *Poller) Close() {
	for _, pr := range p.probes {
		pr.mu.Lock()
		if pr.cancel != nil {
			pr.cancel()
			<-pr.done
			pr.cancel, pr.done = nil, nil
		}
		pr.mu.Unlock()
	}
	p.wg.Wait()
}

// run polls until ctx ends. lastRep is only touched here while running, and by
// SetLoaded after run has exited (done closed).
func (p *Poller) run(ctx context.Context, pr *probe, done chan struct{}) {
	defer p.wg.Done()
	defer close(done)
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		seq := pr.admitted.Load()
		busy, err := p.poll(ctx, pr)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			// Keep the last state: a flaky probe must not let the
			// scheduler evict a service mid-job. And a request admitted
			// since the last idle answer may be a job the service is
			// too busy to report: count it as busy.
			pending := pr.admitted.Load() != pr.idleAt
			if pending && !pr.lastRep {
				pr.lastRep = true
				p.opt.Notify(pr.unit, true)
			}
			p.opt.Logger.Warn("busy probe failed", "service", pr.unit, "url", pr.url, "err", err,
				"keeping_busy", pr.lastRep, "admitted_since_idle", pending)
		} else {
			if !busy {
				pr.idleAt = seq
			}
			if busy != pr.lastRep {
				pr.lastRep = busy
				p.opt.Notify(pr.unit, busy)
			}
		}
		t.Reset(pr.interval)
	}
}

func (p *Poller) poll(ctx context.Context, pr *probe) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, pr.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pr.url, nil)
	if err != nil {
		return false, err
	}
	resp, err := p.opt.Client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
		return false, fmt.Errorf("status %d", resp.StatusCode)
	}
	var doc any
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&doc); err != nil {
		return false, fmt.Errorf("bad JSON: %v", err)
	}
	v, ok := pr.code.RunWithContext(ctx, doc).Next()
	if !ok {
		return false, nil // expression produced no output
	}
	if err, isErr := v.(error); isErr {
		return false, fmt.Errorf("expr: %v", err)
	}
	return v != nil && v != false, nil
}
