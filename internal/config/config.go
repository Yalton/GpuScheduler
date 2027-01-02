// Package config loads and validates the gpusched YAML config: the GPU, the
// admin listener, defaults, and the GPU services gpusched fronts. See
// docs/design.md section 4 for the format.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/itchyny/gojq"
	"gopkg.in/yaml.v3"
)

// Default values applied by Load when the config leaves a field out.
const (
	DefaultReserveMiB  = 512
	DefaultSampleHz    = 2
	DefaultAdminListen = "127.0.0.1:9400"
	DefaultStateFile   = "/var/lib/gpusched/state.json"
	// DefaultQueueTimeout is 0: a request waits for the GPU as long as it
	// needs, with no deadline.
	DefaultQueueTimeout  = 0
	DefaultIdleStopAfter = 30 * time.Minute
	// DefaultStartTimeout is a dead-process guard, not a deadline on any answer:
	// a service that never becomes ready is given up on after this long.
	DefaultStartTimeout = time.Hour
	// MinGuardTimeout is the shortest start_timeout, and the shortest non-zero
	// queue_timeout, accepted: nothing that calls a model may have a deadline
	// on its answer, only a dead-connection or dead-process guard.
	MinGuardTimeout  = time.Hour
	DefaultBusyGrace = 60 * time.Second
	// DefaultProbeTimeout bounds one busy.probe request.
	DefaultProbeTimeout = 5 * time.Second
)

type Config struct {
	GPU       GPU                 `yaml:"gpu"`
	Admin     Admin               `yaml:"admin"`
	StateFile string              `yaml:"state_file"`
	Defaults  Defaults            `yaml:"defaults"`
	Services  map[string]*Service `yaml:"services"`
}

type GPU struct {
	Index      int     `yaml:"index"`
	ReserveMiB int     `yaml:"reserve_mib"`
	SampleHz   float64 `yaml:"sample_hz"`
}

type Admin struct {
	Listen string `yaml:"listen"`
}

type Defaults struct {
	QueueTimeout  *Duration `yaml:"queue_timeout"`
	IdleStopAfter *Duration `yaml:"idle_stop_after"`
	StartTimeout  *Duration `yaml:"start_timeout"`
	BusyGrace     *Duration `yaml:"busy_grace"`
}

type Priority string

const (
	Interactive Priority = "interactive"
	Batch       Priority = "batch"
)

// Service is one GPU service. After Load, every *Duration field is non-nil:
// values the service leaves out come from Defaults.
type Service struct {
	Name      string    `yaml:"-"`
	Listen    string    `yaml:"listen"`
	Upstream  string    `yaml:"upstream"`
	Lifecycle Lifecycle `yaml:"lifecycle"`
	Ready     *Ready    `yaml:"ready"`
	VRAMMiB   int       `yaml:"vram_mib"`
	Priority  Priority  `yaml:"priority"`
	Pin       bool      `yaml:"pin"`
	// KeepLoaded loads the service again whenever nothing else needs its
	// VRAM. nil: off.
	KeepLoaded    *KeepLoaded `yaml:"keep_loaded"`
	QueueTimeout  *Duration   `yaml:"queue_timeout"`
	IdleStopAfter *Duration   `yaml:"idle_stop_after"`
	StartTimeout  *Duration   `yaml:"start_timeout"`
	Busy          Busy        `yaml:"busy"`
	Unload        []Action    `yaml:"unload"`
	// Passthrough lists the requests that start no GPU work (status polls,
	// page loads). One that matches is admitted at once, with no reservation,
	// while the service is running. nil (left out) defaults to GET and HEAD
	// for a service with a busy.probe and to none otherwise; an empty list
	// turns it off.
	Passthrough []Matcher `yaml:"passthrough"`
	Models      *Models   `yaml:"models"`
	// Profiles gives a job a smaller reservation than the service's peak
	// when its request body names only the files of a known light workload
	// (design section 4). Not with models.
	Profiles *Profiles `yaml:"profiles"`
	// WhenStopped lists synthetic replies served directly by the proxy when
	// the unit is stopped (not running, starting, or parked), so background
	// web UI polls do not cold-start the service (gpusched-7x0).
	WhenStopped []StoppedResponse `yaml:"when_stopped"`

	// UpstreamURL is Upstream parsed by Load.
	UpstreamURL *url.URL `yaml:"-"`
}

// StoppedResponse is a cheap synthetic HTTP reply returned while a unit is
// stopped so background polls (e.g. GET /queue) do not start it.
type StoppedResponse struct {
	Method      string `yaml:"method"`
	Path        string `yaml:"path"`
	Status      int    `yaml:"status"`
	ContentType string `yaml:"content_type"`
	Body        string `yaml:"body"`
}

// Match reports whether r's method and path match this stopped response.
func (sr StoppedResponse) Match(method, path string) bool {
	return (Matcher{Method: sr.Method, Path: sr.Path}).Match(method, path)
}

// Lifecycle says how to start and stop a service. Which fields apply depends
// on Driver.
//
// With driver none, container or unit (with user) may be set as an
// attribution hint: gpusched then maps the processes of that container or
// systemd unit to the service for VRAM attribution (design section 4,
// gpusched-nqb), and never starts or stops it.
type Lifecycle struct {
	Driver    string `yaml:"driver"`    // docker | compose | systemd | command | none
	Container string `yaml:"container"` // docker; none: attribution hint
	File      string `yaml:"file"`      // compose
	Service   string `yaml:"service"`   // compose
	Unit      string `yaml:"unit"`      // systemd; none: attribution hint
	User      bool   `yaml:"user"`      // systemd (and none with unit): a --user unit
	Start     string `yaml:"start"`     // command
	Stop      string `yaml:"stop"`      // command
	Pidfile   string `yaml:"pidfile"`   // command: file holding the service's root PID (optional)
}

type Ready struct {
	Path string `yaml:"path"`
}

type Busy struct {
	Probe *Probe    `yaml:"probe"`
	Grace *Duration `yaml:"grace"`
}

// Matcher matches a request on its method, its path prefix, or both. Method is
// upper-cased by Load.
type Matcher struct {
	Method string `yaml:"method"`
	Path   string `yaml:"path"`
}

// Match reports whether a request with this method and path matches.
func (m Matcher) Match(method, path string) bool {
	return (m.Method == "" || strings.EqualFold(m.Method, method)) && strings.HasPrefix(path, m.Path)
}

// DefaultPassthrough is the passthrough of a service with a busy.probe that
// leaves the field out: its jobs are submitted by POST, and the probe tracks
// them.
func DefaultPassthrough() []Matcher { return []Matcher{{Method: "GET"}, {Method: "HEAD"}} }

// Probe polls an upstream path and evaluates a jq expression on the JSON reply.
type Probe struct {
	Path     string    `yaml:"path"`
	Expr     string    `yaml:"expr"`
	Interval *Duration `yaml:"interval"`
	// Timeout bounds one request (busy.probe only; default
	// DefaultProbeTimeout). Some services answer slowly while they load
	// models for a job (ACE-Step, gpusched-j5m).
	Timeout *Duration `yaml:"timeout"`
}

// Action is one unload step: an HTTP call to the upstream, or "stop".
type Action struct {
	HTTP *HTTPAction
	Stop bool
}

type HTTPAction struct {
	Method string `yaml:"method"`
	Path   string `yaml:"path"`
	Body   string `yaml:"body"`
}

func (a *Action) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		if n.Value != "stop" {
			return fmt.Errorf("line %d: unload action %q: want \"stop\" or {http: ...}", n.Line, n.Value)
		}
		a.Stop = true
		return nil
	}
	var raw struct {
		HTTP *HTTPAction `yaml:"http"`
	}
	if err := decodeStrict(n, &raw); err != nil {
		return err
	}
	if raw.HTTP == nil {
		return fmt.Errorf("line %d: unload action: want \"stop\" or {http: ...}", n.Line)
	}
	a.HTTP = raw.HTTP
	return nil
}

// Models makes each model of a multi-model server (Ollama, vLLM) its own
// schedulable unit.
type Models struct {
	Key    string  `yaml:"key"` // json:<jq path> into the request body
	Unload Action  `yaml:"unload"`
	Loaded *Loaded `yaml:"loaded"`
	// Tags is the path of the server's list of installed models in Ollama's
	// /api/tags shape ({"models":[{"name","model","size"}]}). With it, a
	// request for a model that is not installed gets no unit and passes
	// through to the server unreserved (it answers 404), and a model never
	// loaded before gets a first peak estimate from its file size
	// (gpusched-741, gpusched-wxt).
	Tags string `yaml:"tags"`
	// Show is the path of the server's model details in Ollama's /api/show
	// shape (POST {"model": name}; "parameters", "model_info"). With it and
	// Tags, the first estimate of a model never loaded adds the KV cache for
	// the context the server will use to the file size (gpusched-c8d).
	Show string `yaml:"show"`
	// ContextLength is the server's default context in tokens (Ollama's
	// OLLAMA_CONTEXT_LENGTH, or what it picks for the GPU), for the Show
	// estimate of a model whose parameters set no num_ctx. 0: unknown.
	ContextLength int `yaml:"context_length"`
	// KVCacheType is the server's KV cache type for the Show estimate
	// (OLLAMA_KV_CACHE_TYPE): f16 (default), q8_0 or q4_0.
	KVCacheType string         `yaml:"kv_cache_type"`
	VRAMMiB     map[string]int `yaml:"vram_mib"`
}

// Profiles reserves less for a job of a service that runs workloads of very
// different sizes in one process (ComfyUI: a Qwen-Image job needs about
// 10 GB, a Wan video job the whole GPU). Key is evaluated on the request
// body and yields the values that tell the jobs apart: the files a JSON
// workflow will load (strings, or arrays of them), or a form field such as a
// resolution. The first rule whose Within lists every one of them gives the
// job's peak; a body that yields no values, or any value no rule lists, gets
// the service's own peak, so an unknown workload is never under-reserved.
//
// Jobs lists the requests that submit work (ComfyUI: POST /prompt). With it,
// every other request (status polls, the web UI, uploads, /free) and every
// light or upgraded one is not a job and reserves IdleMiB, what the process
// holds with no models loaded: starting ComfyUI from its web UI then no
// longer clears the GPU for a Wan job nobody submitted. Without Jobs (or
// with IdleMiB 0), they get the service's own peak as before.
type Profiles struct {
	Key     string    `yaml:"key"` // json:<jq expression> or form:<field> into the request body
	Rules   []Profile `yaml:"rules"`
	Jobs    []Matcher `yaml:"jobs"`
	IdleMiB int       `yaml:"idle_mib"`
}

// FormField is the field name of a form:<field> key, or "" for another key.
func (p *Profiles) FormField() string {
	if f, ok := strings.CutPrefix(p.Key, "form:"); ok {
		return f
	}
	return ""
}

// JSONExpr compiles the expression of a json:<expression> key.
func (p *Profiles) JSONExpr() (*gojq.Code, error) {
	expr, ok := strings.CutPrefix(p.Key, "json:")
	if !ok {
		return nil, fmt.Errorf("%q: want json:<expression> or form:<field>", p.Key)
	}
	q, err := gojq.Parse(expr)
	if err != nil {
		return nil, err
	}
	return gojq.Compile(q)
}

type Profile struct {
	Name    string   `yaml:"name"`
	VRAMMiB int      `yaml:"vram_mib"`
	Within  []string `yaml:"within"`
}

type Loaded struct {
	Probe Probe `yaml:"probe"`
}

// Duration is a time.Duration written as "30s", "2m" or 0.
type Duration struct{ time.Duration }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Value == "0" {
		d.Duration = 0
		return nil
	}
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %v", n.Line, err)
	}
	d.Duration = v
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return []byte(`"` + d.String() + `"`), nil }

// Load reads, validates and fills in defaults for the config at path.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse is Load for config bytes.
func Parse(b []byte) (*Config, error) {
	var c Config
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// ServiceNames returns the service names in sorted order.
func (c *Config) ServiceNames() []string {
	names := make([]string, 0, len(c.Services))
	for n := range c.Services {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func (c *Config) applyDefaults() {
	if c.GPU.ReserveMiB == 0 {
		c.GPU.ReserveMiB = DefaultReserveMiB
	}
	if c.GPU.SampleHz == 0 {
		c.GPU.SampleHz = DefaultSampleHz
	}
	if c.Admin.Listen == "" {
		c.Admin.Listen = DefaultAdminListen
	}
	if c.StateFile == "" {
		c.StateFile = DefaultStateFile
	}
	d := &c.Defaults
	orDefault(&d.QueueTimeout, DefaultQueueTimeout)
	orDefault(&d.IdleStopAfter, DefaultIdleStopAfter)
	orDefault(&d.StartTimeout, DefaultStartTimeout)
	orDefault(&d.BusyGrace, DefaultBusyGrace)
	for name, s := range c.Services {
		if s == nil {
			continue
		}
		s.Name = name
		if s.Priority == "" {
			s.Priority = Interactive
		}
		s.applyKeepDefaults()
		orDefault(&s.QueueTimeout, d.QueueTimeout.Duration)
		orDefault(&s.IdleStopAfter, d.IdleStopAfter.Duration)
		orDefault(&s.StartTimeout, d.StartTimeout.Duration)
		orDefault(&s.Busy.Grace, d.BusyGrace.Duration)
		if s.Busy.Probe != nil {
			orDefault(&s.Busy.Probe.Interval, time.Second)
			orDefault(&s.Busy.Probe.Timeout, DefaultProbeTimeout)
			if s.Passthrough == nil {
				s.Passthrough = DefaultPassthrough()
			}
		}
		if s.Models != nil && s.Models.Loaded != nil {
			orDefault(&s.Models.Loaded.Probe.Interval, 5*time.Second)
		}
	}
}

func orDefault(p **Duration, v time.Duration) {
	if *p == nil {
		*p = &Duration{v}
	}
}

func (c *Config) validate() error {
	var errs []error
	fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	checkGuard := func(at string, qt, st *Duration) {
		if qt != nil && qt.Duration != 0 && qt.Duration < MinGuardTimeout {
			fail("%s.queue_timeout: 0 (no deadline) or at least %s", at, MinGuardTimeout)
		}
		if st != nil && st.Duration < MinGuardTimeout {
			fail("%s.start_timeout: must be at least %s (a dead-process guard)", at, MinGuardTimeout)
		}
	}
	defaults := c.Defaults
	checkGuard("defaults", defaults.QueueTimeout, defaults.StartTimeout)
	if c.GPU.ReserveMiB < 0 {
		fail("gpu.reserve_mib: must not be negative")
	}
	if c.GPU.SampleHz < 0 {
		fail("gpu.sample_hz: must not be negative")
	}
	if len(c.Services) == 0 {
		fail("services: at least one service is required")
	}
	listens := map[string]string{c.Admin.Listen: "admin.listen"}
	for _, name := range c.ServiceNames() {
		s := c.Services[name]
		at := "services." + name
		if s == nil {
			fail("%s: empty service", at)
			continue
		}
		if s.QueueTimeout != defaults.QueueTimeout || s.StartTimeout != defaults.StartTimeout {
			checkGuard(at, s.QueueTimeout, s.StartTimeout)
		}
		if s.Listen == "" {
			fail("%s.listen: required", at)
		} else if other, dup := listens[s.Listen]; dup {
			fail("%s.listen: %q is already used by %s", at, s.Listen, other)
		} else {
			listens[s.Listen] = at
		}
		u, err := url.Parse(s.Upstream)
		switch {
		case s.Upstream == "":
			fail("%s.upstream: required", at)
		case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "":
			fail("%s.upstream: %q is not an http(s) URL", at, s.Upstream)
		default:
			s.UpstreamURL = u
		}
		if err := s.Lifecycle.validate(); err != nil {
			fail("%s.lifecycle: %v", at, err)
		}
		if s.Priority != Interactive && s.Priority != Batch {
			fail("%s.priority: %q: want interactive or batch", at, s.Priority)
		}
		if s.VRAMMiB < 0 {
			fail("%s.vram_mib: must not be negative", at)
		}
		if err := s.validateKeep(); err != nil {
			fail("%s.keep_loaded: %v", at, err)
		}
		if s.Ready != nil && !strings.HasPrefix(s.Ready.Path, "/") {
			fail("%s.ready.path: must start with /", at)
		}
		if p := s.Busy.Probe; p != nil {
			if err := p.validate(); err != nil {
				fail("%s.busy.probe: %v", at, err)
			}
		}
		s.validatePassthrough(at, fail)
		for i, a := range s.Unload {
			if err := a.validate(s.Lifecycle.Driver); err != nil {
				fail("%s.unload[%d]: %v", at, i, err)
			}
		}
		s.validateModels(at, fail)
		s.validateProfiles(at, fail)
		s.validateWhenStopped(at, fail)
	}
	return errors.Join(errs...)
}

func (s *Service) validateModels(at string, fail func(string, ...any)) {
	m := s.Models
	if m == nil {
		return
	}
	if !strings.HasPrefix(m.Key, "json:") {
		fail("%s.models.key: %q: want json:<path>, e.g. json:.model", at, m.Key)
	}
	if m.Unload.HTTP == nil {
		fail("%s.models.unload: an http action is required", at)
	} else if err := m.Unload.validate(""); err != nil {
		fail("%s.models.unload: %v", at, err)
	}
	if m.Tags != "" && !strings.HasPrefix(m.Tags, "/") {
		fail("%s.models.tags: must start with /", at)
	}
	if m.Show != "" && !strings.HasPrefix(m.Show, "/") {
		fail("%s.models.show: must start with /", at)
	}
	if m.Show != "" && m.Tags == "" {
		fail("%s.models.show: needs models.tags (the file size)", at)
	}
	if m.ContextLength < 0 {
		fail("%s.models.context_length: must not be negative", at)
	}
	switch m.KVCacheType {
	case "", "f16", "q8_0", "q4_0":
	default:
		fail("%s.models.kv_cache_type: %q: want f16, q8_0 or q4_0", at, m.KVCacheType)
	}
	if m.Loaded != nil {
		if err := m.Loaded.Probe.validate(); err != nil {
			fail("%s.models.loaded.probe: %v", at, err)
		}
		if m.Loaded.Probe.Timeout != nil {
			fail("%s.models.loaded.probe.timeout: not supported (only busy.probe has a timeout)", at)
		}
	}
	for model, mib := range m.VRAMMiB {
		if mib < 0 {
			fail("%s.models.vram_mib[%q]: must not be negative", at, model)
		}
	}
}

func (s *Service) validateProfiles(at string, fail func(string, ...any)) {
	p := s.Profiles
	if p == nil {
		return
	}
	if s.Models != nil {
		fail("%s.profiles: not supported together with models", at)
	}
	if len(p.Rules) > 0 || p.Key != "" {
		if p.FormField() == "" {
			if _, err := p.JSONExpr(); err != nil {
				fail("%s.profiles.key: %v", at, err)
			}
		}
	}
	if len(p.Rules) == 0 && p.IdleMiB == 0 {
		fail("%s.profiles.rules: at least one rule (or idle_mib) is required", at)
	}
	if p.IdleMiB < 0 {
		fail("%s.profiles.idle_mib: must not be negative", at)
	}
	if p.IdleMiB > 0 && len(p.Jobs) == 0 {
		fail("%s.profiles.idle_mib: needs profiles.jobs (which requests are jobs)", at)
	}
	for i := range p.Jobs {
		m := &p.Jobs[i]
		m.Method = strings.ToUpper(m.Method)
		switch {
		case m.Method == "" && m.Path == "":
			fail("%s.profiles.jobs[%d]: needs method, path or both", at, i)
		case m.Path != "" && !strings.HasPrefix(m.Path, "/"):
			fail("%s.profiles.jobs[%d].path: must start with /", at, i)
		}
	}
	names := map[string]bool{}
	for i, r := range p.Rules {
		switch {
		case r.Name == "":
			fail("%s.profiles.rules[%d].name: required", at, i)
		case names[r.Name]:
			fail("%s.profiles.rules[%d].name: %q used twice", at, i, r.Name)
		}
		names[r.Name] = true
		if r.VRAMMiB <= 0 {
			fail("%s.profiles.rules[%d].vram_mib: must be positive", at, i)
		}
		if len(r.Within) == 0 {
			fail("%s.profiles.rules[%d].within: at least one value is required", at, i)
		}
	}
}

func (s *Service) validateWhenStopped(at string, fail func(string, ...any)) {
	for i := range s.WhenStopped {
		sr := &s.WhenStopped[i]
		sr.Method = strings.ToUpper(sr.Method)
		switch {
		case sr.Method == "" && sr.Path == "":
			fail("%s.when_stopped[%d]: needs method, path or both", at, i)
		case sr.Path != "" && !strings.HasPrefix(sr.Path, "/"):
			fail("%s.when_stopped[%d].path: must start with /", at, i)
		}
		switch sr.Method {
		case "", "GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS":
		default:
			fail("%s.when_stopped[%d].method %q: not supported", at, i, sr.Method)
		}
		if sr.Status == 0 {
			sr.Status = 200
		} else if sr.Status < 100 || sr.Status > 599 {
			fail("%s.when_stopped[%d].status: %d: want 100..599", at, i, sr.Status)
		}
		if sr.ContentType == "" && sr.Body != "" {
			sr.ContentType = "application/json"
		}
	}
}

func (s *Service) validatePassthrough(at string, fail func(string, ...any)) {
	for i := range s.Passthrough {
		m := &s.Passthrough[i]
		m.Method = strings.ToUpper(m.Method)
		switch {
		case m.Method == "" && m.Path == "":
			fail("%s.passthrough[%d]: needs method, path or both", at, i)
		case m.Path != "" && !strings.HasPrefix(m.Path, "/"):
			fail("%s.passthrough[%d].path: must start with /", at, i)
		}
		switch m.Method {
		case "", "GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS":
		default:
			fail("%s.passthrough[%d].method %q: not supported", at, i, m.Method)
		}
	}
}

func (l Lifecycle) validate() error {
	if l.Pidfile != "" && l.Driver != "command" {
		return fmt.Errorf("pidfile applies to driver command only, not %q", l.Driver)
	}
	if l.Pidfile != "" && !strings.HasPrefix(l.Pidfile, "/") {
		return errors.New("pidfile: must be an absolute path")
	}
	need := func(field, v string) error {
		if v == "" {
			return fmt.Errorf("driver %s needs %s", l.Driver, field)
		}
		return nil
	}
	switch l.Driver {
	case "docker":
		return need("container", l.Container)
	case "compose":
		return errors.Join(need("file", l.File), need("service", l.Service))
	case "systemd":
		return need("unit", l.Unit)
	case "command":
		return errors.Join(need("start", l.Start), need("stop", l.Stop))
	case "none":
		var errs []error
		if l.Container != "" && l.Unit != "" {
			errs = append(errs, errors.New("driver none: set container or unit as an attribution hint, not both"))
		}
		if l.User && l.Unit == "" {
			errs = append(errs, errors.New("driver none: user needs unit"))
		}
		if l.File != "" || l.Service != "" || l.Start != "" || l.Stop != "" {
			errs = append(errs, errors.New("driver none: only container or unit (with user) may be set, as an attribution hint"))
		}
		return errors.Join(errs...)
	case "":
		return errors.New("driver: required (docker, compose, systemd, command or none)")
	default:
		return fmt.Errorf("driver %q: want docker, compose, systemd, command or none", l.Driver)
	}
}

func (p Probe) validate() error {
	if !strings.HasPrefix(p.Path, "/") {
		return errors.New("path: must start with /")
	}
	if p.Timeout != nil && p.Timeout.Duration <= 0 {
		return errors.New("timeout: must be positive")
	}
	if p.Expr == "" {
		return errors.New("expr: required")
	}
	if _, err := gojq.Parse(p.Expr); err != nil {
		return fmt.Errorf("expr: %v", err)
	}
	return nil
}

func (a Action) validate(driver string) error {
	if a.Stop {
		if driver == "none" {
			return errors.New("stop: not possible with driver none")
		}
		return nil
	}
	if !strings.HasPrefix(a.HTTP.Path, "/") {
		return errors.New("http.path: must start with /")
	}
	switch a.HTTP.Method {
	case "":
		a.HTTP.Method = "POST"
	case "GET", "POST", "PUT", "DELETE", "PATCH":
	default:
		return fmt.Errorf("http.method %q: not supported", a.HTTP.Method)
	}
	return nil
}

func decodeStrict(n *yaml.Node, v any) error {
	b, err := yaml.Marshal(n)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	return dec.Decode(v)
}
