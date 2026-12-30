package sched

import (
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"slices"
	"testing"
	"time"

	"gpusched/internal/config"
)

// Section 1 numbers, measured on mlbox's RTX 4090.
const (
	totalMiB   = 24564
	foreignMiB = 592
	reserveMiB = 512
	capaMiB    = totalMiB - reserveMiB - foreignMiB // 23460
)

// spec is a service's peak during a job and what it holds once the job ends.
type spec struct{ peak, held int }

var specs = map[string]spec{
	"wan":     {23056, 17170},
	"ace":     {18356, 10394},
	"whisper": {5460, 4212},
	"kokoro":  {1258, 1258},
	"speaker": {2564, 2564},
	"a1111":   {2874, 506},
	"ollama":  {450, 450},     // the server alone (gpusched-3rl)
	"qwen3":   {14317, 13872}, // an Ollama model unit
}

var t0 = time.Date(2026, 10, 12, 12, 0, 0, 0, time.UTC)

func testUnits(mod func(*UnitConfig)) []UnitConfig {
	var us []UnitConfig
	for _, n := range []string{"a1111", "ace", "kokoro", "speaker", "wan", "whisper"} {
		u := UnitConfig{
			Name: n, VRAMMiB: specs[n].peak,
			QueueTimeout: 120 * time.Second, IdleStopAfter: 30 * time.Minute,
			Grace: 60 * time.Second, StartTimeout: 180 * time.Second,
		}
		if mod != nil {
			mod(&u)
		}
		us = append(us, u)
	}
	return us
}

// sim drives a Core against a simulated GPU. Services hold their idle VRAM
// once started, their peak while a job runs, and nothing once unloaded.
type sim struct {
	t        *testing.T
	c        *Core
	now      time.Time
	used     map[string]int
	foreign  int
	units    map[uint64]string // request -> unit
	admitted []uint64          // in admission order
	running  map[uint64]bool   // admitted and not yet released
	rejected map[uint64]*Rejection
	starting map[string]bool
	starts   []string // every start decision, in order
	unloads  []string // every unload decision, in order
	pendingU map[string]bool
	light    map[uint64]bool // admitted as light (passthrough)
	allow507 bool            // request() returns 0 on a 507 instead of failing
}

func newSim(t *testing.T, units []UnitConfig) *sim {
	return &sim{
		t: t, c: NewCore(reserveMiB, units), now: t0, used: map[string]int{}, foreign: foreignMiB,
		units: map[uint64]string{}, running: map[uint64]bool{}, rejected: map[uint64]*Rejection{},
		starting: map[string]bool{}, pendingU: map[string]bool{}, light: map[uint64]bool{},
	}
}

func (s *sim) snap() VRAMSnapshot {
	u := map[string]int{}
	for k, v := range s.used {
		u[k] = v
	}
	return VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: s.foreign, UsedMiB: u}
}

// eval runs Evaluate, checks the invariants, and applies the decisions.
//
// Invariants: a unit with requests in flight, a busy signal, or a start in
// progress is never unloaded, except a keep_loaded reload that no request
// waits for. A unit that is only in busy.grace is unloaded
// only as an eviction for an interactive request (gpusched-26j), never by idle
// stop and never for a batch request, unless an interactive request ended its
// grace earlier in the same evaluation (DecideEndGrace). A light admission goes to a loaded unit
// and changes nothing in it.
func (s *sim) eval() {
	s.t.Helper()
	active, grace := map[string]bool{}, map[string]bool{}
	for n, u := range s.c.units {
		active[n] = u.active() || (u.phase == Starting && !u.abortable())
		grace[n] = u.busy(s.now) && !active[n]
	}
	interactiveFor := map[string]bool{}
	for _, q := range s.c.queue {
		if q.class(s.now) == config.Interactive {
			interactiveFor[q.unit] = true
		}
	}
	endedGrace := map[string]bool{}
	for _, d := range s.c.Evaluate(s.now, s.snap()) {
		switch d.Kind {
		case DecideEndGrace:
			if !grace[d.Unit] || !interactiveFor[d.For] {
				s.t.Fatalf("%s: ended grace of %s (in grace %v) for %q, not an interactive request", s.now.Sub(t0), d.Unit, grace[d.Unit], d.For)
			}
			endedGrace[d.Unit] = true
		case DecideAdmit:
			s.admitted = append(s.admitted, d.ID)
			if d.Light {
				u := s.c.units[d.Unit]
				// Loaded when admitted; the same evaluation may have
				// chosen it for unloading since (it is not in flight).
				if u.phase != Loaded && u.phase != Unloading && !(u.phase == Stopped && u.parked) {
					s.t.Fatalf("%s: light admission to %s in phase %s", s.now.Sub(t0), d.Unit, u.phase)
				}
				s.light[d.ID] = true
				continue
			}
			s.running[d.ID] = true
			// The job allocates its peak, or, if that is above the whole GPU
			// (peak capped, gpusched-72u.9 and -3rl), runs in what it has. A
			// profile job allocates its profile's peak.
			s.used[d.Unit] = min(specs[d.Unit].peak, s.c.effPeak(s.c.units[d.Unit], s.snap()))
		case DecideReject:
			s.rejected[d.ID] = d.Rejection
		case DecideStart:
			s.starting[d.Unit] = true
			s.starts = append(s.starts, d.Unit)
		case DecideUnload:
			if active[d.Unit] {
				s.t.Fatalf("%s: unloaded busy unit %s", s.now.Sub(t0), d.Unit)
			}
			if grace[d.Unit] && (d.Reason != "evict" || !interactiveFor[d.For]) && !endedGrace[d.Unit] {
				s.t.Fatalf("%s: unloaded %s in grace (reason %s, for %q, not an interactive request)", s.now.Sub(t0), d.Unit, d.Reason, d.For)
			}
			delete(s.starting, d.Unit) // an aborted reload
			s.unloads = append(s.unloads, d.Unit)
			s.pendingU[d.Unit] = true
		}
	}

	for n, u := range s.c.units {
		if u.phase == Unloading && u.inFlight > 0 {
			s.t.Fatalf("%s: unit %s unloading with %d in flight", s.now.Sub(t0), n, u.inFlight)
		}
	}
	if h := s.c.headroom(s.now, s.snap()); h < 0 {
		s.t.Fatalf("%s: headroom %d < 0", s.now.Sub(t0), h)
	}
}

// fullAdmits counts the requests for unit admitted so far that are not light.
func fullAdmits(s *sim, unit string) int {
	n := 0
	for _, id := range s.admitted {
		if s.units[id] == unit && !s.light[id] {
			n++
		}
	}
	return n
}

func (s *sim) req(unit string, prio config.Priority) uint64 {
	s.t.Helper()
	return s.request(Request{Service: unit, Priority: prio})
}

// lightReq sends a light (passthrough) request, such as a status poll.
func (s *sim) lightReq(unit string) uint64 {
	s.t.Helper()
	return s.request(Request{Service: unit, Priority: config.Batch, Light: true})
}

func (s *sim) request(r Request) uint64 {
	s.t.Helper()
	unit := r.Service
	id, rej := s.c.Enqueue(s.now, s.snap(), r)
	if rej != nil {
		if rej.Status == http.StatusInsufficientStorage && s.allow507 {
			return 0 // pinned units hold too much (gpusched-3is)
		}
		s.t.Fatalf("enqueue %s: %v", unit, rej)
	}
	s.units[id] = unit
	s.eval()
	return id
}

// ready finishes a start.
func (s *sim) ready(unit string, err error) {
	s.t.Helper()
	if !s.starting[unit] {
		s.t.Fatalf("%s is not starting", unit)
	}
	delete(s.starting, unit)
	if err == nil {
		s.used[unit] = specs[unit].held
	}
	s.c.StartDone(s.now, unit, err)
	s.eval()
}

// unloaded finishes an unload; on success the VRAM is gone first.
func (s *sim) unloaded(unit string, err error) {
	s.t.Helper()
	if !s.pendingU[unit] {
		s.t.Fatalf("%s is not unloading", unit)
	}
	delete(s.pendingU, unit)
	if err == nil {
		s.used[unit] = 0
	}
	s.c.UnloadDone(s.now, unit, err)
	s.eval()
}

// settle completes every pending start and unload successfully.
func (s *sim) settle() {
	s.t.Helper()
	for len(s.starting)+len(s.pendingU) > 0 {
		for _, u := range sortedKeys(s.pendingU) {
			s.unloaded(u, nil)
		}
		for _, u := range sortedKeys(s.starting) {
			s.ready(u, nil)
		}
	}
}

func sortedKeys(m map[string]bool) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

// done ends a job. Once the unit has nothing in flight, it drops to its held
// VRAM.
func (s *sim) done(id uint64) {
	s.t.Helper()
	if !s.running[id] {
		s.t.Fatalf("request %d is not running", id)
	}
	delete(s.running, id)
	unit := s.units[id]
	s.c.Release(s.now, unit, false)
	if s.c.units[unit].inFlight == 0 {
		s.used[unit] = specs[unit].held
	}
	s.eval()
}

func (s *sim) advance(d time.Duration) {
	s.t.Helper()
	s.now = s.now.Add(d)
	s.eval()
}

func (s *sim) isAdmitted(id uint64) bool { return slices.Contains(s.admitted, id) }

func (s *sim) mustAdmitted(id uint64, want bool) {
	s.t.Helper()
	if got := s.isAdmitted(id); got != want {
		s.t.Fatalf("%s: request %d (%s) admitted = %v, want %v (queue %+v)", s.now.Sub(t0), id, s.units[id], got, want, s.c.Status(s.now, s.snap()).Queue)
	}
}

// run admits and settles a job for unit and returns its id.
func (s *sim) run(unit string) uint64 {
	s.t.Helper()
	id := s.req(unit, config.Interactive)
	s.settle()
	s.mustAdmitted(id, true)
	return id
}

// load leaves unit loaded and idle (job done, grace over), last used at the
// current time.
func (s *sim) load(unit string) {
	s.t.Helper()
	s.done(s.run(unit))
}

func TestAdmissionTable(t *testing.T) {
	type loaded struct {
		unit string
		busy bool
	}
	cases := []struct {
		name        string
		pin         string
		loaded      []loaded // in LRU order, oldest first
		graceLeft   bool     // the last loaded unit is still in grace
		batch       bool     // the request is batch (default interactive)
		request     string
		wantAdmit   bool
		wantUnloads []string
	}{
		{name: "empty GPU starts kokoro", request: "kokoro", wantAdmit: true},
		{name: "wan fits alone", request: "wan", wantAdmit: true},
		{name: "wan waits for busy whisper", loaded: []loaded{{"whisper", true}}, request: "wan"},
		{name: "wan evicts idle kokoro then whisper (LRU)", loaded: []loaded{{"kokoro", false}, {"whisper", false}},
			request: "wan", wantUnloads: []string{"kokoro", "whisper"}},
		{name: "wan evicts idle whisper then kokoro (LRU)", loaded: []loaded{{"whisper", false}, {"kokoro", false}},
			request: "wan", wantUnloads: []string{"whisper", "kokoro"}},
		{name: "ace evicts only the LRU unit it needs", loaded: []loaded{{"kokoro", false}, {"whisper", false}, {"a1111", false}},
			request: "ace", wantUnloads: []string{"kokoro"}},
		{name: "no eviction when evicting all idle is not enough", loaded: []loaded{{"kokoro", false}, {"whisper", true}},
			request: "wan"},
		{name: "pinned unit is not evicted", pin: "kokoro", loaded: []loaded{{"kokoro", false}, {"whisper", false}},
			request: "ace", wantUnloads: []string{"whisper"}},
		{name: "unit in grace is not evicted for batch", loaded: []loaded{{"kokoro", false}, {"whisper", false}}, graceLeft: true,
			batch: true, request: "wan"},
		{name: "interactive evicts a unit in grace, idle units first", loaded: []loaded{{"kokoro", false}, {"whisper", false}}, graceLeft: true,
			request: "wan", wantUnloads: []string{"kokoro", "whisper"}},
		{name: "interactive evicts idle units before one in grace", loaded: []loaded{{"whisper", false}, {"a1111", false}, {"kokoro", false}}, graceLeft: true,
			request: "ace", wantUnloads: []string{"whisper"}},
		{name: "busy unit is not evicted for interactive", loaded: []loaded{{"kokoro", false}, {"whisper", true}}, graceLeft: true,
			request: "wan"},
		{name: "idle loaded whisper needs only its growth", loaded: []loaded{{"speaker", true}, {"whisper", false}},
			request: "whisper", wantAdmit: true},
		{name: "idle whisper cannot grow beside busy ace", loaded: []loaded{{"whisper", false}, {"ace", true}},
			request: "whisper"},
		{name: "busy whisper takes another request", loaded: []loaded{{"wan", false}, {"whisper", true}},
			request: "whisper", wantAdmit: true},
		{name: "speaker fits beside busy ace", loaded: []loaded{{"ace", true}}, request: "speaker", wantAdmit: true},
		{name: "a1111 does not fit beside busy wan", loaded: []loaded{{"wan", true}}, request: "a1111"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSim(t, testUnits(func(u *UnitConfig) { u.Pin = u.Name == tc.pin }))
			for i, l := range tc.loaded {
				id := s.run(l.unit)
				if !l.busy {
					s.done(id)
				}
				if i < len(tc.loaded)-1 || !tc.graceLeft {
					s.advance(2 * time.Minute)
				}
			}
			s.unloads = nil
			prio := config.Interactive
			if tc.batch {
				prio = config.Batch
			}
			id := s.req(tc.request, prio)
			s.c.StartDone(s.now, tc.request, nil) // count a start as admission
			for _, d := range s.c.Evaluate(s.now, s.snap()) {
				if d.Kind == DecideAdmit {
					s.admitted = append(s.admitted, d.ID)
				}
			}
			s.mustAdmitted(id, tc.wantAdmit)
			if !slices.Equal(s.unloads, tc.wantUnloads) {
				t.Fatalf("unloads = %v, want %v", s.unloads, tc.wantUnloads)
			}
		})
	}
}

func TestWanWaitsForBusyWhisperThenRuns(t *testing.T) {
	s := newSim(t, testUnits(nil))
	whisper := s.run("whisper")
	s.advance(10 * time.Second)
	wan := s.req("wan", config.Batch)
	s.settle()
	s.mustAdmitted(wan, false)
	if len(s.unloads) != 0 {
		t.Fatalf("unloads while whisper busy: %v", s.unloads)
	}

	s.advance(20 * time.Second)
	s.done(whisper) // whisper drops to 4212 and enters grace
	s.mustAdmitted(wan, false)
	s.advance(59 * time.Second)
	s.mustAdmitted(wan, false)
	if len(s.unloads) != 0 {
		t.Fatalf("whisper evicted during grace: %v", s.unloads)
	}
	s.advance(time.Second) // grace over: whisper is a candidate
	if !slices.Equal(s.unloads, []string{"whisper"}) {
		t.Fatalf("unloads = %v, want [whisper]", s.unloads)
	}
	s.settle()
	s.mustAdmitted(wan, true)
}

func TestKokoroStreamDoesNotStarveWan(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) { u.QueueTimeout = time.Hour }))
	k := s.run("kokoro") // kokoro busy
	wan := s.req("wan", config.Interactive)
	s.mustAdmitted(wan, false)

	var stream []uint64
	for i := 0; i < 20; i++ {
		s.advance(5 * time.Second)
		stream = append(stream, s.req("kokoro", config.Interactive))
		if i == 0 {
			// The first kokoro job ends; the rest queue behind wan. Wan is
			// interactive, so kokoro's grace does not protect it: wan evicts
			// it at once (gpusched-26j).
			s.done(k)
			if !slices.Equal(s.unloads, []string{"kokoro"}) {
				t.Fatalf("unloads = %v, want [kokoro]", s.unloads)
			}
		}
	}
	for _, id := range stream {
		s.mustAdmitted(id, false)
	}
	s.settle()
	s.mustAdmitted(wan, true)
	for _, id := range stream {
		s.mustAdmitted(id, false) // wan is busy: kokoro does not fit beside it
	}
	s.done(wan)
	s.advance(time.Minute) // kokoro (interactive) evicted wan as soon as its job ended
	s.settle()
	for _, id := range stream {
		s.mustAdmitted(id, true)
	}
}

func TestBackfillNeverDelaysHead(t *testing.T) {
	s := newSim(t, testUnits(nil))
	whisper := s.run("whisper") // busy: 5460 reserved, headroom 18000
	ace := s.req("ace", config.Interactive)
	s.mustAdmitted(ace, false)

	// Kokoro and speaker fit now and ace still fits beside them once whisper
	// is gone: 18356 + 1258 + 2564 = 22178 <= 23460.
	kokoro := s.req("kokoro", config.Interactive)
	speaker := s.req("speaker", config.Interactive)
	// A1111 fits now (headroom 14178) but with ace it would not:
	// 22178 + 2874 = 25052 > 23460. It is not backfilled.
	a1111 := s.req("a1111", config.Interactive)
	s.settle()
	s.mustAdmitted(kokoro, true)
	s.mustAdmitted(speaker, true)
	s.mustAdmitted(a1111, false)

	// Whisper finishes; kokoro and speaker keep running. Ace is interactive,
	// so it evicts whisper in its grace at once (gpusched-26j), without
	// waiting for the backfilled jobs.
	s.done(whisper)
	s.advance(61 * time.Second)
	s.settle()
	s.mustAdmitted(ace, true)
	if !slices.Equal(s.unloads, []string{"whisper"}) {
		t.Fatalf("unloads = %v, want [whisper]", s.unloads)
	}
}

func TestBackfillNotAllowedWhenHeadWouldNotFit(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.run("whisper")
	wan := s.req("wan", config.Interactive)
	kokoro := s.req("kokoro", config.Batch) // fits now, but 23056 + 1258 > 23460
	s.settle()
	s.mustAdmitted(wan, false)
	s.mustAdmitted(kokoro, false)
}

func TestInteractiveBeforeBatchAndFIFO(t *testing.T) {
	s := newSim(t, testUnits(nil))
	w := s.run("wan") // busy, nothing else fits
	b1 := s.req("kokoro", config.Batch)
	i1 := s.req("speaker", config.Interactive)
	i2 := s.req("a1111", config.Interactive)
	q := s.c.Status(s.now, s.snap()).Queue
	var order []string
	for _, r := range q {
		order = append(order, r.Service)
	}
	if !slices.Equal(order, []string{"speaker", "a1111", "kokoro"}) {
		t.Fatalf("queue order = %v", order)
	}
	s.done(w)
	s.advance(61 * time.Second) // wan idle: evicted for speaker
	s.settle()
	for _, id := range []uint64{b1, i1, i2} {
		s.mustAdmitted(id, true)
	}
	if got := s.starts[len(s.starts)-3:]; !slices.Equal(got, []string{"speaker", "a1111", "kokoro"}) {
		t.Fatalf("start order = %v", got)
	}
}

func TestBatchAgesToInteractive(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) { u.QueueTimeout = time.Hour }))
	s.run("wan")
	batch := s.req("ace", config.Batch)
	s.advance(5 * time.Minute)
	inter := s.req("whisper", config.Interactive)

	order := func() []string {
		var o []string
		for _, r := range s.c.Status(s.now, s.snap()).Queue {
			o = append(o, r.Service+":"+string(r.Priority))
		}
		return o
	}
	if got := order(); !slices.Equal(got, []string{"whisper:interactive", "ace:batch"}) {
		t.Fatalf("before aging: %v", got)
	}
	if next := s.c.NextWake(s.now); !next.Equal(t0.Add(AgeToInteractive)) {
		t.Fatalf("NextWake = %v, want the aging time", next.Sub(t0))
	}
	s.advance(5 * time.Minute)
	if got := order(); !slices.Equal(got, []string{"ace:interactive", "whisper:interactive"}) {
		t.Fatalf("after aging: %v", got)
	}
	_ = batch
	_ = inter
}

func TestQueueTimeout503(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) {
		if u.Name == "kokoro" {
			u.QueueTimeout = 35 * time.Second
		}
	}))
	s.run("wan")
	k := s.req("kokoro", config.Interactive)
	if next := s.c.NextWake(s.now); !next.Equal(s.now.Add(35 * time.Second)) {
		t.Fatalf("NextWake = %v", next.Sub(s.now))
	}
	s.advance(34 * time.Second)
	if s.rejected[k] != nil {
		t.Fatal("rejected early")
	}
	s.advance(time.Second)
	r := s.rejected[k]
	if r == nil || r.Status != http.StatusServiceUnavailable || r.RetryAfter <= 0 {
		t.Fatalf("rejection = %+v, want 503 with RetryAfter", r)
	}
	if n := len(s.c.queue); n != 0 {
		t.Fatalf("queue length %d after timeout", n)
	}
	if len(s.unloads) != 0 {
		t.Fatalf("timeout touched services: %v", s.unloads)
	}
}

func TestNoQueueTimeoutWaitsForever(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) {
		if u.Name == "kokoro" {
			u.QueueTimeout = 0
		}
	}))
	s.run("wan")
	k := s.req("kokoro", config.Interactive)
	s.advance(72 * time.Hour)
	if s.rejected[k] != nil {
		t.Fatalf("request with no queue_timeout was rejected: %+v", s.rejected[k])
	}
	if n := len(s.c.queue); n != 1 {
		t.Fatalf("queue length %d, want the request still waiting", n)
	}
}

func TestNeverFits507(t *testing.T) {
	// vram_mib above total − reserve_mib (24052) cannot fit even on an empty GPU.
	units := append(testUnits(nil), UnitConfig{Name: "huge", VRAMMiB: 24100, QueueTimeout: time.Minute})
	s := newSim(t, units)
	_, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "huge"})
	if rej == nil || rej.Status != http.StatusInsufficientStorage {
		t.Fatalf("rejection = %+v, want 507", rej)
	}
}

// A peak above the current capacity (foreign VRAM grew, or a learned peak went
// past it) is not a 507: the unit waits for the whole GPU (gpusched-72u.9).
// On mlbox an Ollama runner holds about 450 MiB more than /api/ps reports,
// which counts as foreign until the model is unloaded.
func TestPeakAboveCapacityWaitsForWholeGPU(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(s *sim)
	}{
		{"foreign grew", func(s *sim) { s.foreign += 500 }},
		{"learned peak", func(s *sim) { s.c.SetLearnedPeak("wan", 23500) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSim(t, testUnits(nil))
			done := s.run("whisper")
			s.done(done)
			s.advance(2 * time.Minute) // past whisper's grace
			tc.setup(s)
			if p, capa := s.c.peak(s.c.units["wan"], s.snap()), s.c.capacity(s.snap()); p != min(capa, max(specs["wan"].peak, s.c.units["wan"].learned)) {
				t.Fatalf("peak(wan) = %d, capacity %d", p, capa)
			}
			id, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "wan", Priority: config.Batch})
			if rej != nil {
				t.Fatalf("enqueue wan: %v, want queued", rej)
			}
			s.units[id] = "wan"
			s.eval()
			if !slices.Equal(s.unloads, []string{"whisper"}) {
				t.Fatalf("unloads = %v, want [whisper]", s.unloads)
			}
			s.unloaded("whisper", nil)
			if !slices.Contains(s.starts, "wan") {
				t.Fatalf("starts = %v, want wan started once the GPU is empty", s.starts)
			}
		})
	}
}

func TestStartFailureReleasesReservation(t *testing.T) {
	s := newSim(t, testUnits(nil))
	wan := s.req("wan", config.Interactive)
	if !s.starting["wan"] {
		t.Fatal("wan not starting")
	}
	if h := s.c.headroom(s.now, s.snap()); h != capaMiB-23056 {
		t.Fatalf("headroom while starting = %d, want %d", h, capaMiB-23056)
	}
	k := s.req("kokoro", config.Interactive)
	s.mustAdmitted(k, false)
	s.ready("wan", errors.New("container exited"))
	if r := s.rejected[wan]; r == nil || r.Status != http.StatusBadGateway {
		t.Fatalf("wan rejection = %+v, want 502", r)
	}
	if p := s.c.Phase("wan"); p != Stopped {
		t.Fatalf("wan phase = %s", p)
	}
	if h := s.c.headroom(s.now, s.snap()); h != capaMiB-1258 {
		t.Fatalf("headroom after failure = %d, want %d (kokoro only)", h, capaMiB-1258)
	}
	s.settle()
	s.mustAdmitted(k, true)
}

func TestCancelRemovesFromQueue(t *testing.T) {
	s := newSim(t, testUnits(nil))
	w := s.run("whisper")
	wan := s.req("wan", config.Interactive)
	k := s.req("kokoro", config.Interactive)
	if !s.c.Cancel(s.now, wan) {
		t.Fatal("cancel of queued request returned false")
	}
	s.eval() // the head is gone: kokoro fits and is admitted
	s.settle()
	s.mustAdmitted(k, true)
	if s.c.Cancel(s.now, wan) {
		t.Fatal("second cancel returned true")
	}
	if n := len(s.c.queue); n != 0 {
		t.Fatalf("queue length %d", n)
	}
	_ = w

	// Cancel while waiting for a start drops the in-flight count.
	a := s.req("a1111", config.Interactive)
	if !s.starting["a1111"] || !s.c.Cancel(s.now, a) {
		t.Fatal("cancel during start failed")
	}
	if n := s.c.units["a1111"].inFlight; n != 0 {
		t.Fatalf("a1111 in flight = %d", n)
	}
}

func TestIdleStop(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) {
		if u.Name == "speaker" {
			u.IdleStopAfter = 0
		}
	}))
	s.load("kokoro")
	s.load("speaker")
	s.advance(29 * time.Minute)
	if len(s.unloads) != 0 {
		t.Fatalf("early idle stop: %v", s.unloads)
	}
	if next := s.c.NextWake(s.now); !next.Equal(t0.Add(30 * time.Minute)) {
		t.Fatalf("NextWake = %v", next.Sub(t0))
	}
	s.advance(time.Minute)
	if !slices.Equal(s.unloads, []string{"kokoro"}) {
		t.Fatalf("unloads = %v, want [kokoro]", s.unloads)
	}
	s.settle()
	if p := s.c.Phase("kokoro"); p != Stopped {
		t.Fatalf("kokoro phase %s", p)
	}
}

func TestUnloadFailureSkipsUnit(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) { u.QueueTimeout = time.Hour }))
	s.load("whisper")
	s.advance(2 * time.Minute)
	wan := s.req("wan", config.Interactive)
	s.unloaded("whisper", errors.New("timeout"))
	s.mustAdmitted(wan, false)
	if len(s.unloads) != 1 {
		t.Fatalf("retried at once: %v", s.unloads)
	}
	s.advance(EvictRetryAfter)
	if !slices.Equal(s.unloads, []string{"whisper", "whisper"}) {
		t.Fatalf("unloads = %v", s.unloads)
	}
	s.settle()
	s.mustAdmitted(wan, true)
}

func TestExternalBusyBlocksEviction(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("whisper")
	s.c.SetBusy(s.now, "whisper", true) // probe sees a job
	s.advance(2 * time.Minute)
	wan := s.req("wan", config.Interactive)
	if len(s.unloads) != 0 {
		t.Fatalf("evicted externally busy unit: %v", s.unloads)
	}
	s.c.SetBusy(s.now, "whisper", false)
	s.advance(time.Minute)
	s.settle()
	s.mustAdmitted(wan, true)
}

func TestUnknownPeakNeedsWholeGPU(t *testing.T) {
	units := append(testUnits(nil), UnitConfig{Name: "new", QueueTimeout: time.Minute, Grace: time.Minute})
	s := newSim(t, units)
	s.load("kokoro")
	s.advance(2 * time.Minute)
	n := s.req("new", config.Interactive)
	if !slices.Equal(s.unloads, []string{"kokoro"}) {
		t.Fatalf("unloads = %v", s.unloads)
	}
	s.unloaded("kokoro", nil)
	if !s.starting["new"] {
		t.Fatal("new not starting")
	}
	s.c.StartDone(s.now, "new", nil)
	delete(s.starting, "new")
	s.eval()
	s.mustAdmitted(n, true)
	// Once learned, its peak is used.
	s.c.SetLearnedPeak("new", 3000)
	if st := s.c.Status(s.now, s.snap()); st.Services[len(st.Services)-1].PeakMiB != 3000 {
		t.Fatalf("peak not learned: %+v", st.Services[len(st.Services)-1])
	}
}

func TestStatus(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.run("whisper")
	s.load("kokoro")
	s.req("wan", config.Batch)
	st := s.c.Status(s.now, s.snap())
	if st.GPU.TotalMiB != totalMiB || st.GPU.ForeignMiB != foreignMiB || st.GPU.ReserveMiB != reserveMiB {
		t.Fatalf("gpu = %+v", st.GPU)
	}
	if want := capaMiB - 5460 - 1258; st.GPU.HeadroomMiB != want {
		t.Fatalf("headroom = %d, want %d", st.GPU.HeadroomMiB, want)
	}
	states := map[string]string{}
	for _, sv := range st.Services {
		states[sv.Name] = sv.State
	}
	if states["whisper"] != "busy" || states["kokoro"] != "busy" || states["wan"] != "stopped" {
		t.Fatalf("states = %v", states) // kokoro is still in grace
	}
	if len(st.Queue) != 1 || st.Queue[0].Service != "wan" || st.Queue[0].Priority != config.Batch {
		t.Fatalf("queue = %+v", st.Queue)
	}
}

// TestNothingBusyIsEvicted runs random operation sequences; sim.eval fails the
// test if a unit with requests in flight, a busy signal or a start in progress
// is ever unloaded, if a unit in grace is unloaded other than for an
// interactive request, or if the headroom goes negative.
func TestNothingBusyIsEvicted(t *testing.T) {
	randomOps(t, func(r *rand.Rand, u *UnitConfig) { u.Pin = r.Intn(8) == 0 })
}

// The same with keep_loaded units: reloads and aborted reloads join in.
func TestNothingBusyIsEvictedKeepLoaded(t *testing.T) {
	randomOps(t, func(r *rand.Rand, u *UnitConfig) {
		if r.Intn(2) == 0 {
			u.Keep = &KeepConfig{Settle: 20 * time.Second, VRAMMiB: specs[u.Name].held}
		}
	})
}

func randomOps(t *testing.T, mod func(*rand.Rand, *UnitConfig)) {
	names := []string{"a1111", "ace", "kokoro", "speaker", "wan", "whisper"}
	for seed := int64(1); seed <= 200; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			s := newSim(t, testUnits(func(u *UnitConfig) {
				u.Grace = time.Duration(r.Intn(3)) * 30 * time.Second
				u.IdleStopAfter = time.Duration(r.Intn(3)) * 5 * time.Minute
				mod(r, u)
			}))
			s.allow507 = true
			for step := 0; step < 300; step++ {
				switch r.Intn(8) {
				case 0, 1:
					prio := config.Interactive
					if r.Intn(2) == 0 {
						prio = config.Batch
					}
					s.req(names[r.Intn(len(names))], prio)
				case 2:
					if ids := runningIDs(s); len(ids) > 0 {
						s.done(ids[r.Intn(len(ids))])
					}
				case 3:
					s.advance(time.Duration(r.Intn(90)) * time.Second)
				case 4:
					if ks := sortedKeys(s.starting); len(ks) > 0 {
						var err error
						if r.Intn(5) == 0 {
							err = errors.New("start failed")
						}
						s.ready(ks[r.Intn(len(ks))], err)
					}
				case 5:
					if ks := sortedKeys(s.pendingU); len(ks) > 0 {
						var err error
						if r.Intn(5) == 0 {
							err = errors.New("unload failed")
						}
						s.unloaded(ks[r.Intn(len(ks))], err)
					}
				case 6:
					// A probe sees a job on a unit that already holds a
					// reservation, or the job ends.
					n := names[r.Intn(len(names))]
					if u := s.c.units[n]; u.inFlight > 0 || u.extBusy {
						s.c.SetBusy(s.now, n, !u.extBusy)
						s.eval()
					}
				case 7:
					// A status poll. To a loaded unit it passes at once and
					// leaves the unit as it was.
					n := names[r.Intn(len(names))]
					u := s.c.units[n]
					loaded, inFlight, lastEnd, full := u.phase == Loaded, u.inFlight, u.lastEnd, fullAdmits(s, n)
					id := s.lightReq(n)
					if loaded && !s.light[id] {
						t.Fatalf("%s: light request to loaded %s not passed through", s.now.Sub(t0), n)
					}
					if loaded && fullAdmits(s, n) == full && (u.inFlight != inFlight || !u.lastEnd.Equal(lastEnd)) {
						t.Fatalf("%s: light request changed %s", s.now.Sub(t0), n)
					}
				}
			}
		})
	}
}

func runningIDs(s *sim) []uint64 {
	var ids []uint64
	for id := range s.running {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func TestSetRunningReconciles(t *testing.T) {
	s := newSim(t, testUnits(nil))
	// gpusched restarted while whisper kept running with 4212 MiB.
	s.used["whisper"] = 4212
	s.c.SetRunning(s.now, "whisper", true)
	if p := s.c.Phase("whisper"); p != Loaded {
		t.Fatalf("phase %s", p)
	}
	wan := s.req("wan", config.Interactive)
	if !slices.Equal(s.unloads, []string{"whisper"}) {
		t.Fatalf("unloads = %v", s.unloads)
	}
	s.settle()
	s.mustAdmitted(wan, true)
	s.c.SetRunning(s.now, "wan", false) // stopped outside gpusched
	if p, n := s.c.Phase("wan"), s.c.units["wan"].inFlight; p != Stopped || n != 0 {
		t.Fatalf("phase %s, in flight %d", p, n)
	}
}

// gpusched-ckd: on mlbox a ComfyUI (wan) job ended, then A1111 was admitted
// beside the idle ComfyUI. ComfyUI's GET /history polls then needed its full
// peak and queued until A1111 was evicted. A light request to a running unit
// passes straight through and leaves the unit as it was.
func TestLightPassesThroughLoadedUnit(t *testing.T) {
	s := newSim(t, testUnits(nil))
	wan := s.run("wan")
	s.done(wan)
	s.advance(2 * time.Minute) // wan idle, holding 17170
	a := s.req("a1111", config.Batch)
	s.settle()
	s.mustAdmitted(a, true) // a1111 busy beside the idle wan
	before := *s.c.units["wan"]

	poll := s.lightReq("wan")
	s.mustAdmitted(poll, true)
	if !s.light[poll] {
		t.Fatal("poll admitted as a full request")
	}
	u := s.c.units["wan"]
	if u.inFlight != 0 || s.c.Busy(s.now, "wan") || !u.lastEnd.Equal(before.lastEnd) || !u.lastUsed.Equal(before.lastUsed) {
		t.Fatalf("light request changed wan: in flight %d, busy %v", u.inFlight, s.c.Busy(s.now, "wan"))
	}
	// A full request still needs wan's growth to its peak and waits.
	job := s.req("wan", config.Batch)
	s.mustAdmitted(job, false)
	// Light requests pass a queued full request for the same unit.
	poll2 := s.lightReq("wan")
	s.mustAdmitted(poll2, true)
	if len(s.unloads) != 0 {
		t.Fatalf("unloads = %v", s.unloads)
	}
}

func TestLightToStoppedUnitStarts(t *testing.T) {
	s := newSim(t, testUnits(nil))
	id := s.lightReq("kokoro")
	if !s.starting["kokoro"] {
		t.Fatal("kokoro not starting for a light request")
	}
	s.settle()
	s.mustAdmitted(id, true)
	if s.light[id] {
		t.Fatal("start admitted as light")
	}
	if n := s.c.units["kokoro"].inFlight; n != 1 {
		t.Fatalf("in flight = %d, want 1 (a request that started the unit counts)", n)
	}
	s.done(id)
}

// A light request that arrives while its unit is being unloaded waits for the
// unload and then starts the unit like any request. If the unload fails, the
// unit is still running and the request passes through.
func TestLightDuringUnload(t *testing.T) {
	t.Run("unload succeeds", func(t *testing.T) {
		s := newSim(t, testUnits(nil))
		s.load("whisper")
		s.advance(2 * time.Minute)
		if err := s.c.Unload(s.now, "whisper", s.snap()); err != nil {
			t.Fatal(err)
		}
		s.eval()
		id := s.lightReq("whisper")
		s.mustAdmitted(id, false)
		if s.starting["whisper"] {
			t.Fatal("start decided while unloading")
		}
		s.unloaded("whisper", nil)
		if !s.starting["whisper"] {
			t.Fatal("whisper not started after the unload")
		}
		s.settle()
		s.mustAdmitted(id, true)
		if s.light[id] || s.c.units["whisper"].inFlight != 1 {
			t.Fatalf("light %v, in flight %d: want a full admission", s.light[id], s.c.units["whisper"].inFlight)
		}
	})
	t.Run("unload fails", func(t *testing.T) {
		s := newSim(t, testUnits(nil))
		s.load("whisper")
		s.advance(2 * time.Minute)
		if err := s.c.Unload(s.now, "whisper", s.snap()); err != nil {
			t.Fatal(err)
		}
		s.eval()
		id := s.lightReq("whisper")
		s.mustAdmitted(id, false)
		s.unloaded("whisper", errors.New("timeout"))
		s.mustAdmitted(id, true)
		if !s.light[id] || s.c.units["whisper"].inFlight != 0 {
			t.Fatalf("light %v, in flight %d: want a light admission", s.light[id], s.c.units["whisper"].inFlight)
		}
	})
}

// A light request keeps no unit from idle stop and does not extend grace.
func TestLightDoesNotKeepUnitBusy(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("kokoro") // grace 60 s from now
	for i := 0; i < 30; i++ {
		s.advance(time.Minute)
		s.lightReq("kokoro")
		if i == 0 && s.c.Busy(s.now, "kokoro") {
			t.Fatal("kokoro busy after its grace, with light requests only")
		}
	}
	if !slices.Equal(s.unloads, []string{"kokoro"}) {
		t.Fatalf("unloads = %v, want the idle stop of kokoro", s.unloads)
	}
}

// gpusched-26j: after an Ollama chat, an interactive request waited for the
// model's busy.grace to run out. An interactive request ends the grace of a
// unit with nothing in flight, so the unit reserves what it holds and the
// request fits beside it without an eviction; a batch request still waits.
func TestInteractiveEndsGrace(t *testing.T) {
	units := testUnits(nil)
	units = append(units, UnitConfig{Name: "qwen", VRAMMiB: 16000, QueueTimeout: time.Minute, Grace: time.Minute})
	specs["qwen"] = spec{16000, 14400}
	t.Cleanup(func() { delete(specs, "qwen") })

	for _, prio := range []config.Priority{config.Interactive, config.Batch} {
		t.Run(string(prio), func(t *testing.T) {
			s := newSim(t, units)
			s.load("whisper") // 4212 held
			s.advance(2 * time.Minute)
			id := s.req("whisper", prio) // idle whisper needs 1248 more: fits
			s.mustAdmitted(id, true)
			s.done(id) // whisper in grace: 5460 reserved
			s.advance(5 * time.Second)
			s.done(s.run("qwen")) // qwen in grace: 16000 reserved, 14400 held
			s.advance(5 * time.Second)
			// Headroom 23460 - 5460 - 16000 = 2000 < speaker's 2564. Ending
			// whisper's grace (least recently used) frees 1248: enough.
			k := s.req("speaker", prio)
			if prio == config.Batch {
				s.mustAdmitted(k, false)
				if len(s.unloads) != 0 {
					t.Fatalf("batch evicted: %v", s.unloads)
				}
				return
			}
			s.settle()
			s.mustAdmitted(k, true)
			if len(s.unloads) != 0 {
				t.Fatalf("unloads = %v, want none: ending grace is enough", s.unloads)
			}
			if s.c.Busy(s.now, "whisper") || !s.c.Busy(s.now, "qwen") {
				t.Fatalf("busy: whisper %v qwen %v, want only whisper's grace ended", s.c.Busy(s.now, "whisper"), s.c.Busy(s.now, "qwen"))
			}
		})
	}
}

// Retry-After of a 503 is the estimated wait (gpusched-5lk): what the blockers
// still have to run, plus the mean job times of the requests ahead.
func TestRetryAfterEstimate(t *testing.T) {
	const qt = 10 * time.Second
	// finish runs a job on unit for d and ends it.
	finish := func(s *sim, unit string, d time.Duration) {
		id := s.run(unit)
		s.advance(d)
		s.done(id)
	}
	for _, tc := range []struct {
		name string
		run  func(s *sim) // leaves the kokoro requests queued behind a running wan
		want time.Duration
	}{
		{"no history falls back to queue_timeout", func(s *sim) {
			s.run("wan")
			s.req("kokoro", config.Interactive)
		}, qt},
		{"one blocker mid-job", func(s *sim) {
			finish(s, "wan", 100*time.Second)
			s.run("wan")
			s.advance(30 * time.Second)
			s.req("kokoro", config.Interactive) // times out 10 s later: wan at 40 s of 100
		}, 60 * time.Second},
		{"blocker past its mean waits at least 1s", func(s *sim) {
			finish(s, "wan", 100*time.Second)
			s.run("wan")
			s.advance(150 * time.Second)
			s.req("kokoro", config.Interactive)
		}, time.Second},
		{"requests ahead add their mean job time", func(s *sim) {
			finish(s, "wan", 100*time.Second)
			finish(s, "kokoro", 6*time.Second)
			s.run("wan")
			s.advance(30 * time.Second)
			s.req("kokoro", config.Interactive)
			s.req("kokoro", config.Interactive)
			s.req("kokoro", config.Interactive) // wan at 40 s: 60 s left, two ahead at 6 s
		}, 60*time.Second + 12*time.Second},
		{"capped at ten minutes", func(s *sim) {
			finish(s, "wan", time.Hour)
			s.run("wan")
			s.req("kokoro", config.Interactive)
		}, MaxRetryAfter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSim(t, testUnits(func(u *UnitConfig) {
				u.Grace, u.IdleStopAfter = 0, 0
				if u.Name == "kokoro" {
					u.QueueTimeout = qt
				}
			}))
			tc.run(s)
			var last uint64 // the request that times out last in line
			for id, u := range s.units {
				if u == "kokoro" && !s.isAdmitted(id) && id > last {
					last = id
				}
			}
			s.advance(qt)
			r := s.rejected[last]
			if r == nil || r.Status != http.StatusServiceUnavailable {
				t.Fatalf("rejection = %+v, want 503", r)
			}
			if r.RetryAfter != tc.want {
				t.Fatalf("RetryAfter = %v, want %v", r.RetryAfter, tc.want)
			}
		})
	}
}

func TestStatusWaitEstimate(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) { u.Grace = 0 }))
	id := s.run("wan")
	s.advance(100 * time.Second)
	s.done(id)
	s.run("wan")
	s.advance(25 * time.Second)
	for _, svc := range s.c.Status(s.now, s.snap()).Services {
		if svc.Name == "kokoro" && svc.WaitEstimate != 75*time.Second {
			t.Fatalf("kokoro wait estimate = %v, want 75s", svc.WaitEstimate)
		}
	}
}

// A request that cannot fit even after every unpinned unit unloads gets 507
// at once, and a queued one gets it when pinned units grow (gpusched-3is).
func TestPinnedUsageMakesNeverFit507(t *testing.T) {
	pin := func(u *UnitConfig) { u.Pin = u.Name == "whisper" }
	t.Run("at enqueue", func(t *testing.T) {
		s := newSim(t, testUnits(pin))
		s.used["whisper"] = 5000
		s.c.SetRunning(s.now, "whisper", true)
		// wan needs 23056 and total − reserve is 24052: 24052 − 5000 < 23056.
		_, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "wan"})
		if rej == nil || rej.Status != http.StatusInsufficientStorage {
			t.Fatalf("rejection = %+v, want 507", rej)
		}
		// Without the pinned usage it waits normally.
		s.used["whisper"] = 0
		if _, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "wan"}); rej != nil {
			t.Fatalf("rejection = %+v, want queued", rej)
		}
	})
	t.Run("pinned unit's own request is not counted against itself", func(t *testing.T) {
		s := newSim(t, testUnits(pin))
		s.used["whisper"] = 5460
		if _, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "whisper"}); rej != nil {
			t.Fatalf("rejection = %+v, want queued", rej)
		}
	})
	t.Run("queued request when usage grows", func(t *testing.T) {
		s := newSim(t, testUnits(pin))
		s.run("kokoro") // busy: wan has to wait
		wan := s.req("wan", config.Interactive)
		s.mustAdmitted(wan, false)
		if s.rejected[wan] != nil {
			t.Fatal("rejected too early")
		}
		s.used["whisper"] = 5000
		s.eval()
		// Not at once: the condition must hold for NeverFitsHold
		// (gpusched-3rl).
		if w := s.c.NextWake(s.now); !w.Equal(s.now.Add(NeverFitsHold)) {
			t.Fatalf("NextWake = %s, want +%s", w.Sub(s.now), NeverFitsHold)
		}
		s.advance(NeverFitsHold - time.Second)
		if s.rejected[wan] != nil {
			t.Fatal("rejected before NeverFitsHold")
		}
		s.advance(time.Second)
		if r := s.rejected[wan]; r == nil || r.Status != http.StatusInsufficientStorage {
			t.Fatalf("rejection = %+v, want 507", r)
		}
		if len(s.c.queue) != 0 {
			t.Fatalf("queue = %d, want empty", len(s.c.queue))
		}
	})
}

// A pinned unit's VRAM can never be freed, so "the whole GPU" a peak above
// the capacity waits for is the capacity less what pinned units hold. On
// mlbox, comfyui (learned 23056, above the capacity) otherwise waited forever
// next to the pinned ollama unit's 444 MiB (gpusched-3rl).
func TestPeakAboveCapacityLessPinnedWaitsForWholeGPU(t *testing.T) {
	units := append(testUnits(nil), UnitConfig{Name: "ollama", VRAMMiB: 600, Pin: true, QueueTimeout: time.Minute})
	s := newSim(t, units)
	s.used["ollama"] = 444
	s.c.SetRunning(s.now, "ollama", true)
	s.c.SetLearnedPeak("wan", 23500) // above the capacity of 23460
	s.load("kokoro")
	s.advance(2 * time.Minute)
	if p := s.c.peak(s.c.units["wan"], s.snap()); p != capaMiB-444 {
		t.Fatalf("peak(wan) = %d, want %d", p, capaMiB-444)
	}
	// Without the pinned part, wan would need room+evictions it can never get.
	wan := s.req("wan", config.Batch)
	if !slices.Equal(s.unloads, []string{"kokoro"}) {
		t.Fatalf("unloads = %v, want [kokoro]", s.unloads)
	}
	s.settle()
	s.mustAdmitted(wan, true)
}

// gpusched-3rl: evicting an Ollama model must not 507 the request it makes
// room for. /api/ps stops listing the model before its runner frees the
// memory, and for about a second that memory is attributed to the pinned
// ollama service unit.
func TestEvictedModelMemoryOnPinnedUnitIsNotNeverFits(t *testing.T) {
	setup := func(t *testing.T) (*sim, uint64) {
		units := append(testUnits(nil),
			UnitConfig{Name: "ollama", VRAMMiB: 600, Pin: true, QueueTimeout: 120 * time.Second, Grace: 10 * time.Second},
			UnitConfig{Name: "qwen3", VRAMMiB: 14400, QueueTimeout: 120 * time.Second, Grace: 10 * time.Second})
		s := newSim(t, units)
		s.used["ollama"] = 450 // the server's own overhead
		s.c.SetRunning(s.now, "ollama", true)
		s.load("qwen3")
		s.advance(15 * time.Second) // past qwen3's grace
		ace := s.req("ace", config.Batch)
		if !slices.Equal(s.unloads, []string{"qwen3"}) {
			t.Fatalf("unloads = %v, want [qwen3]", s.unloads)
		}
		// The unload ends: qwen3 is gone from /api/ps, but its runner still
		// holds the memory, now attributed to the ollama unit.
		s.used["ollama"] = 450 + specs["qwen3"].held
		s.unloaded("qwen3", nil)
		return s, ace
	}
	check := func(t *testing.T, s *sim, ace uint64) {
		t.Helper()
		if r := s.rejected[ace]; r != nil {
			t.Fatalf("ace rejected: %+v", r)
		}
		s.mustAdmitted(ace, false) // it waits for the memory
		s.used["ollama"] = 450     // the runner exits
		s.eval()
		s.settle()
		s.mustAdmitted(ace, true)
		if r := s.rejected[ace]; r != nil {
			t.Fatalf("ace rejected: %+v", r)
		}
	}
	t.Run("pinned unit capped at its peak", func(t *testing.T) {
		s, ace := setup(t)
		s.advance(time.Second)
		check(t, s, ace)
	})
	t.Run("hold when the pinned unit's learned peak is inflated", func(t *testing.T) {
		s, ace := setup(t)
		s.c.SetLearnedPeak("ollama", 450+specs["qwen3"].held) // cap does not help
		s.eval()
		s.advance(NeverFitsHold - time.Second)
		check(t, s, ace)
	})
	t.Run("still 507 at enqueue when pinned peak itself is too big", func(t *testing.T) {
		s, _ := setup(t)
		s.used["ollama"] = 450
		s.eval()
		s.c.SetLearnedPeak("ollama", 6000)
		s.used["ollama"] = 6000
		_, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "wan"})
		if rej == nil || rej.Status != http.StatusInsufficientStorage {
			t.Fatalf("rejection = %+v, want 507", rej)
		}
	})
	t.Run("no 507 while an unload is in progress", func(t *testing.T) {
		pin := func(u *UnitConfig) { u.Pin = u.Name == "whisper" }
		s := newSim(t, testUnits(pin))
		s.c.SetRunning(s.now, "whisper", true) // pinned, holding nothing yet
		s.load("kokoro")
		s.advance(2 * time.Minute)
		wan := s.req("wan", config.Interactive)
		if !s.pendingU["kokoro"] {
			t.Fatalf("unloads = %v, want kokoro evicted for wan", s.unloads)
		}
		// While kokoro unloads, the pinned whisper grows so that wan can
		// never fit.
		s.used["whisper"] = 5000
		s.advance(2 * NeverFitsHold)
		if s.rejected[wan] != nil {
			t.Fatal("rejected while an unload is in progress")
		}
		s.unloaded("kokoro", nil)
		s.advance(NeverFitsHold)
		if r := s.rejected[wan]; r == nil || r.Status != http.StatusInsufficientStorage {
			t.Fatalf("rejection = %+v, want 507", r)
		}
	})
}

// park unloads a loaded unit by hand with an http action that leaves it
// running with held MiB (ComfyUI's /free leaves its CUDA context).
func (s *sim) park(unit string, held int) {
	s.t.Helper()
	if err := s.c.Unload(s.now, unit, s.snap()); err != nil {
		s.t.Fatal(err)
	}
	s.eval()
	if !s.pendingU[unit] {
		s.t.Fatalf("%s: no unload decided", unit)
	}
	delete(s.pendingU, unit)
	s.used[unit] = held
	s.c.UnloadDone(s.now, unit, nil)
	s.c.SetParked(unit, true)
	s.eval()
}

func unitStatus(s *sim, unit string) ServiceStatus {
	for _, st := range s.c.Status(s.now, s.snap()).Services {
		if st.Name == unit {
			return st
		}
	}
	return ServiceStatus{}
}

// gpusched-v4a: a unit freed by an http unload action whose process still
// runs is parked: not loaded for admission, its residual VRAM counted as its
// own, light requests passed through, and stopped after idle_stop_after from
// its last use.
func TestParkedUnitIdleStops(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("wan")
	s.advance(5 * time.Minute)
	s.park("wan", 526)
	st := unitStatus(s, "wan")
	if st.State != "parked" || st.UsedMiB != 526 || st.ReservedMiB != 526 {
		t.Fatalf("status = %+v", st)
	}
	if h, want := s.c.headroom(s.now, s.snap()), capaMiB-526; h != want {
		t.Fatalf("headroom %d, want %d", h, want)
	}
	if p := s.c.Phase("wan"); p != Stopped {
		t.Fatalf("phase %s", p)
	}

	// A status poll passes through; it neither starts the unit nor resets its
	// idle clock.
	poll := s.lightReq("wan")
	s.mustAdmitted(poll, true)
	if !s.light[poll] || len(s.starts) != 1 {
		t.Fatalf("light %v, starts %v", s.light[poll], s.starts)
	}

	if next := s.c.NextWake(s.now); !next.Equal(t0.Add(30 * time.Minute)) {
		t.Fatalf("NextWake = %v, want 30m (last use + idle_stop_after)", next.Sub(t0))
	}
	s.advance(24*time.Minute + 59*time.Second)
	if len(s.unloads) != 1 {
		t.Fatalf("early idle stop: %v", s.unloads)
	}
	s.advance(time.Second)
	if !slices.Equal(s.unloads, []string{"wan", "wan"}) {
		t.Fatalf("unloads = %v", s.unloads)
	}
	// The stop fails: still parked, retried after EvictRetryAfter.
	s.unloaded("wan", errors.New("stop failed"))
	if st := unitStatus(s, "wan"); st.State != "parked" {
		t.Fatalf("after failed stop: %+v", st)
	}
	s.advance(EvictRetryAfter)
	if len(s.unloads) != 3 {
		t.Fatalf("not retried: %v", s.unloads)
	}
	s.unloaded("wan", nil)
	if st := unitStatus(s, "wan"); st.State != "stopped" || st.UsedMiB != 0 {
		t.Fatalf("after stop: %+v", st)
	}
	s.advance(time.Hour)
	if len(s.unloads) != 3 {
		t.Fatalf("stopped unit unloaded again: %v", s.unloads)
	}
}

func TestParkedUnitManualUnloadAndStart(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("wan")
	s.advance(2 * time.Minute)
	s.park("wan", 526)
	// A manual unload runs the remaining actions.
	if err := s.c.Unload(s.now, "wan", s.snap()); err != nil {
		t.Fatal(err)
	}
	s.eval()
	if !slices.Equal(s.unloads, []string{"wan", "wan"}) {
		t.Fatalf("unloads = %v", s.unloads)
	}
	s.unloaded("wan", nil)
	if err := s.c.Unload(s.now, "wan", s.snap()); err != nil || len(s.unloads) != 2 {
		t.Fatalf("unload of stopped unit: %v %v", err, s.unloads)
	}

	// A job for a parked unit starts it (the start is cheap: it runs) and
	// needs its peak less what it holds.
	s.load("wan")
	s.advance(2 * time.Minute)
	s.park("wan", 526)
	id := s.req("wan", config.Batch)
	if !s.starting["wan"] {
		t.Fatal("not starting")
	}
	s.settle()
	s.mustAdmitted(id, true)
	if st := unitStatus(s, "wan"); st.State != "busy" {
		t.Fatalf("state %s", st.State)
	}
	if s.c.units["wan"].parked {
		t.Fatal("still parked after start")
	}
}

func TestParkedUnitIsEvicted(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("wan")
	s.advance(2 * time.Minute)
	s.park("wan", 526)
	s.c.AddUnit(UnitConfig{Name: "big", VRAMMiB: capaMiB - 100, QueueTimeout: time.Hour})
	id := s.req("big", config.Batch)
	if !slices.Equal(s.unloads, []string{"wan", "wan"}) {
		t.Fatalf("unloads = %v, want the parked wan evicted", s.unloads)
	}
	s.settle()
	s.mustAdmitted(id, true)
}

// gpusched-of5: a sole idle service whose peak exceeds capacity must not
// permanently deadlock when nothing else can be evicted, while still holding
// back during transient departing-model spikes (gpusched-3rl) and the periodic
// reconciliation window.
func TestNoDeadlockWhenPeakExceedsCapacityAndNothingToEvict(t *testing.T) {
	t.Run("stopped non-parked unit holds residual VRAM", func(t *testing.T) {
		// Exact numbers from 2026-12-13 (gpusched-of5):
		// total=24564, reserve=512, foreign=1357 -> capacity=22695.
		// comfyui idle with used=10066, vram_mib=23400, learned=15364.
		// Another stopped (non-parked) unit holds 25 MiB -> headroom=12604,
		// need=22695-10066=12629 > 12604. Waits UnfreeableHold then admits.
		units := []UnitConfig{
			{Name: "comfyui", VRAMMiB: 23400, QueueTimeout: 0, Grace: time.Minute},
			{Name: "stray", VRAMMiB: 2000, QueueTimeout: 0, Grace: 10 * time.Second},
		}
		c := NewCore(reserveMiB, units)
		c.SetRunning(t0, "comfyui", true)
		c.SetLearnedPeak("comfyui", 15364)
		snap := VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: 1357, UsedMiB: map[string]int{"comfyui": 10066, "stray": 25}}

		id, rej := c.Enqueue(t0, snap, Request{Service: "comfyui", Priority: config.Batch})
		if rej != nil {
			t.Fatalf("enqueue: %v", rej)
		}
		if ds := c.Evaluate(t0, snap); len(ds) != 0 {
			t.Fatalf("at t0: decisions = %+v, want hold", ds)
		}
		if wake := c.NextWake(t0); !wake.Equal(t0.Add(UnfreeableHold)) {
			t.Fatalf("NextWake = %v, want +%v", wake.Sub(t0), UnfreeableHold)
		}
		if ds := c.Evaluate(t0.Add(UnfreeableHold-time.Second), snap); len(ds) != 0 {
			t.Fatalf("before hold expired: decisions = %+v, want none", ds)
		}
		ds := c.Evaluate(t0.Add(UnfreeableHold), snap)
		if len(ds) != 1 || ds[0].Kind != DecideAdmit || ds[0].ID != id {
			t.Fatalf("after UnfreeableHold: decisions = %+v, want admit %d", ds, id)
		}
	})

	t.Run("externally started stopped unit waits for reconcile window", func(t *testing.T) {
		// An externally started non-pinned service allocates 18 GiB while Core
		// still sees it Stopped until the 5s reconcile tick. comfyui must NOT
		// be admitted into 5.4 GiB before reconcile marks it Loaded and evicts it.
		units := []UnitConfig{
			{Name: "comfyui", VRAMMiB: 23400, QueueTimeout: 0, Grace: time.Minute},
			{Name: "acestep", VRAMMiB: 18800, QueueTimeout: 0, Grace: 0},
		}
		c := NewCore(reserveMiB, units)
		snap := VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: foreignMiB, UsedMiB: map[string]int{"acestep": 18000}}

		id, rej := c.Enqueue(t0, snap, Request{Service: "comfyui", Priority: config.Batch})
		if rej != nil {
			t.Fatalf("enqueue: %v", rej)
		}
		if ds := c.Evaluate(t0, snap); len(ds) != 0 {
			t.Fatalf("at t0: decisions = %+v, want wait for reconcile", ds)
		}
		// At 5s (< UnfreeableHold), reconcile discovers acestep is running.
		tReconcile := t0.Add(5 * time.Second)
		if ds := c.Evaluate(tReconcile, snap); len(ds) != 0 {
			t.Fatalf("at 5s before reconcile: decisions = %+v, want wait", ds)
		}
		c.SetRunning(tReconcile, "acestep", true)
		ds := c.Evaluate(tReconcile, snap)
		if len(ds) != 1 || ds[0].Kind != DecideUnload || ds[0].Unit != "acestep" {
			t.Fatalf("after reconcile: decisions = %+v, want unload acestep", ds)
		}
		snap.UsedMiB["acestep"] = 0
		c.UnloadDone(tReconcile, "acestep", nil)
		ds = c.Evaluate(tReconcile, snap)
		if len(ds) != 1 || ds[0].Kind != DecideStart || ds[0].Unit != "comfyui" {
			t.Fatalf("after unload: decisions = %+v, want start comfyui", ds)
		}
		_ = id
	})

	t.Run("unfreeable growth restarts hold", func(t *testing.T) {
		// Head is already holding on 25 MiB residual when another small
		// residual (200 MiB, within MaxUnfreeableDiscount) appears at t0+5s.
		// The hold must restart from t0+5s.
		units := []UnitConfig{
			{Name: "comfyui", VRAMMiB: 23400, QueueTimeout: 0, Grace: time.Minute},
			{Name: "stray", VRAMMiB: 2000, QueueTimeout: 0, Grace: 0},
			{Name: "other", VRAMMiB: 2000, QueueTimeout: 0, Grace: 0},
		}
		c := NewCore(reserveMiB, units)
		c.SetRunning(t0, "comfyui", true)
		snap := VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: 1357, UsedMiB: map[string]int{"comfyui": 10066, "stray": 25}}

		id, rej := c.Enqueue(t0, snap, Request{Service: "comfyui", Priority: config.Batch})
		if rej != nil {
			t.Fatalf("enqueue: %v", rej)
		}
		if ds := c.Evaluate(t0, snap); len(ds) != 0 {
			t.Fatalf("at t0: decisions = %+v, want hold", ds)
		}
		tGrow := t0.Add(5 * time.Second)
		snap.UsedMiB["other"] = 200
		if ds := c.Evaluate(tGrow, snap); len(ds) != 0 {
			t.Fatalf("at tGrow: decisions = %+v, want restarted hold", ds)
		}
		if wake := c.NextWake(tGrow); !wake.Equal(tGrow.Add(UnfreeableHold)) {
			t.Fatalf("NextWake = %v, want +%v from tGrow", wake.Sub(tGrow), UnfreeableHold)
		}
		if ds := c.Evaluate(t0.Add(UnfreeableHold), snap); len(ds) != 0 {
			t.Fatalf("at original hold expiry: decisions = %+v, want still holding", ds)
		}
		ds := c.Evaluate(tGrow.Add(UnfreeableHold), snap)
		if len(ds) != 1 || ds[0].Kind != DecideAdmit || ds[0].ID != id {
			t.Fatalf("after restarted hold: decisions = %+v, want admit %d", ds, id)
		}
	})

	t.Run("large unfreeable memory never discounted past hold", func(t *testing.T) {
		// Unfreeable allocations above MaxUnfreeableDiscount (1024 MiB) are
		// real occupied VRAM, not residual drift: they must still block even
		// well past UnfreeableHold (e.g. a slow departing Ollama model or an
		// externally started container that missed a reconcile tick).
		t.Run("slow departing ollama model 14322 MiB", func(t *testing.T) {
			units := []UnitConfig{
				{Name: "ollama/dyn:latest", VRAMMiB: 0, QueueTimeout: 0, Grace: 10 * time.Second},
				{Name: "ollama", VRAMMiB: 600, Pin: true, QueueTimeout: 0, Grace: 10 * time.Second},
			}
			c := NewCore(reserveMiB, units)
			c.SetRunning(t0, "ollama", true)
			c.SetLearnedPeak("ollama/dyn:latest", 19000)
			snap := VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: foreignMiB, UsedMiB: map[string]int{"ollama": 450 + 13872}}

			if _, rej := c.Enqueue(t0, snap, Request{Service: "ollama/dyn:latest", Priority: config.Batch}); rej != nil {
				t.Fatalf("enqueue: %v", rej)
			}
			for _, dt := range []time.Duration{0, UnfreeableHold, 10 * time.Second, time.Minute} {
				if ds := c.Evaluate(t0.Add(dt), snap); len(ds) != 0 {
					t.Fatalf("at +%v: decisions = %+v, want still blocked", dt, ds)
				}
			}
		})

		t.Run("externally started stopped container 18000 MiB", func(t *testing.T) {
			units := []UnitConfig{
				{Name: "comfyui", VRAMMiB: 23400, QueueTimeout: 0, Grace: time.Minute},
				{Name: "acestep", VRAMMiB: 18800, QueueTimeout: 0, Grace: 0},
			}
			c := NewCore(reserveMiB, units)
			snap := VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: foreignMiB, UsedMiB: map[string]int{"acestep": 18000}}

			if _, rej := c.Enqueue(t0, snap, Request{Service: "comfyui", Priority: config.Batch}); rej != nil {
				t.Fatalf("enqueue: %v", rej)
			}
			for _, dt := range []time.Duration{0, UnfreeableHold, 10 * time.Second, time.Minute} {
				if ds := c.Evaluate(t0.Add(dt), snap); len(ds) != 0 {
					t.Fatalf("at +%v: decisions = %+v, want still blocked", dt, ds)
				}
			}
		})
	})

	t.Run("permanent pinned excess above vram_mib evicts idle then admits", func(t *testing.T) {
		for _, pinnedMiB := range []int{625, 660} {
			t.Run(fmt.Sprintf("ollama_%d_mib", pinnedMiB), func(t *testing.T) {
				// ollama pinned (vram_mib=600) permanently holds 625 or 660 MiB
				// (660 even exceeds total - reserve - comfyui.vram_mib = 652).
				// Idle kokoro must be evicted first, then comfyui admits.
				units := []UnitConfig{
					{Name: "comfyui", VRAMMiB: 23400, QueueTimeout: 0, Grace: time.Minute},
					{Name: "ollama", VRAMMiB: 600, Pin: true, QueueTimeout: 0, Grace: 10 * time.Second},
					{Name: "kokoro", VRAMMiB: 1258, QueueTimeout: 0, Grace: 0},
				}
				c := NewCore(reserveMiB, units)
				c.SetRunning(t0, "comfyui", true)
				c.SetRunning(t0, "ollama", true)
				c.SetRunning(t0, "kokoro", true)
				snap := VRAMSnapshot{
					TotalMiB:   totalMiB,
					ForeignMiB: 1357,
					UsedMiB:    map[string]int{"comfyui": 10066, "ollama": pinnedMiB, "kokoro": 100},
				}

				id, rej := c.Enqueue(t0, snap, Request{Service: "comfyui", Priority: config.Batch})
				if rej != nil {
					t.Fatalf("enqueue: %v", rej)
				}
				if ds := c.Evaluate(t0, snap); len(ds) != 0 {
					t.Fatalf("at t0: decisions = %+v, want hold", ds)
				}
				if ds := c.Evaluate(t0.Add(UnfreeableHold-time.Second), snap); len(ds) != 0 {
					t.Fatalf("before hold: decisions = %+v, want none", ds)
				}
				// Hold expires: must evict idle kokoro first.
				t1 := t0.Add(UnfreeableHold)
				ds := c.Evaluate(t1, snap)
				if len(ds) != 1 || ds[0].Kind != DecideUnload || ds[0].Unit != "kokoro" {
					t.Fatalf("at t1: decisions = %+v, want unload kokoro", ds)
				}
				snap.UsedMiB["kokoro"] = 0
				c.UnloadDone(t1, "kokoro", nil)
				if ds := c.Evaluate(t1, snap); len(ds) != 0 {
					t.Fatalf("right after unload: decisions = %+v, want fresh hold", ds)
				}
				t2 := t1.Add(UnfreeableHold)
				ds = c.Evaluate(t2, snap)
				if len(ds) != 1 || ds[0].Kind != DecideAdmit || ds[0].ID != id {
					t.Fatalf("after post-unload hold: decisions = %+v, want admit %d", ds, id)
				}
			})
		}
	})

	t.Run("loaded unit exceeds capacity after foreign grew", func(t *testing.T) {
		// comfyui already holds 22720 MiB while foreign grew to 1357
		// (capacity=22695, headroom=-25, need=0). Must still wait for busy
		// units, evict idle units, and admit once sole consumer.
		units := []UnitConfig{
			{Name: "comfyui", VRAMMiB: 23400, QueueTimeout: 0, Grace: time.Minute},
			{Name: "kokoro", VRAMMiB: 1258, QueueTimeout: 0, Grace: 10 * time.Second},
		}
		c := NewCore(reserveMiB, units)
		c.SetRunning(t0, "comfyui", true)
		c.SetRunning(t0, "kokoro", true)
		// 1. With busy kokoro: must NOT admit comfyui yet.
		snap := VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: 1357, UsedMiB: map[string]int{"comfyui": 22720, "kokoro": 100}}
		c.SetBusy(t0, "kokoro", true)
		id, rej := c.Enqueue(t0, snap, Request{Service: "comfyui", Priority: config.Batch})
		if rej != nil {
			t.Fatalf("enqueue: %v", rej)
		}
		if ds := c.Evaluate(t0, snap); len(ds) != 0 {
			t.Fatalf("while kokoro busy: decisions = %+v, want none", ds)
		}
		// 2. Once kokoro is idle past grace: must evict kokoro.
		c.SetBusy(t0, "kokoro", false)
		t1 := t0.Add(time.Minute)
		ds := c.Evaluate(t1, snap)
		if len(ds) != 1 || ds[0].Kind != DecideUnload || ds[0].Unit != "kokoro" {
			t.Fatalf("with idle kokoro: decisions = %+v, want unload kokoro", ds)
		}
		// 3. After kokoro unloads: comfyui is sole unit and must be admitted.
		snap.UsedMiB["kokoro"] = 0
		c.UnloadDone(t1, "kokoro", nil)
		ds = c.Evaluate(t1, snap)
		if len(ds) != 1 || ds[0].Kind != DecideAdmit || ds[0].ID != id {
			t.Fatalf("as sole unit: decisions = %+v, want admit %d", ds, id)
		}
	})

	t.Run("departing model on pinned unit blocks all unit shapes", func(t *testing.T) {
		// Regression guard for gpusched-3rl: when pinned ollama (vram_mib=600)
		// transiently holds a departing model's memory (~1-4s < UnfreeableHold),
		// every unit shape must wait until ollama frees the memory.
		cases := []struct {
			name        string
			unit        UnitConfig
			learned     int
			loadedUsed  int
			foreign     int
			ollamaSpike int
		}{
			{
				name:        "configured large unit",
				unit:        UnitConfig{Name: "wan", VRAMMiB: 23056, Grace: time.Minute},
				foreign:     foreignMiB,
				ollamaSpike: 450 + 13872,
			},
			{
				name:        "dynamic ollama model vram_mib 0 learned 19000",
				unit:        UnitConfig{Name: "ollama/dyn:latest", VRAMMiB: 0, Grace: 10 * time.Second},
				learned:     19000,
				foreign:     foreignMiB,
				ollamaSpike: 450 + 13872,
			},
			{
				name:        "whisper learned exceeds vram_mib stopped",
				unit:        UnitConfig{Name: "whisper", VRAMMiB: 6000, Grace: 10 * time.Second},
				learned:     13811,
				foreign:     foreignMiB,
				ollamaSpike: 450 + 13872,
			},
			{
				name:        "whisper learned exceeds vram_mib loaded",
				unit:        UnitConfig{Name: "whisper", VRAMMiB: 6000, Grace: 10 * time.Second},
				learned:     13811,
				loadedUsed:  9500,
				foreign:     foreignMiB,
				ollamaSpike: 450 + 13872,
			},
			{
				name:        "unknown peak unit vram_mib 0 learned 0",
				unit:        UnitConfig{Name: "unknown", VRAMMiB: 0, Grace: 10 * time.Second},
				foreign:     foreignMiB,
				ollamaSpike: 450 + 13872,
			},
			{
				name:        "acestep with foreign and 4GB departing model",
				unit:        UnitConfig{Name: "acestep", VRAMMiB: 18800, Grace: time.Minute},
				foreign:     1357,
				ollamaSpike: 4450,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				units := []UnitConfig{
					tc.unit,
					{Name: "ollama", VRAMMiB: 600, Pin: true, Grace: 10 * time.Second},
				}
				c := NewCore(reserveMiB, units)
				c.SetRunning(t0, "ollama", true)
				if tc.learned > 0 {
					c.SetLearnedPeak(tc.unit.Name, tc.learned)
				}
				usedMap := map[string]int{"ollama": tc.ollamaSpike}
				if tc.loadedUsed > 0 {
					c.SetRunning(t0, tc.unit.Name, true)
					usedMap[tc.unit.Name] = tc.loadedUsed
				}
				snap := VRAMSnapshot{TotalMiB: totalMiB, ForeignMiB: tc.foreign, UsedMiB: usedMap}

				id, rej := c.Enqueue(t0, snap, Request{Service: tc.unit.Name, Priority: config.Batch})
				if rej != nil {
					t.Fatalf("enqueue: %v", rej)
				}
				for _, dt := range []time.Duration{0, time.Second, 4 * time.Second} {
					if ds := c.Evaluate(t0.Add(dt), snap); len(ds) != 0 {
						t.Fatalf("at +%v while departing model holds %d MiB: decisions = %+v, want wait", dt, tc.ollamaSpike, ds)
					}
				}
				// Runner exits: ollama drops back to 450 MiB, unit admits/starts cleanly.
				snap.UsedMiB["ollama"] = 450
				ds := c.Evaluate(t0.Add(4*time.Second), snap)
				wantKind := DecideStart
				if tc.loadedUsed > 0 {
					wantKind = DecideAdmit
				}
				if len(ds) != 1 || ds[0].Kind != wantKind {
					t.Fatalf("after runner exit: decisions = %+v, want %s", ds, wantKind)
				}
				_ = id
			})
		}
	})
}

// gpusched-2st: an Ollama runner can hold more VRAM in NVML than /api/ps
// reports as size_vram (e.g. qwen3-vl:8b: 11592 MiB total, 9738 size_vram,
// 1854 MiB remainder on the pinned ollama service unit). Evicting the idle
// model unit(s) releases that runner overhead on the pinned parent too, so a
// batch request whose peak only fits once both the model (plus its runner
// overhead) and another idle service unload must evict them immediately rather
// than queueing until 503.
func TestBatchEvictsIdleOllamaModelWithRunnerOverhead(t *testing.T) {
	t.Run("exact incident numbers", func(t *testing.T) {
		units := []UnitConfig{
			{Name: "ollama", VRAMMiB: 600, Pin: true, QueueTimeout: 120 * time.Second, Grace: 10 * time.Second},
			{Name: "ollama/qwen3-vl:8b", VRAMMiB: 9900, QueueTimeout: 120 * time.Second, Grace: 10 * time.Second},
			{Name: "chatterbox", VRAMMiB: 5600, QueueTimeout: 120 * time.Second, Grace: 10 * time.Second},
			{Name: "comfyui", VRAMMiB: 23400, QueueTimeout: 120 * time.Second, Grace: time.Minute},
		}
		c := NewCore(reserveMiB, units)
		c.SetRunning(t0, "ollama", true)
		c.SetRunning(t0, "ollama/qwen3-vl:8b", true)
		c.SetLearnedPeak("ollama/qwen3-vl:8b", 9738)
		c.SetRunning(t0, "chatterbox", true)

		// total=24564, reserve=512, foreign=489 -> capacity=23563.
		// capPeak(comfyui) = 23563 - min(1854, 600) = 22963.
		// ollama runner holds 11592 total: 9738 on model unit + 1854 on pinned ollama.
		snap := VRAMSnapshot{
			TotalMiB:   totalMiB,
			ForeignMiB: 489,
			UsedMiB: map[string]int{
				"ollama":             1854,
				"ollama/qwen3-vl:8b": 9738,
				"chatterbox":         5096,
			},
		}
		t1 := t0.Add(time.Minute) // past grace for all units
		id, rej := c.Enqueue(t1, snap, Request{Service: "comfyui", Priority: config.Batch})
		if rej != nil {
			t.Fatalf("enqueue comfyui: %v", rej)
		}
		ds := c.Evaluate(t1, snap)
		var evicted []string
		for _, d := range ds {
			if d.Kind == DecideUnload {
				evicted = append(evicted, d.Unit)
			}
		}
		slices.Sort(evicted)
		if !slices.Equal(evicted, []string{"chatterbox", "ollama/qwen3-vl:8b"}) {
			t.Fatalf("evicted = %v (decisions %+v), want [chatterbox ollama/qwen3-vl:8b]", evicted, ds)
		}
		// Unloading qwen3-vl:8b exits its runner (freeing both 9738 and ollama's 1854),
		// and stopping chatterbox frees 5096. comfyui must then start.
		snap.UsedMiB["ollama/qwen3-vl:8b"] = 0
		snap.UsedMiB["ollama"] = 0
		snap.UsedMiB["chatterbox"] = 0
		c.UnloadDone(t1, "ollama/qwen3-vl:8b", nil)
		c.UnloadDone(t1, "chatterbox", nil)
		ds = c.Evaluate(t1, snap)
		if len(ds) != 1 || ds[0].Kind != DecideStart || ds[0].Unit != "comfyui" {
			t.Fatalf("after unloads: decisions = %+v, want start comfyui", ds)
		}
		c.StartDone(t1, "comfyui", nil)
		ds = c.Evaluate(t1, snap)
		if len(ds) != 1 || ds[0].Kind != DecideAdmit || ds[0].ID != id {
			t.Fatalf("after start: decisions = %+v, want admit %d", ds, id)
		}
	})

	t.Run("does not assume parent runner frees while sibling model is busy", func(t *testing.T) {
		units := []UnitConfig{
			{Name: "ollama", VRAMMiB: 600, Pin: true, Grace: 10 * time.Second},
			{Name: "ollama/qwen3-vl:8b", VRAMMiB: 9900, Grace: 10 * time.Second},
			{Name: "ollama/mxbai", VRAMMiB: 1100, Grace: 10 * time.Second},
			{Name: "comfyui", VRAMMiB: 23400, Grace: time.Minute},
		}
		c := NewCore(reserveMiB, units)
		c.SetRunning(t0, "ollama", true)
		c.SetRunning(t0, "ollama/qwen3-vl:8b", true)
		c.SetRunning(t0, "ollama/mxbai", true)
		c.SetBusy(t0, "ollama/mxbai", true)
		snap := VRAMSnapshot{
			TotalMiB:   totalMiB,
			ForeignMiB: 489,
			UsedMiB: map[string]int{
				"ollama":             1854,
				"ollama/qwen3-vl:8b": 9738,
				"ollama/mxbai":       590,
			},
		}
		t1 := t0.Add(time.Minute)
		if _, rej := c.Enqueue(t1, snap, Request{Service: "comfyui", Priority: config.Batch}); rej != nil {
			t.Fatalf("enqueue: %v", rej)
		}
		if ds := c.Evaluate(t1, snap); len(ds) != 0 {
			t.Fatalf("while sibling ollama/mxbai is busy: decisions = %+v, want none", ds)
		}
	})

	t.Run("two idle ollama models count parent overhead only once both are picked", func(t *testing.T) {
		units := []UnitConfig{
			{Name: "ollama", VRAMMiB: 600, Pin: true, Grace: 10 * time.Second},
			{Name: "ollama/mxbai", VRAMMiB: 1100, Grace: 10 * time.Second},
			{Name: "ollama/qwen3-vl:8b", VRAMMiB: 9900, Grace: 10 * time.Second},
			{Name: "chatterbox", VRAMMiB: 5600, Grace: 10 * time.Second},
			{Name: "ace", VRAMMiB: 18000, Grace: time.Minute},
		}
		c := NewCore(reserveMiB, units)
		c.SetRunning(t0, "ollama", true)
		c.SetRunning(t0, "ollama/mxbai", true)
		c.SetRunning(t0, "ollama/qwen3-vl:8b", true)
		c.SetRunning(t0, "chatterbox", true)
		// Force LRU order: mxbai oldest, then qwen3-vl:8b, then chatterbox newest.
		c.units["ollama/mxbai"].lastUsed = t0
		c.units["ollama/qwen3-vl:8b"].lastUsed = t0.Add(time.Second)
		c.units["chatterbox"].lastUsed = t0.Add(2 * time.Second)
		// capacity=23563; headroom = 23563 - 2300 - 590 - 9738 - 5096 = 5839.
		// Evicting both ollama models plus parent 2300 reaches 5839 + 12628 = 18467 >= 18000,
		// sparing chatterbox.
		snap := VRAMSnapshot{
			TotalMiB:   totalMiB,
			ForeignMiB: 489,
			UsedMiB: map[string]int{
				"ollama":             2300,
				"ollama/mxbai":       590,
				"ollama/qwen3-vl:8b": 9738,
				"chatterbox":         5096,
			},
		}
		t1 := t0.Add(time.Minute)
		if _, rej := c.Enqueue(t1, snap, Request{Service: "ace", Priority: config.Batch}); rej != nil {
			t.Fatalf("enqueue: %v", rej)
		}
		ds := c.Evaluate(t1, snap)
		var evicted []string
		for _, d := range ds {
			if d.Kind == DecideUnload {
				evicted = append(evicted, d.Unit)
			}
		}
		slices.Sort(evicted)
		if !slices.Equal(evicted, []string{"ollama/mxbai", "ollama/qwen3-vl:8b"}) {
			t.Fatalf("evicted = %v, want both ollama models (sparing chatterbox)", evicted)
		}
	})
}
