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
}

func newSim(t *testing.T, units []UnitConfig) *sim {
	return &sim{
		t: t, c: NewCore(reserveMiB, units), now: t0, used: map[string]int{}, foreign: foreignMiB,
		units: map[uint64]string{}, running: map[uint64]bool{}, rejected: map[uint64]*Rejection{},
		starting: map[string]bool{}, pendingU: map[string]bool{},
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
func (s *sim) eval() {
	s.t.Helper()
	busy := map[string]bool{}
	for n, u := range s.c.units {
		busy[n] = u.busy(s.now) || u.phase == Starting
	}
	for _, d := range s.c.Evaluate(s.now, s.snap()) {
		switch d.Kind {
		case DecideAdmit:
			s.admitted = append(s.admitted, d.ID)
			s.running[d.ID] = true
			s.used[d.Unit] = specs[d.Unit].peak // the job allocates its peak
		case DecideReject:
			s.rejected[d.ID] = d.Rejection
		case DecideStart:
			s.starting[d.Unit] = true
			s.starts = append(s.starts, d.Unit)
		case DecideUnload:
			if busy[d.Unit] {
				s.t.Fatalf("%s: unloaded busy unit %s", s.now.Sub(t0), d.Unit)
			}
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

func (s *sim) req(unit string, prio config.Priority) uint64 {
	s.t.Helper()
	id, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: unit, Priority: prio})
	if rej != nil {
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
			request: "wan"},
		{name: "unit in grace is not evicted", loaded: []loaded{{"kokoro", false}, {"whisper", false}}, graceLeft: true,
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
			id := s.req(tc.request, config.Interactive)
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
			s.done(k) // the first kokoro job ends; the rest queue behind wan
		}
	}
	for _, id := range stream {
		s.mustAdmitted(id, false)
	}
	// 100 s after kokoro's last job its grace is over; wan evicts it and runs.
	s.advance(time.Minute)
	if !slices.Equal(s.unloads, []string{"kokoro"}) {
		t.Fatalf("unloads = %v, want [kokoro]", s.unloads)
	}
	s.settle()
	s.mustAdmitted(wan, true)
	for _, id := range stream {
		s.mustAdmitted(id, false) // wan is busy: kokoro does not fit beside it
	}
	s.done(wan)
	s.advance(time.Minute) // wan's grace ends; kokoro head evicts wan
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

	// Whisper finishes; kokoro and speaker keep running. Ace runs as soon as
	// whisper's grace ends, without waiting for the backfilled jobs.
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
// test if a busy or starting unit is ever unloaded or the headroom goes
// negative.
func TestNothingBusyIsEvicted(t *testing.T) {
	names := []string{"a1111", "ace", "kokoro", "speaker", "wan", "whisper"}
	for seed := int64(1); seed <= 200; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			s := newSim(t, testUnits(func(u *UnitConfig) {
				u.Grace = time.Duration(r.Intn(3)) * 30 * time.Second
				u.IdleStopAfter = time.Duration(r.Intn(3)) * 5 * time.Minute
				u.Pin = r.Intn(8) == 0
			}))
			for step := 0; step < 300; step++ {
				switch r.Intn(7) {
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
