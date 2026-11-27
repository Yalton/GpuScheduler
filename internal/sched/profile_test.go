package sched

import (
	"net/http"
	"testing"
	"time"

	"gpusched/internal/config"
)

// Profiles (design section 4): "wan" stands for ComfyUI, whose own peak is a
// Wan video job's, and a Qwen-Image job matches a 10000 MiB profile.
const qwenPeak = 10000

func (s *sim) profileReq(unit string, peak int) uint64 {
	s.t.Helper()
	return s.request(Request{Service: unit, Priority: config.Batch, PeakMiB: peak, Profile: "qwen"})
}

// A Qwen-Image job fits beside a loaded whisper, and a whisper request then
// fits beside the running job, with nothing evicted either way.
func TestProfileJobRunsBesideWhisper(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("whisper")
	s.advance(2 * time.Minute)

	qwen := s.profileReq("wan", qwenPeak)
	s.settle()
	s.mustAdmitted(qwen, true)
	s.used["wan"] = 13000 // ComfyUI caches what it can beyond the job's need
	s.eval()

	w := s.req("whisper", config.Interactive)
	s.settle()
	s.mustAdmitted(w, true)
	if len(s.unloads) != 0 {
		t.Fatalf("unloads = %v, want none", s.unloads)
	}
	if got := s.c.reserved(s.c.units["wan"], s.now, s.snap()); got != 13000 {
		t.Fatalf("wan reserves %d, want what it holds (13000)", got)
	}
}

// Without a profile the same job reserves ComfyUI's own peak and evicts
// whisper, as before profiles.
func TestNoProfileJobEvictsWhisper(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("whisper")
	s.advance(2 * time.Minute)
	wan := s.req("wan", config.Batch)
	s.settle()
	s.mustAdmitted(wan, true)
	if len(s.unloads) != 1 || s.unloads[0] != "whisper" {
		t.Fatalf("unloads = %v, want [whisper]", s.unloads)
	}
}

// A job without a profile queued behind a running profile job needs the
// difference up to the unit's own peak: idle whisper is evicted for it.
func TestFullJobBehindProfileJobRaisesReservation(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("whisper")
	s.advance(2 * time.Minute)
	qwen := s.profileReq("wan", qwenPeak)
	s.settle()
	s.mustAdmitted(qwen, true)
	s.used["wan"] = 9000
	s.eval()

	wan := s.req("wan", config.Interactive)
	s.settle()
	s.mustAdmitted(wan, true)
	if len(s.unloads) != 1 || s.unloads[0] != "whisper" {
		t.Fatalf("unloads = %v, want [whisper]", s.unloads)
	}
	u := s.c.units["wan"]
	if u.jobPeak != 0 {
		t.Fatalf("jobPeak = %d, want 0 (the unit's own peak)", u.jobPeak)
	}
	if got, want := s.c.reserved(u, s.now, s.snap()), specs["wan"].peak; got != want {
		t.Fatalf("wan reserves %d, want %d", got, want)
	}
}

// A second profile job beside a running one adds nothing.
func TestSecondProfileJobNeedsNothing(t *testing.T) {
	s := newSim(t, testUnits(nil))
	a := s.profileReq("wan", qwenPeak)
	s.settle()
	s.mustAdmitted(a, true)
	q := &queued{peak: qwenPeak}
	if got := s.c.need(s.c.units["wan"], q, s.now, s.snap()); got != 0 {
		t.Fatalf("need = %d, want 0", got)
	}
}

// Once the unit is idle again, a job without a profile reserves the unit's
// own peak: an old profile does not stick.
func TestProfileEndsWithBusyPeriod(t *testing.T) {
	s := newSim(t, testUnits(nil))
	qwen := s.profileReq("wan", qwenPeak)
	s.settle()
	s.done(qwen)
	s.advance(2 * time.Minute) // grace over
	s.used["wan"] = 600
	s.eval()
	q := &queued{}
	if got, want := s.c.need(s.c.units["wan"], q, s.now, s.snap()), specs["wan"].peak-600; got != want {
		t.Fatalf("need = %d, want %d", got, want)
	}
}

// A unit whose own vram_mib can never fit still serves profile jobs.
func TestProfileJobIsNot507(t *testing.T) {
	s := newSim(t, testUnits(func(u *UnitConfig) {
		if u.Name == "wan" {
			u.VRAMMiB = totalMiB
		}
	}))
	if _, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "wan", PeakMiB: qwenPeak}); rej != nil {
		t.Fatalf("profile job rejected: %v", rej)
	}
	if _, rej := s.c.Enqueue(s.now, s.snap(), Request{Service: "wan"}); rej == nil || rej.Status != http.StatusInsufficientStorage {
		t.Fatalf("full job: rejection %v, want 507", rej)
	}
}

const idlePeak = 1024

// The web UI starts ComfyUI with a GET (and its WebSocket) before any
// workflow: with profiles.idle_mib that start reserves the idle peak, so
// whisper stays, and the Qwen job sent within grace raises the job peak
// only to its profile.
func TestColdStartByLightRequestKeepsWhisper(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("whisper")
	s.advance(2 * time.Minute)

	g := s.request(Request{Service: "wan", Priority: config.Batch, Light: true, PeakMiB: idlePeak})
	s.settle()
	s.mustAdmitted(g, true)
	s.used["wan"] = 600
	s.done(g)
	ws := s.request(Request{Service: "wan", Priority: config.Batch, Upgrade: true, PeakMiB: idlePeak})
	s.mustAdmitted(ws, true)

	qwen := s.profileReq("wan", qwenPeak)
	s.settle()
	s.mustAdmitted(qwen, true)
	// A non-job POST (an image upload) while the job runs adds nothing.
	up := s.request(Request{Service: "wan", Priority: config.Batch, PeakMiB: idlePeak})
	s.mustAdmitted(up, true)
	if len(s.unloads) != 0 {
		t.Fatalf("unloads = %v, want none", s.unloads)
	}
	if u := s.c.units["wan"]; u.jobPeak != qwenPeak {
		t.Fatalf("jobPeak = %d, want %d", u.jobPeak, qwenPeak)
	}
}

// Without idle_mib, a light request that starts the unit reserves its own
// peak, as before profiles.
func TestColdStartByLightRequestWithoutIdlePeak(t *testing.T) {
	s := newSim(t, testUnits(nil))
	s.load("whisper")
	s.advance(2 * time.Minute)
	g := s.lightReq("wan")
	s.settle()
	s.mustAdmitted(g, true)
	if len(s.unloads) != 1 || s.unloads[0] != "whisper" {
		t.Fatalf("unloads = %v, want [whisper]", s.unloads)
	}
}
