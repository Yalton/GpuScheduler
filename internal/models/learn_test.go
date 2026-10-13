package models

import (
	"context"
	"maps"
	"testing"
	"time"

	"gpusched/internal/learn"
	"gpusched/internal/sched"
)

// learnRig is a tracker on the fake Ollama, attributed the way internal/app's
// view does it, feeding a real learn.Learner from ForLearning. The server is
// mapped to the service unit (the attribution hint), so its whole NVML
// footprint is given as the "ollama" unit's.
type learnRig struct {
	t    *testing.T
	fake *fakeOllama
	tr   *Tracker
	l    *learn.Learner
	last sched.VRAMSnapshot // last attributed snapshot (admission's view)
}

func newLearnRig(t *testing.T, loaded ...string) *learnRig {
	fake, up := newFakeOllama(t, map[string]int{"qwen3:14b": 14400, "mxbai-embed-large:latest": 1100}, loaded...)
	tr, err := New(ollamaConfig(t, up.URL).Services["ollama"], Options{})
	if err != nil {
		t.Fatal(err)
	}
	tr.Attach(unitsFunc(func(sched.UnitConfig) {}))
	r := &learnRig{t: t, fake: fake, tr: tr, l: learn.New(learn.Options{Logf: t.Logf})}
	r.poll()
	return r
}

func (r *learnRig) poll() {
	r.t.Helper()
	if _, err := r.tr.Poll(context.Background()); err != nil {
		r.t.Fatal(err)
	}
}

// sample is one NVML sample in which the Ollama server holds serverMiB.
func (r *learnRig) sample(serverMiB int) map[string]int {
	r.last = r.tr.Attribute(sched.VRAMSnapshot{TotalMiB: 24564, UsedMiB: map[string]int{"ollama": serverMiB}})
	used := maps.Clone(r.last.UsedMiB)
	r.tr.ForLearning(used)
	r.l.Observe(time.Now(), used)
	return used
}

const (
	qwen3Unit = "ollama/qwen3:14b"
	mxbaiUnit = "ollama/mxbai-embed-large"
	runner    = 450 // CUDA context per Ollama runner
)

// Ollama swaps qwen3:14b out for mxbai (OLLAMA_MAX_LOADED_MODELS=1) while the
// ollama service unit is busy too: /api/ps drops qwen3 a moment before its
// runner frees the memory, and mxbai's runner grows meanwhile. Admission
// counts that growth on the loading mxbai, but neither mxbai's nor the
// service unit's learned peak takes in qwen3's memory or a runner's context
// (gpusched-m83, gpusched-3rl).
func TestLearnedPeaksIgnoreSwappedOutModel(t *testing.T) {
	r := newLearnRig(t, "qwen3:14b")
	r.sample(14400 + runner)

	r.l.JobStarted(mxbaiUnit)
	r.l.JobStarted("ollama")
	if err := r.tr.Control("mxbai-embed-large").Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.fake.mu.Lock()
	delete(r.fake.load, "qwen3:14b")
	r.fake.load["mxbai-embed-large:latest"] = true
	r.fake.hidden["mxbai-embed-large:latest"] = true
	r.fake.mu.Unlock()
	r.poll() // qwen3 gone from /api/ps, mxbai not listed yet

	// qwen3's memory lingers while mxbai's runner loads.
	for _, server := range []int{14400 + runner, 14400 + 2*runner + 600, 14400 + 2*runner + 1100} {
		used := r.sample(server)
		if _, ok := used[mxbaiUnit]; ok {
			t.Errorf("server %d: loading mxbai learnable (%d)", server, used[mxbaiUnit])
		}
		if _, ok := used["ollama"]; ok {
			t.Errorf("server %d: service unit learnable (%d) while qwen3's memory may linger", server, used["ollama"])
		}
	}
	if got := r.last.UsedMiB[mxbaiUnit]; got != 14400+runner+1100 {
		t.Errorf("admission view: loading mxbai holds %d, want all growth since its start (%d)", got, 14400+runner+1100)
	}
	r.sample(runner + 1100) // qwen3's runner exits

	r.fake.mu.Lock()
	delete(r.fake.hidden, "mxbai-embed-large:latest")
	r.fake.mu.Unlock()
	r.poll()
	used := r.sample(runner + 1100)
	if used[mxbaiUnit] != 1100 || used["ollama"] != runner {
		t.Errorf("listed: learnable %v, want mxbai 1100 and ollama %d", used, runner)
	}

	r.l.JobEnded(mxbaiUnit)
	r.l.JobEnded("ollama")
	if p := r.l.Peak(mxbaiUnit); p != 1100 {
		t.Errorf("mxbai learned %d, want its size_vram 1100", p)
	}
	if p := r.l.Peak("ollama"); p != runner {
		t.Errorf("ollama learned %d, want the runner's %d", p, runner)
	}
}

// A busy ollama service unit (a model-less request, e.g. /api/pull) while a
// model is unloaded: the model's memory sits on the service unit until its
// runner frees it, and the service unit does not learn it.
func TestServiceUnitDoesNotLearnDepartingModel(t *testing.T) {
	r := newLearnRig(t, "qwen3:14b")
	r.sample(14400 + runner)
	r.l.JobStarted("ollama")
	r.sample(14400 + runner)

	r.fake.mu.Lock()
	delete(r.fake.load, "qwen3:14b")
	r.fake.mu.Unlock()
	r.poll()
	for _, server := range []int{14400 + runner, 14400 + runner, 9000 + runner} {
		if used := r.sample(server); used["ollama"] != 0 {
			t.Errorf("server %d: service unit learnable %d while qwen3's memory lingers", server, used["ollama"])
		}
		if got := r.last.UsedMiB["ollama"]; got != server {
			t.Errorf("admission view: service unit %d, want all %d (gpusched-3rl)", got, server)
		}
	}
	if used := r.sample(runner); used["ollama"] != runner {
		t.Errorf("freed: service unit learnable %d, want %d", used["ollama"], runner)
	}
	if used := r.sample(0); used["ollama"] != 0 {
		t.Errorf("runner gone: %d", used["ollama"])
	}
	r.l.JobEnded("ollama")
	if p := r.l.Peak("ollama"); p != runner {
		t.Errorf("ollama learned %d, want %d", p, runner)
	}
	if _, ok := r.sample(0)[qwen3Unit]; ok {
		t.Error("unlisted qwen3 learnable")
	}
}

// A departed model whose memory never seems to go (foreign growth, say) stops
// holding back the service unit after StartGrace.
func TestDepartureSettlesAfterStartGrace(t *testing.T) {
	r := newLearnRig(t, "qwen3:14b")
	r.tr.opt.StartGrace = 20 * time.Millisecond
	r.sample(14400 + runner)
	r.fake.mu.Lock()
	delete(r.fake.load, "qwen3:14b")
	r.fake.mu.Unlock()
	r.poll()
	if used := r.sample(14400 + runner); used["ollama"] != 0 {
		t.Fatalf("learnable %d right after the departure", used["ollama"])
	}
	time.Sleep(30 * time.Millisecond)
	r.sample(14400 + runner) // settles the departure
	if used := r.sample(14400 + runner); used["ollama"] != 14400+runner {
		t.Errorf("after StartGrace: learnable %d", used["ollama"])
	}
}
