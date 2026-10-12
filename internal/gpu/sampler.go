package gpu

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"
)

// FastHz is the sample rate while any job runs (docs/design.md section 6).
const FastHz = 4

// Sample is one successful reading of the device.
type Sample struct {
	Time      time.Time
	Memory    Memory
	Processes []Process
}

// Sampler polls a GPU at slowHz, and at FastHz while SetFast(true) is in
// effect. It keeps the latest successful sample and, per PID, the highest
// VRAM seen since the last ResetPeaks (for footprint learning).
//
// Create it with NewSampler, optionally set OnSample, then call Run. All other
// methods are safe to call concurrently with Run.
type Sampler struct {
	gpu        GPU
	slow, fast time.Duration
	now        func() time.Time

	// OnSample, if set before Run, is called after each successful sample,
	// on the sampling goroutine. It must not block for long.
	OnSample func(Sample)

	kick chan struct{}

	mu      sync.Mutex
	isFast  bool
	latest  Sample
	ok      bool
	lastErr error
	peaks   map[int]int
}

// NewSampler returns a Sampler for g. sampleHz is config gpu.sample_hz; zero or
// less means config.DefaultSampleHz (2). A sampleHz above FastHz is used for
// both rates.
func NewSampler(g GPU, sampleHz float64) *Sampler {
	if sampleHz <= 0 {
		sampleHz = 2
	}
	slow := hzToInterval(sampleHz)
	fast := min(slow, hzToInterval(FastHz))
	return &Sampler{
		gpu:   g,
		slow:  slow,
		fast:  fast,
		now:   time.Now,
		kick:  make(chan struct{}, 1),
		peaks: map[int]int{},
	}
}

func hzToInterval(hz float64) time.Duration {
	return time.Duration(float64(time.Second) / hz)
}

// SetFast switches between the fast rate (a job is running) and the slow one.
// Switching takes effect at once: Run samples immediately and then continues
// at the new rate.
func (s *Sampler) SetFast(on bool) {
	s.mu.Lock()
	changed := s.isFast != on
	s.isFast = on
	s.mu.Unlock()
	if changed {
		select {
		case s.kick <- struct{}{}:
		default:
		}
	}
}

// Interval is the current time between samples.
func (s *Sampler) Interval() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isFast {
		return s.fast
	}
	return s.slow
}

// Run samples once at once and then at the current interval until ctx ends.
func (s *Sampler) Run(ctx context.Context) {
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-s.kick:
			if !t.Stop() {
				select {
				case <-t.C:
				default:
				}
			}
		}
		if smp, err := s.SampleNow(); err == nil && s.OnSample != nil {
			s.OnSample(smp)
		}
		t.Reset(s.Interval())
	}
}

// SampleNow reads the GPU once and updates Latest, LastErr and the peaks.
func (s *Sampler) SampleNow() (Sample, error) {
	mem, err := s.gpu.Memory()
	var procs []Process
	if err == nil {
		procs, err = s.gpu.Processes()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastErr = err
	if err != nil {
		return Sample{}, err
	}
	smp := Sample{Time: s.now(), Memory: mem, Processes: procs}
	s.latest, s.ok = smp, true
	for _, p := range procs {
		if old, seen := s.peaks[p.PID]; !seen || p.UsedMiB > old {
			s.peaks[p.PID] = p.UsedMiB
		}
	}
	return cloneSample(smp), nil
}

// Latest returns the most recent successful sample, and false if there has
// been none yet.
func (s *Sampler) Latest() (Sample, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneSample(s.latest), s.ok
}

// LastErr is the error from the most recent sample, or nil if it succeeded.
func (s *Sampler) LastErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastErr
}

// Peaks returns, per PID, the highest UsedMiB seen since that PID's peak was
// last reset. A PID that has exited keeps its entry until it is reset.
func (s *Sampler) Peaks() map[int]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.peaks)
}

// ResetPeaks forgets the peaks of the given PIDs, or of every PID if none are
// given. A PID still on the GPU starts again from its next reading.
func (s *Sampler) ResetPeaks(pids ...int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(pids) == 0 {
		clear(s.peaks)
		return
	}
	for _, pid := range pids {
		delete(s.peaks, pid)
	}
}

func cloneSample(smp Sample) Sample {
	smp.Processes = slices.Clone(smp.Processes)
	return smp
}
