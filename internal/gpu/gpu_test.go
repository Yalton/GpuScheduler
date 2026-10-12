package gpu

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

var _ GPU = (*Fake)(nil)
var _ GPU = (*NVML)(nil)

func TestMergeProcesses(t *testing.T) {
	raw := []rawProcess{
		{PID: 200, UsedBytes: 1024 * mib},
		{PID: 100, UsedBytes: 5460*mib + 123},
		{PID: 200, UsedBytes: 10 * mib}, // also a graphics process: keep the larger reading
		{PID: 300, UsedBytes: valueNotAvailable},
	}
	got := mergeProcesses(raw, "testdata/proc")
	want := []Process{
		{PID: 100, Name: "python3", UsedMiB: 5460},
		{PID: 200, Name: "ollama", UsedMiB: 1024},
		{PID: 300, Name: "", UsedMiB: 0},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}

func TestFake(t *testing.T) {
	f := NewFake(24564)
	f.Set(592, Process{PID: 1, UsedMiB: 1000}, Process{PID: 2, UsedMiB: 2000})
	m, err := f.Memory()
	if err != nil {
		t.Fatal(err)
	}
	if want := (Memory{TotalMiB: 24564, UsedMiB: 3592, FreeMiB: 20972}); m != want {
		t.Fatalf("memory %+v, want %+v", m, want)
	}
	f.SetError(errors.New("boom"))
	if _, err := f.Processes(); err == nil {
		t.Fatal("want error")
	}
}

func TestSamplerIntervals(t *testing.T) {
	cases := []struct {
		hz         float64
		slow, fast time.Duration
	}{
		{2, 500 * time.Millisecond, 250 * time.Millisecond},
		{0, 500 * time.Millisecond, 250 * time.Millisecond},
		{1, time.Second, 250 * time.Millisecond},
		{10, 100 * time.Millisecond, 100 * time.Millisecond},
	}
	for _, c := range cases {
		s := NewSampler(NewFake(1), c.hz)
		if got := s.Interval(); got != c.slow {
			t.Errorf("hz %v: slow interval %v, want %v", c.hz, got, c.slow)
		}
		s.SetFast(true)
		if got := s.Interval(); got != c.fast {
			t.Errorf("hz %v: fast interval %v, want %v", c.hz, got, c.fast)
		}
		s.SetFast(false)
		if got := s.Interval(); got != c.slow {
			t.Errorf("hz %v: back to slow: %v, want %v", c.hz, got, c.slow)
		}
	}
}

func TestSamplerLatestAndPeaks(t *testing.T) {
	f := NewFake(24564)
	s := NewSampler(f, 2)
	if _, ok := s.Latest(); ok {
		t.Fatal("Latest before any sample")
	}

	f.Set(0, Process{PID: 10, UsedMiB: 4000}, Process{PID: 11, UsedMiB: 100})
	mustSample(t, s)
	f.Set(0, Process{PID: 10, UsedMiB: 17000}, Process{PID: 11, UsedMiB: 50})
	mustSample(t, s)
	f.Set(0, Process{PID: 10, UsedMiB: 9000})
	mustSample(t, s)

	if got, want := s.Peaks(), map[int]int{10: 17000, 11: 100}; !reflect.DeepEqual(got, want) {
		t.Fatalf("peaks %v, want %v", got, want)
	}
	smp, ok := s.Latest()
	if !ok || smp.Memory.UsedMiB != 9000 || len(smp.Processes) != 1 {
		t.Fatalf("latest %+v ok=%v", smp, ok)
	}

	s.ResetPeaks(10)
	if got, want := s.Peaks(), map[int]int{11: 100}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after reset 10: %v, want %v", got, want)
	}
	mustSample(t, s)
	if got := s.Peaks()[10]; got != 9000 {
		t.Fatalf("peak 10 after reset and sample: %d, want 9000", got)
	}
	s.ResetPeaks()
	if got := s.Peaks(); len(got) != 0 {
		t.Fatalf("after reset all: %v", got)
	}

	// A failed sample keeps the last good one and reports the error.
	f.SetError(errors.New("gpu fell off the bus"))
	if _, err := s.SampleNow(); err == nil {
		t.Fatal("want error")
	}
	if s.LastErr() == nil {
		t.Fatal("LastErr is nil")
	}
	if smp, ok := s.Latest(); !ok || smp.Memory.UsedMiB != 9000 {
		t.Fatalf("latest after error %+v", smp)
	}
	f.SetError(nil)
	mustSample(t, s)
	if s.LastErr() != nil {
		t.Fatal("LastErr not cleared")
	}
}

func TestSamplerLatestIsACopy(t *testing.T) {
	f := NewFake(100)
	f.Set(0, Process{PID: 1, UsedMiB: 10})
	s := NewSampler(f, 2)
	mustSample(t, s)
	smp, _ := s.Latest()
	smp.Processes[0].UsedMiB = 99
	if smp, _ := s.Latest(); smp.Processes[0].UsedMiB != 10 {
		t.Fatal("Latest shares its slice with the caller")
	}
}

func TestSamplerRun(t *testing.T) {
	f := NewFake(100)
	f.Set(0, Process{PID: 1, UsedMiB: 10})
	// 0.5 Hz: after the first sample the slow timer is 2 s away, so any
	// further sample within the test must come from SetFast.
	s := NewSampler(f, 0.5)
	var n atomic.Int32
	got := make(chan Sample, 100)
	s.OnSample = func(smp Sample) { n.Add(1); got <- smp }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	waitSample(t, got) // the immediate first sample
	s.SetFast(true)
	waitSample(t, got) // SetFast kicks an immediate sample
	waitSample(t, got) // then the 250 ms fast ticks
	waitSample(t, got)
	s.SetFast(false)
	waitSample(t, got)                 // switching back samples at once too
	time.Sleep(150 * time.Millisecond) // let a fast tick already in flight land

	before := n.Load()
	time.Sleep(600 * time.Millisecond) // well under the 2 s slow interval
	if after := n.Load(); after != before {
		t.Fatalf("sampled %d times at the slow rate within 600 ms", after-before)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func waitSample(t *testing.T, c <-chan Sample) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(2 * time.Second):
		t.Fatal("no sample")
	}
}

func mustSample(t *testing.T, s *Sampler) {
	t.Helper()
	if _, err := s.SampleNow(); err != nil {
		t.Fatal(err)
	}
}
