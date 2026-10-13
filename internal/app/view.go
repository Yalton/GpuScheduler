package app

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"gpusched/internal/models"
	"gpusched/internal/sched"
)

// view is the scheduler's sched.VRAMView: the latest NVML sample attributed to
// services (base), with each models service's /api/ps sizes merged in by
// models.Tracker.Attribute (gpusched-nqb). The merged snapshot is computed
// when a sample or a tracker poll arrives, never inside Snapshot, so the
// broker (which calls Snapshot under its lock) never waits on a tracker's
// lock, and Attribute stays off the broker's lock path.
type view struct {
	trackers []*models.Tracker

	mu      sync.Mutex
	base    sched.VRAMSnapshot
	merged  sched.VRAMSnapshot
	learn   map[string]int // per-unit VRAM footprint learning may record
	samples uint64         // NVML samples seen
	changed chan struct{}  // closed and replaced on every update
}

func newView(trackers []*models.Tracker) *view {
	return &view{trackers: trackers, changed: make(chan struct{}), merged: sched.VRAMSnapshot{UsedMiB: map[string]int{}}, learn: map[string]int{}}
}

// Snapshot implements sched.VRAMView. The maps are never modified after
// they are published, so callers may read them without copying.
func (v *view) Snapshot() sched.VRAMSnapshot {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.merged
}

// Learnable is the per-unit VRAM of the latest snapshot that footprint
// learning may record: the merged snapshot, with each models service's units
// as models.Tracker.ForLearning leaves them (gpusched-m83). The map is never
// modified after it is published.
func (v *view) Learnable() map[string]int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.learn
}

// setSample publishes a new NVML-based snapshot.
func (v *view) setSample(base sched.VRAMSnapshot) {
	merged, learn := v.merge(base)
	v.mu.Lock()
	v.base, v.merged, v.learn = base, merged, learn
	v.samples++
	v.notifyLocked()
	v.mu.Unlock()
}

// remerge recomputes the merged snapshot after a tracker poll.
func (v *view) remerge() {
	v.mu.Lock()
	base, n := v.base, v.samples
	v.mu.Unlock()
	merged, learn := v.merge(base)
	v.mu.Lock()
	if v.samples == n { // else a newer sample already merged fresher data
		v.merged, v.learn = merged, learn
		v.notifyLocked()
	}
	v.mu.Unlock()
}

// merge returns the merged snapshot and the per-unit VRAM that learning may
// record from it.
func (v *view) merge(s sched.VRAMSnapshot) (sched.VRAMSnapshot, map[string]int) {
	s.UsedMiB = maps.Clone(s.UsedMiB)
	if s.UsedMiB == nil {
		s.UsedMiB = map[string]int{}
	}
	for _, t := range v.trackers {
		s = t.Attribute(s)
	}
	learn := maps.Clone(s.UsedMiB)
	for _, t := range v.trackers {
		t.ForLearning(learn)
	}
	return s, learn
}

func (v *view) notifyLocked() {
	close(v.changed)
	v.changed = make(chan struct{})
}

// releasedBelow is the most VRAM a unit may still hold for an unload to count
// as released: what is left once the model weights are gone (a CUDA context,
// typically a few hundred MiB) is allowed, but not more than a quarter of what
// it held before, nor more than 1 GiB.
func releasedBelow(before int) int { return max(0, min(before/4, 1024)) }

// waitReleased is the lifecycle.ReleaseFunc of one unload: it returns nil once
// an NVML sample taken after the call shows unit at or below
// releasedBelow(before), so that sched.Control's contract holds (the view
// shows the release when Unload returns nil). It gives up when ctx or stop
// ends.
func (v *view) waitReleased(ctx context.Context, stop <-chan struct{}, unit string, before int) error {
	limit := releasedBelow(before)
	v.mu.Lock()
	start := v.samples
	v.mu.Unlock()
	for {
		v.mu.Lock()
		used, fresh, ch := v.merged.UsedMiB[unit], v.samples > start, v.changed
		v.mu.Unlock()
		if fresh && used <= limit {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("%s still holds %d MiB (want at most %d): %w", unit, used, limit, ctx.Err())
		case <-stop:
			return fmt.Errorf("%s: shutting down", unit)
		}
	}
}
