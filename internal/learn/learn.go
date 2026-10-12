// Package learn learns each unit's VRAM footprint from observed jobs and
// persists it (design section 6). The learned peak of a unit is the maximum
// over its last Window completed jobs. The config vram_mib floor is applied by
// the scheduler, not here: the learner reports raw learned values only.
package learn

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Window is the number of completed jobs a learned peak covers.
const Window = 20

// WriteInterval is the minimum time between throttled state-file writes.
const WriteInterval = 30 * time.Second

const stateVersion = 1

// Options configures a Learner.
type Options struct {
	// StatePath is the JSON state file. Empty disables persistence.
	StatePath string
	// OnPeak is called with (unit, learned MiB) whenever a unit's learned
	// value changes, and for each restored unit at load. Called without the
	// Learner's lock held.
	OnPeak func(unit string, mib int)
	// Now is the clock; defaults to time.Now.
	Now func() time.Time
	// Logf logs; defaults to log.Printf.
	Logf func(format string, args ...any)
}

type unitState struct {
	peaks    []int // last completed job peaks, oldest first, max Window
	lastUsed time.Time
	learned  int  // last value reported through OnPeak
	reported bool // OnPeak has been called at least once
	active   bool
	cur      int // max MiB seen in the active job
}

// Learner tracks per-job VRAM peaks. Safe for concurrent use.
type Learner struct {
	opt Options

	mu        sync.Mutex
	units     map[string]*unitState
	dirty     bool
	lastWrite time.Time

	// writeFile persists data atomically; replaced in tests to inject failures.
	writeFile func(path string, data []byte) error
}

// New creates a Learner and loads the state file if there is one. A missing
// file is fine; a corrupt one is logged and ignored.
func New(opt Options) *Learner {
	if opt.Now == nil {
		opt.Now = time.Now
	}
	if opt.Logf == nil {
		opt.Logf = log.Printf
	}
	l := &Learner{opt: opt, units: map[string]*unitState{}, writeFile: writeFileAtomic}
	l.lastWrite = opt.Now()
	l.load()
	return l
}

type fileUnit struct {
	Peaks    []int     `json:"peaks"`
	LastUsed time.Time `json:"last_used"`
}

type fileState struct {
	Version int                 `json:"version"`
	Units   map[string]fileUnit `json:"units"`
}

func (l *Learner) load() {
	if l.opt.StatePath == "" {
		return
	}
	data, err := os.ReadFile(l.opt.StatePath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			l.opt.Logf("learn: cannot read state file %s: %v (ignored)", l.opt.StatePath, err)
		}
		return
	}
	var fs fileState
	if err := json.Unmarshal(data, &fs); err != nil {
		l.opt.Logf("learn: corrupt state file %s: %v (ignored)", l.opt.StatePath, err)
		return
	}
	if fs.Version != stateVersion {
		l.opt.Logf("learn: state file %s has unsupported version %d (ignored)", l.opt.StatePath, fs.Version)
		return
	}
	type rep struct {
		unit string
		mib  int
	}
	var reps []rep
	for name, fu := range fs.Units {
		u := &unitState{lastUsed: fu.LastUsed}
		for _, p := range fu.Peaks {
			if p > 0 {
				u.peaks = append(u.peaks, p)
			}
		}
		if len(u.peaks) > Window {
			u.peaks = u.peaks[len(u.peaks)-Window:]
		}
		l.units[name] = u
		if m := maxOf(u.peaks); m > 0 {
			u.learned, u.reported = m, true
			reps = append(reps, rep{name, m})
		}
	}
	if l.opt.OnPeak != nil {
		sort.Slice(reps, func(i, j int) bool { return reps[i].unit < reps[j].unit })
		for _, r := range reps {
			l.opt.OnPeak(r.unit, r.mib)
		}
	}
}

func maxOf(v []int) int {
	m := 0
	for _, x := range v {
		if x > m {
			m = x
		}
	}
	return m
}

func (l *Learner) unit(name string) *unitState {
	u := l.units[name]
	if u == nil {
		u = &unitState{}
		l.units[name] = u
	}
	return u
}

// JobStarted marks the start of a job for the unit. A start while a job is
// already active is ignored.
func (l *Learner) JobStarted(unit string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	u := l.unit(unit)
	if u.active {
		return
	}
	u.active, u.cur = true, 0
}

// Observe records one sample's per-unit VRAM. Only units with an active job
// are recorded.
func (l *Learner) Observe(at time.Time, mibByUnit map[string]int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for name, mib := range mibByUnit {
		if u := l.units[name]; u != nil && u.active && mib > u.cur {
			u.cur = mib
		}
	}
}

// JobEnded closes the unit's active job. If samples were seen, its peak joins
// the window and OnPeak fires if the learned value changed. The unit's
// last-used time is set either way.
func (l *Learner) JobEnded(unit string) {
	now := l.opt.Now()
	l.mu.Lock()
	u := l.units[unit]
	if u == nil || !u.active {
		l.mu.Unlock()
		return
	}
	u.active = false
	u.lastUsed = now
	l.dirty = true
	notify := false
	var learned int
	if u.cur > 0 {
		u.peaks = append(u.peaks, u.cur)
		if len(u.peaks) > Window {
			u.peaks = append([]int(nil), u.peaks[len(u.peaks)-Window:]...)
		}
		learned = maxOf(u.peaks)
		if !u.reported || learned != u.learned {
			u.learned, u.reported, notify = learned, true, true
		}
	}
	u.cur = 0
	write := now.Sub(l.lastWrite) >= WriteInterval
	l.mu.Unlock()

	if notify && l.opt.OnPeak != nil {
		l.opt.OnPeak(unit, learned)
	}
	if write {
		if err := l.flush(false); err != nil {
			l.opt.Logf("learn: write state: %v", err)
		}
	}
}

// Peak returns the unit's learned peak (0 if none).
func (l *Learner) Peak(unit string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if u := l.units[unit]; u != nil {
		return maxOf(u.peaks)
	}
	return 0
}

// LastUsed returns the unit's last job end time (zero if never).
func (l *Learner) LastUsed(unit string) time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	if u := l.units[unit]; u != nil {
		return u.lastUsed
	}
	return time.Time{}
}

// Flush writes the state file now if anything changed.
func (l *Learner) Flush() error { return l.flush(true) }

// Close flushes the state file.
func (l *Learner) Close() error { return l.flush(true) }

func (l *Learner) flush(force bool) error {
	if l.opt.StatePath == "" {
		return nil
	}
	l.mu.Lock()
	if !l.dirty || (!force && l.opt.Now().Sub(l.lastWrite) < WriteInterval) {
		l.mu.Unlock()
		return nil
	}
	fs := fileState{Version: stateVersion, Units: map[string]fileUnit{}}
	for name, u := range l.units {
		if len(u.peaks) == 0 && u.lastUsed.IsZero() {
			continue
		}
		fs.Units[name] = fileUnit{Peaks: append([]int{}, u.peaks...), LastUsed: u.lastUsed}
	}
	l.dirty = false
	l.lastWrite = l.opt.Now()
	l.mu.Unlock()

	data, err := json.MarshalIndent(fs, "", "  ")
	if err == nil {
		err = l.writeFile(l.opt.StatePath, data)
	}
	if err != nil {
		l.mu.Lock()
		l.dirty = true
		l.mu.Unlock()
		return fmt.Errorf("write %s: %w", l.opt.StatePath, err)
	}
	return nil
}

// writeFileAtomic writes via a temp file in the same directory, fsync, rename.
func writeFileAtomic(path string, data []byte) (err error) {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(tmp)
		}
	}()
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
