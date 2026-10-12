package gpu

import (
	"slices"
	"sync"
)

// Fake is an in-memory GPU for tests. Set its readings with Set or SetError;
// it is safe for concurrent use.
type Fake struct {
	mu    sync.Mutex
	mem   Memory
	procs []Process
	err   error
	calls int
}

// NewFake returns a Fake with totalMiB of VRAM and nothing on it.
func NewFake(totalMiB int) *Fake {
	return &Fake{mem: Memory{TotalMiB: totalMiB, FreeMiB: totalMiB}}
}

// Set replaces the process list. Used is the sum of the processes plus
// extraMiB (memory held outside any listed process), and Free is the rest.
func (f *Fake) Set(extraMiB int, procs ...Process) {
	f.mu.Lock()
	defer f.mu.Unlock()
	used := extraMiB
	for _, p := range procs {
		used += p.UsedMiB
	}
	f.procs = slices.Clone(procs)
	f.mem.UsedMiB = used
	f.mem.FreeMiB = max(f.mem.TotalMiB-used, 0)
}

// SetError makes every read fail with err until it is called with nil.
func (f *Fake) SetError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// Calls is the number of Memory calls made so far, i.e. samples taken.
func (f *Fake) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *Fake) Memory() (Memory, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return Memory{}, f.err
	}
	return f.mem, nil
}

func (f *Fake) Processes() ([]Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return slices.Clone(f.procs), nil
}
