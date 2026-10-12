package gpu

import (
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// valueNotAvailable is NVML_VALUE_NOT_AVAILABLE as an unsigned 64-bit value:
// NVML reports it as a process's memory when it cannot see it (for example
// without permission, or under WSL).
const valueNotAvailable = ^uint64(0)

type rawProcess struct {
	PID       int
	UsedBytes uint64
}

// mergeProcesses folds NVML's compute and graphics lists into one Process per
// PID, sorted by PID, with names read from procRoot/<pid>/comm. A process that
// shows up in both lists has one allocation, so the larger reading is kept
// rather than the sum.
func mergeProcesses(raw []rawProcess, procRoot string) []Process {
	byPID := map[int]int{}
	for _, r := range raw {
		used := 0
		if r.UsedBytes != valueNotAvailable {
			used = toMiB(r.UsedBytes)
		}
		if old, ok := byPID[r.PID]; !ok || used > old {
			byPID[r.PID] = used
		}
	}
	out := make([]Process, 0, len(byPID))
	for pid, used := range byPID {
		out = append(out, Process{PID: pid, Name: procName(procRoot, pid), UsedMiB: used})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PID < out[j].PID })
	return out
}

func procName(procRoot string, pid int) string {
	b, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "comm"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
