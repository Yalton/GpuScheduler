//go:build cgo

package gpu

import (
	"errors"
	"fmt"
	"sync"

	"github.com/NVIDIA/go-nvml/pkg/nvml"
)

// NVML is a GPU backed by NVIDIA's management library. Close it when done.
type NVML struct {
	mu       sync.Mutex
	lib      nvml.Interface
	dev      nvml.Device
	name     string
	procRoot string
	closed   bool
}

// OpenNVML loads libnvidia-ml, initialises it and opens the device at index.
func OpenNVML(index int) (*NVML, error) {
	lib := nvml.New()
	if ret := lib.Init(); ret != nvml.SUCCESS {
		return nil, fmt.Errorf("nvml init: %v", ret)
	}
	dev, ret := lib.DeviceGetHandleByIndex(index)
	if ret != nvml.SUCCESS {
		lib.Shutdown()
		return nil, fmt.Errorf("nvml device %d: %v", index, ret)
	}
	name, ret := dev.GetName()
	if ret != nvml.SUCCESS {
		name = ""
	}
	return &NVML{lib: lib, dev: dev, name: name, procRoot: "/proc"}, nil
}

// Name is the device's product name, e.g. "NVIDIA GeForce RTX 4090".
func (n *NVML) Name() string { return n.name }

func (n *NVML) Memory() (Memory, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return Memory{}, errClosed
	}
	m, ret := n.dev.GetMemoryInfo()
	if ret != nvml.SUCCESS {
		return Memory{}, fmt.Errorf("nvml memory info: %v", ret)
	}
	return Memory{TotalMiB: toMiB(m.Total), UsedMiB: toMiB(m.Used), FreeMiB: toMiB(m.Free)}, nil
}

// Processes lists compute and graphics processes on the device. A process in
// both lists is reported once.
func (n *NVML) Processes() ([]Process, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, errClosed
	}
	compute, ret := n.dev.GetComputeRunningProcesses()
	if ret != nvml.SUCCESS {
		return nil, fmt.Errorf("nvml compute processes: %v", ret)
	}
	graphics, ret := n.dev.GetGraphicsRunningProcesses()
	if ret != nvml.SUCCESS && ret != nvml.ERROR_NOT_SUPPORTED {
		return nil, fmt.Errorf("nvml graphics processes: %v", ret)
	}
	var raw []rawProcess
	for _, p := range append(compute, graphics...) {
		raw = append(raw, rawProcess{PID: int(p.Pid), UsedBytes: p.UsedGpuMemory})
	}
	return mergeProcesses(raw, n.procRoot), nil
}

// Close shuts NVML down. The GPU must not be used afterwards.
func (n *NVML) Close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil
	}
	n.closed = true
	if ret := n.lib.Shutdown(); ret != nvml.SUCCESS {
		return fmt.Errorf("nvml shutdown: %v", ret)
	}
	return nil
}

var errClosed = errors.New("nvml: closed")
