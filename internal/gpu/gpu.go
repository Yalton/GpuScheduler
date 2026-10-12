// Package gpu reads VRAM use from the GPU. The NVML implementation and the
// sampler come in a later bead; this file only defines the interface the
// scheduler depends on.
package gpu

// Memory is a device-wide reading, in MiB.
type Memory struct {
	TotalMiB int
	UsedMiB  int
	FreeMiB  int
}

// Process is one process holding VRAM on the device.
type Process struct {
	PID     int
	Name    string
	UsedMiB int
}

// GPU is one device.
type GPU interface {
	Memory() (Memory, error)
	Processes() ([]Process, error)
}
