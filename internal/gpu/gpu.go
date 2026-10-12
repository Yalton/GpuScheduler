// Package gpu reads VRAM use from the GPU.
//
// GPU is the interface the rest of gpusched depends on. OpenNVML implements it
// with NVIDIA's NVML (cgo, libnvidia-ml.so loaded at runtime), Fake implements
// it in memory for tests, and Sampler polls a GPU at the configured rate
// (docs/design.md section 6).
package gpu

// Memory is a device-wide reading, in MiB.
type Memory struct {
	TotalMiB int
	UsedMiB  int
	FreeMiB  int
}

// Process is one process holding VRAM on the device. PID is a host PID.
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

const mib = 1 << 20

// toMiB converts bytes to MiB, rounding down as nvidia-smi does.
func toMiB(b uint64) int { return int(b / mib) }
