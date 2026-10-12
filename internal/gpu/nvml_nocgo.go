//go:build !cgo

package gpu

import "errors"

// NVML is unavailable in a build without cgo.
type NVML struct{}

// OpenNVML always fails in a build without cgo: go-nvml needs cgo.
func OpenNVML(index int) (*NVML, error) {
	return nil, errors.New("nvml: gpusched was built without cgo (CGO_ENABLED=0)")
}

func (n *NVML) Name() string                  { return "" }
func (n *NVML) Memory() (Memory, error)       { return Memory{}, errors.New("nvml: no cgo") }
func (n *NVML) Processes() ([]Process, error) { return nil, errors.New("nvml: no cgo") }
func (n *NVML) Close() error                  { return nil }
