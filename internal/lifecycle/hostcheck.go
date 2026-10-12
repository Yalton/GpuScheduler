package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"gpusched/internal/config"
)

// ErrInContainerSystemd explains why the systemd driver is refused in a
// container.
var ErrInContainerSystemd = errors.New("the systemd driver cannot reach the host's systemd from inside a container (systemctl --user never can); run gpusched on the host, or use another driver")

// HostCheck is the environment CheckSystemd looks at; zero values use the
// real one.
type HostCheck struct {
	InContainer func() bool // default: DetectContainer
	Runner      Runner      // default: ExecRunner
}

// DetectContainer reports whether the process runs in a container:
// /.dockerenv or /run/.containerenv exists, or PID 1's cgroup names a
// container runtime.
func DetectContainer() bool {
	for _, f := range []string{"/.dockerenv", "/run/.containerenv"} {
		if _, err := os.Stat(f); err == nil {
			return true
		}
	}
	b, err := os.ReadFile("/proc/1/cgroup")
	if err != nil {
		return false
	}
	for _, k := range []string{"docker", "containerd", "kubepods", "libpod"} {
		if strings.Contains(string(b), k) {
			return true
		}
	}
	return false
}

// CheckSystemd fails if cfg has a systemd service while gpusched runs in a
// container and systemctl cannot reach the host's bus. Outside a container,
// or without systemd services, it does nothing.
func CheckSystemd(ctx context.Context, cfg *config.Config, h HostCheck) error {
	var names []string
	user := false
	for _, n := range cfg.ServiceNames() {
		if l := cfg.Services[n].Lifecycle; l.Driver == "systemd" {
			names = append(names, n)
			user = user || l.User
		}
	}
	if len(names) == 0 {
		return nil
	}
	if h.InContainer == nil {
		h.InContainer = DetectContainer
	}
	if !h.InContainer() {
		return nil
	}
	if h.Runner == nil {
		h.Runner = ExecRunner{}
	}
	args := []string{"is-system-running"}
	if user {
		args = []string{"--user", "is-system-running"}
	}
	out, err := h.Runner.Run(ctx, "systemctl", args...)
	state := strings.TrimSpace(string(out))
	// is-system-running exits non-zero for "degraded" and similar, but those
	// mean the bus answered. Empty output, "offline" or a connect failure mean
	// it did not.
	if err != nil && (state == "" || state == "offline" || strings.Contains(state, "Failed to") || errors.Is(err, exec.ErrNotFound)) {
		return fmt.Errorf("services %s use the systemd driver, but gpusched runs in a container and systemctl %s failed (%v %s): %w",
			strings.Join(names, ", "), strings.Join(args, " "), err, state, ErrInContainerSystemd)
	}
	return nil
}
