// Package attrib maps processes holding VRAM to the gpusched services that own
// them (docs/design.md section 4, "VRAM attribution").
//
// A process belongs to a service when:
//   - docker: its cgroup names a container whose name (or ID prefix) is the
//     service's lifecycle.container;
//   - compose: its container carries the compose labels for the service's
//     lifecycle.service and lifecycle.file;
//   - systemd: its cgroup is in the service's unit (system or --user);
//   - command: it is, or descends from, a root PID registered with
//     RegisterRoot by the command driver;
//   - none: only with an attribution hint, lifecycle.container (matched as for
//     docker) or lifecycle.unit (as for systemd). The hint is used for
//     attribution only; driver none never starts or stops anything.
//
// VRAM of every other process, and device memory that NVML does not list
// against any process, counts as foreign.
package attrib

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/gpu"
)

// Options configure a Resolver. The zero value reads /proc and the default
// Docker socket.
type Options struct {
	// ProcRoot is where /proc is mounted. Default "/proc".
	ProcRoot string
	// Docker lists containers. Default NewDockerAPI("").
	Docker ContainerLister
	// MinRefresh is the least time between two container list refreshes
	// triggered by an unknown container ID. Default 2 s.
	MinRefresh time.Duration
}

// Resolver maps PIDs to services. It is safe for concurrent use.
type Resolver struct {
	procRoot   string
	docker     ContainerLister
	minRefresh time.Duration
	now        func() time.Time
	services   []*config.Service // sorted by name; driver none without a hint left out

	mu          sync.Mutex
	containers  map[string]Container // by full ID
	lastRefresh time.Time
	roots       map[int]string // root PID -> service, for the command driver
}

// New returns a Resolver for the services in cfg. cfg may be nil, in which
// case every process is foreign but Owner still works.
func New(cfg *config.Config, opts Options) *Resolver {
	r := &Resolver{
		procRoot:   opts.ProcRoot,
		docker:     opts.Docker,
		minRefresh: opts.MinRefresh,
		now:        time.Now,
		containers: map[string]Container{},
		roots:      map[int]string{},
	}
	if r.procRoot == "" {
		r.procRoot = "/proc"
	}
	if r.docker == nil {
		r.docker = NewDockerAPI("")
	}
	if r.minRefresh == 0 {
		r.minRefresh = 2 * time.Second
	}
	if cfg != nil {
		for _, name := range cfg.ServiceNames() {
			if s := cfg.Services[name]; s != nil && (s.Lifecycle.Driver != "none" || hasHint(s.Lifecycle)) {
				r.services = append(r.services, s)
			}
		}
	}
	return r
}

// RegisterRoot records pid as the root process of a command-driver service:
// it and its descendants belong to service. A service may have several roots.
func (r *Resolver) RegisterRoot(service string, pid int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.roots[pid] = service
}

// UnregisterRoot forgets every root PID registered for service.
func (r *Resolver) UnregisterRoot(service string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for pid, s := range r.roots {
		if s == service {
			delete(r.roots, pid)
		}
	}
}

// Owner reads /proc/<pid>/cgroup and, for a container, resolves its name
// through the Docker API. The container list is cached and refreshed when an
// unknown container ID shows up (at most once per MinRefresh). A Docker error
// is returned along with the Owner, which still has ContainerID set.
func (r *Resolver) Owner(ctx context.Context, pid int) (Owner, error) {
	b, err := os.ReadFile(filepath.Join(r.procRoot, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return Owner{}, err
	}
	o := classify(cgroupPath(string(b)))
	if o.ContainerID == "" {
		return o, nil
	}
	c, ok, err := r.container(ctx, o.ContainerID)
	if ok {
		o.Container, o.Labels = c.Name(), c.Labels
	}
	return o, err
}

func (r *Resolver) container(ctx context.Context, id string) (Container, bool, error) {
	r.mu.Lock()
	c, ok := r.containers[id]
	stale := r.now().Sub(r.lastRefresh) >= r.minRefresh
	r.mu.Unlock()
	if ok || !stale {
		return c, ok, nil
	}
	// Refresh without holding the lock; a concurrent refresh is harmless.
	list, err := r.docker.ListContainers(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastRefresh = r.now()
	if err != nil {
		return Container{}, false, err
	}
	r.containers = make(map[string]Container, len(list))
	for _, c := range list {
		r.containers[c.ID] = c
	}
	c, ok = r.containers[id]
	return c, ok, nil
}

// Service returns the service pid belongs to, or "" if none (foreign). The
// Owner is returned too, for logging. An error means the lookup was
// incomplete (the process vanished, or Docker could not be asked); the
// service is then "".
func (r *Resolver) Service(ctx context.Context, pid int) (string, Owner, error) {
	if s, ok := r.rootService(pid); ok {
		return s, Owner{}, nil
	}
	o, err := r.Owner(ctx, pid)
	if err != nil {
		return "", o, err
	}
	for _, s := range r.services {
		if matches(s, o) {
			return s.Name, o, nil
		}
	}
	return "", o, nil
}

// rootService walks pid's ancestors looking for a registered root.
func (r *Resolver) rootService(pid int) (string, bool) {
	r.mu.Lock()
	if len(r.roots) == 0 {
		r.mu.Unlock()
		return "", false
	}
	roots := make(map[int]string, len(r.roots))
	for p, s := range r.roots {
		roots[p] = s
	}
	r.mu.Unlock()

	for range 4096 { // bound the walk in case /proc lies
		if s, ok := roots[pid]; ok {
			return s, true
		}
		if pid <= 1 {
			return "", false
		}
		ppid, err := parentPID(r.procRoot, pid)
		if err != nil || ppid == pid {
			return "", false
		}
		pid = ppid
	}
	return "", false
}

// parentPID reads the PPID from /proc/<pid>/stat. The command name in field
// 2 is in parentheses and may contain spaces or ")", so parse after the last
// ")".
func parentPID(procRoot string, pid int) (int, error) {
	b, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, err
	}
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return 0, fmt.Errorf("/proc/%d/stat: no command name", pid)
	}
	f := strings.Fields(s[i+1:]) // state, ppid, ...
	if len(f) < 2 {
		return 0, fmt.Errorf("/proc/%d/stat: short", pid)
	}
	return strconv.Atoi(f[1])
}

// hasHint reports whether a driver-none lifecycle names a container or unit to
// attribute VRAM by (gpusched-nqb).
func hasHint(l config.Lifecycle) bool { return l.Container != "" || l.Unit != "" }

func matches(s *config.Service, o Owner) bool {
	l := s.Lifecycle
	driver := l.Driver
	if driver == "none" {
		switch {
		case l.Container != "":
			driver = "docker"
		case l.Unit != "":
			driver = "systemd"
		default:
			return false
		}
	}
	switch driver {
	case "docker":
		if o.ContainerID == "" {
			return false
		}
		return o.Container == strings.TrimPrefix(l.Container, "/") ||
			(len(l.Container) >= 12 && strings.HasPrefix(o.ContainerID, l.Container))
	case "compose":
		return o.ContainerID != "" &&
			o.Labels["com.docker.compose.service"] == l.Service &&
			composeFileMatches(o.Labels, l.File)
	case "systemd":
		return o.ContainerID == "" && o.Unit == normalizeUnit(l.Unit) && o.UserUnit == l.User
	}
	return false
}

// composeFileMatches reports whether the container's compose project was
// started from file. The label lists the project's files, comma separated,
// as absolute paths on the host that ran compose. A relative file in the
// config matches if it is a path suffix of a listed file. A container without
// the label (old compose) matches on the service name alone.
func composeFileMatches(labels map[string]string, file string) bool {
	files, ok := labels["com.docker.compose.project.config_files"]
	if !ok || files == "" {
		return true
	}
	want := filepath.Clean(file)
	for _, f := range strings.Split(files, ",") {
		f = filepath.Clean(strings.TrimSpace(f))
		if f == want || (!filepath.IsAbs(want) && strings.HasSuffix(f, "/"+want)) {
			return true
		}
	}
	return false
}

// Process is one GPU process with its attribution.
type Process struct {
	gpu.Process
	Service string `json:"service,omitempty"` // "" means foreign
	Owner   Owner  `json:"owner"`
}

// Attribution splits a GPU reading between services and foreign use.
type Attribution struct {
	// ServiceMiB is the VRAM each service holds now, used(s) in the design.
	// Services holding nothing are absent.
	ServiceMiB map[string]int
	Processes  []Process
	// UnmappedMiB is VRAM of processes that belong to no service.
	UnmappedMiB int
	// UnlistedMiB is device memory in use that NVML does not list against
	// any process (driver overhead, processes in other namespaces):
	// Used minus the sum of the processes, if positive.
	UnlistedMiB int
	// ForeignMiB = UnmappedMiB + UnlistedMiB. Admission subtracts it from the
	// headroom.
	ForeignMiB int
	// Err joins the errors of lookups that could not finish. Those processes
	// count as foreign.
	Err error
}

// Attribute maps each process in a sample to its service.
func (r *Resolver) Attribute(ctx context.Context, smp gpu.Sample) Attribution {
	a := Attribution{ServiceMiB: map[string]int{}}
	var errs []error
	listed := 0
	for _, p := range smp.Processes {
		listed += p.UsedMiB
		svc, o, err := r.Service(ctx, p.PID)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("pid %d: %w", p.PID, err))
		}
		a.Processes = append(a.Processes, Process{Process: p, Service: svc, Owner: o})
		if svc == "" {
			a.UnmappedMiB += p.UsedMiB
		} else {
			a.ServiceMiB[svc] += p.UsedMiB
		}
	}
	a.UnlistedMiB = max(smp.Memory.UsedMiB-listed, 0)
	a.ForeignMiB = a.UnmappedMiB + a.UnlistedMiB
	a.Err = errors.Join(errs...)
	return a
}

// CanSeePIDs reports whether this process can see any of pids in /proc. It is
// true for an empty list. False means gpusched runs in its own PID namespace
// (a container without --pid=host): NVML reports host PIDs, none of them exist
// here, and every process would silently count as foreign (gpusched-5e8).
func (r *Resolver) CanSeePIDs(pids []int) bool {
	if len(pids) == 0 {
		return true
	}
	for _, pid := range pids {
		if _, err := os.Stat(filepath.Join(r.procRoot, strconv.Itoa(pid))); err == nil {
			return true
		}
	}
	return false
}
