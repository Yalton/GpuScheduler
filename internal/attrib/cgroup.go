package attrib

import (
	"regexp"
	"strings"
)

// Owner is what a process's cgroup says about where it runs.
type Owner struct {
	// Cgroup is the process's cgroup path (the v2 path, or v1 name=systemd).
	Cgroup string `json:"cgroup,omitempty"`
	// ContainerID is the full Docker container ID, if the process is in a
	// container; Container is its name (without the leading "/") once the
	// Docker API has resolved it, and Labels its labels.
	ContainerID string            `json:"container_id,omitempty"`
	Container   string            `json:"container,omitempty"`
	Labels      map[string]string `json:"-"`
	// Unit is the systemd unit the process runs in (deepest .service or
	// .scope in the path), UserUnit is true if it is a --user unit.
	Unit     string `json:"unit,omitempty"`
	UserUnit bool   `json:"user_unit,omitempty"`
}

// String is a short human description: the container name, the unit, or the
// cgroup path.
func (o Owner) String() string {
	switch {
	case o.Container != "":
		return "docker:" + o.Container
	case o.ContainerID != "":
		return "docker:" + o.ContainerID[:12]
	case o.UserUnit:
		return "user-unit:" + o.Unit
	case o.Unit != "":
		return "unit:" + o.Unit
	default:
		return o.Cgroup
	}
}

// cgroupPath picks the path to classify from a /proc/<pid>/cgroup file: the
// unified (v2) line "0::<path>", else the v1 "name=systemd" line, else the
// first line with a path.
func cgroupPath(data string) string {
	var systemd, first string
	for _, line := range strings.Split(data, "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 {
			continue
		}
		switch {
		case parts[0] == "0" && parts[1] == "":
			return parts[2]
		case parts[1] == "name=systemd":
			systemd = parts[2]
		case first == "":
			first = parts[2]
		}
	}
	if systemd != "" {
		return systemd
	}
	return first
}

// dockerID matches a Docker container in a cgroup path: the systemd cgroup
// driver's "docker-<id>.scope" and the cgroupfs driver's "/docker/<id>".
var dockerID = regexp.MustCompile(`(?:docker-|/docker/)([0-9a-f]{64})(?:\.scope)?(?:/|$)`)

var userManager = regexp.MustCompile(`^user@\d+\.service$`)

// classify reads the container ID and systemd unit from a cgroup path.
func classify(path string) Owner {
	o := Owner{Cgroup: path}
	if m := dockerID.FindStringSubmatch(path); m != nil {
		o.ContainerID = m[1]
	}
	user := false
	for _, c := range strings.Split(path, "/") {
		if userManager.MatchString(c) {
			user = true
			o.Unit, o.UserUnit = "", false
			continue
		}
		if strings.HasSuffix(c, ".service") || strings.HasSuffix(c, ".scope") {
			o.Unit, o.UserUnit = c, user
		}
	}
	return o
}

// unitSuffixes are the systemd unit types a process can run in.
var unitSuffixes = []string{".service", ".scope", ".socket", ".mount", ".swap", ".target", ".slice"}

// normalizeUnit appends ".service" to a unit name given without a type, as
// systemctl does.
func normalizeUnit(u string) string {
	for _, s := range unitSuffixes {
		if strings.HasSuffix(u, s) {
			return u
		}
	}
	return u + ".service"
}
