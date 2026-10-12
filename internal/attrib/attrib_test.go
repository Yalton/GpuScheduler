package attrib

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/gpu"
)

var (
	idA = strings.Repeat("a", 64) // whisper-api (docker driver)
	idB = strings.Repeat("b", 64) // kokoro (compose), cgroup v1 cgroupfs
	idC = strings.Repeat("c", 64) // some other container
	idD = strings.Repeat("d", 64) // not in the container list
)

const testConfig = `
services:
  whisper:
    listen: ":8001"
    upstream: "http://whisper-api:8000"
    lifecycle: { driver: docker, container: whisper-api }
  kokoro:
    listen: ":8880"
    upstream: "http://kokoro:8880"
    lifecycle: { driver: compose, file: /srv/tts/docker-compose.yml, service: kokoro }
  speaker:
    listen: ":8060"
    upstream: "http://127.0.0.1:18060"
    lifecycle: { driver: systemd, unit: speaker.service, user: true }
  sysollama:
    listen: ":11434"
    upstream: "http://127.0.0.1:11435"
    lifecycle: { driver: systemd, unit: ollama }
  custom:
    listen: ":9000"
    upstream: "http://127.0.0.1:9001"
    lifecycle: { driver: command, start: /opt/start, stop: /opt/stop }
  vllm:
    listen: ":9100"
    upstream: "http://127.0.0.1:9101"
    lifecycle: { driver: none }
`

type fakeLister struct {
	mu    sync.Mutex
	list  []Container
	err   error
	calls int
}

func (f *fakeLister) ListContainers(context.Context) ([]Container, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.list, f.err
}

func (f *fakeLister) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func testContainers() []Container {
	return []Container{
		{ID: idA, Names: []string{"/whisper-api"}},
		{ID: idB, Names: []string{"/tts-kokoro-1"}, Labels: map[string]string{
			"com.docker.compose.service":              "kokoro",
			"com.docker.compose.project.config_files": "/srv/tts/docker-compose.yml",
		}},
		{ID: idC, Names: []string{"/advbot-oracle"}},
	}
}

func newTestResolver(t *testing.T) (*Resolver, *fakeLister) {
	t.Helper()
	cfg, err := config.Parse([]byte(testConfig))
	if err != nil {
		t.Fatal(err)
	}
	fl := &fakeLister{list: testContainers()}
	r := New(cfg, Options{ProcRoot: "testdata/proc", Docker: fl, MinRefresh: time.Hour})
	return r, fl
}

func TestService(t *testing.T) {
	r, _ := newTestResolver(t)
	r.RegisterRoot("custom", 1006)
	cases := []struct {
		pid   int
		want  string
		owner string
	}{
		{1001, "whisper", "docker:whisper-api"},
		{1002, "kokoro", "docker:tts-kokoro-1"},
		{1003, "speaker", "user-unit:speaker.service"},
		{1004, "", "unit:speaker.service"}, // system unit, config wants the user unit
		{1005, "custom", ""},               // child of registered root 1006
		{1006, "custom", ""},
		{1007, "", "docker:advbot-oracle"},
		{1008, "", "docker:" + idD[:12]},
		{1009, "whisper", "docker:whisper-api"}, // cgroup path seen from inside a container
		{1010, "sysollama", "unit:ollama.service"},
	}
	for _, c := range cases {
		got, o, err := r.Service(context.Background(), c.pid)
		if err != nil {
			t.Errorf("pid %d: %v", c.pid, err)
			continue
		}
		if got != c.want {
			t.Errorf("pid %d: service %q, want %q (owner %+v)", c.pid, got, c.want, o)
		}
		if c.owner != "" && o.String() != c.owner {
			t.Errorf("pid %d: owner %q, want %q", c.pid, o.String(), c.owner)
		}
	}

	r.UnregisterRoot("custom")
	if got, _, _ := r.Service(context.Background(), 1005); got != "" {
		t.Errorf("after UnregisterRoot: pid 1005 -> %q, want foreign", got)
	}
	if _, _, err := r.Service(context.Background(), 4242); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing pid: err %v", err)
	}
}

// A driver-none service with a container or unit hint owns that container's
// or unit's processes (gpusched-nqb); without a hint it owns nothing.
func TestNoneHint(t *testing.T) {
	cfg, err := config.Parse([]byte(`
services:
  ollama:
    listen: ":11434"
    upstream: "http://ollama-ollama-1:11434"
    lifecycle: { driver: none, container: advbot-oracle }
  sysvllm:
    listen: ":9100"
    upstream: "http://127.0.0.1:9101"
    lifecycle: { driver: none, unit: speaker.service }
  vllm:
    listen: ":9200"
    upstream: "http://127.0.0.1:9201"
    lifecycle: { driver: none }
`))
	if err != nil {
		t.Fatal(err)
	}
	r := New(cfg, Options{ProcRoot: "testdata/proc", Docker: &fakeLister{list: testContainers()}, MinRefresh: time.Hour})
	smp := gpu.Sample{
		Memory: gpu.Memory{TotalMiB: 24564, UsedMiB: 20000},
		Processes: []gpu.Process{
			{PID: 1007, UsedMiB: 14154}, // container advbot-oracle: ollama's runner
			{PID: 1004, UsedMiB: 1500},  // system unit speaker.service
			{PID: 1003, UsedMiB: 1000},  // the user unit of the same name: foreign
			{PID: 1001, UsedMiB: 3000},  // whisper-api: no service here, foreign
		},
	}
	a := r.Attribute(context.Background(), smp)
	if a.Err != nil {
		t.Fatal(a.Err)
	}
	if want := map[string]int{"ollama": 14154, "sysvllm": 1500}; !reflect.DeepEqual(a.ServiceMiB, want) {
		t.Errorf("ServiceMiB %v, want %v", a.ServiceMiB, want)
	}
	if a.UnmappedMiB != 4000 || a.ForeignMiB != 4000+346 {
		t.Errorf("unmapped %d foreign %d", a.UnmappedMiB, a.ForeignMiB)
	}
}

func TestDockerCache(t *testing.T) {
	r, fl := newTestResolver(t)
	now := time.Unix(1000, 0)
	r.now = func() time.Time { return now }
	r.minRefresh = 2 * time.Second
	ctx := context.Background()

	r.Service(ctx, 1001)
	r.Service(ctx, 1001)
	r.Service(ctx, 1009)
	if n := fl.Calls(); n != 1 {
		t.Fatalf("known container: %d list calls, want 1", n)
	}
	// An unknown container right after a refresh does not refresh again...
	r.Service(ctx, 1008)
	if n := fl.Calls(); n != 1 {
		t.Fatalf("miss within MinRefresh: %d calls, want 1", n)
	}
	// ...but does once MinRefresh has passed, and picks up the new container.
	now = now.Add(3 * time.Second)
	fl.mu.Lock()
	fl.list = append(testContainers(), Container{ID: idD, Names: []string{"/whisper-api"}})
	fl.mu.Unlock()
	svc, o, err := r.Service(ctx, 1008)
	if err != nil || svc != "whisper" || fl.Calls() != 2 {
		t.Fatalf("after refresh: svc %q owner %v err %v calls %d", svc, o, err, fl.Calls())
	}

	// A Docker error is reported; the process is foreign.
	now = now.Add(3 * time.Second)
	fl.mu.Lock()
	fl.err = errors.New("permission denied")
	fl.mu.Unlock()
	r.mu.Lock()
	delete(r.containers, idC)
	r.mu.Unlock()
	if svc, o, err := r.Service(ctx, 1007); err == nil || svc != "" || o.ContainerID != idC {
		t.Fatalf("docker error: svc %q owner %+v err %v", svc, o, err)
	}
}

func TestAttribute(t *testing.T) {
	r, _ := newTestResolver(t)
	r.RegisterRoot("custom", 1006)
	smp := gpu.Sample{
		Memory: gpu.Memory{TotalMiB: 24564, UsedMiB: 9000},
		Processes: []gpu.Process{
			{PID: 1001, UsedMiB: 4000},
			{PID: 1009, UsedMiB: 200}, // a second whisper process
			{PID: 1003, UsedMiB: 1500},
			{PID: 1005, UsedMiB: 1000},
			{PID: 1007, UsedMiB: 592}, // foreign container
			{PID: 4242, UsedMiB: 100}, // exited since the sample: foreign, no error
		},
	}
	a := r.Attribute(context.Background(), smp)
	if a.Err != nil {
		t.Fatal(a.Err)
	}
	if want := map[string]int{"whisper": 4200, "speaker": 1500, "custom": 1000}; !reflect.DeepEqual(a.ServiceMiB, want) {
		t.Errorf("ServiceMiB %v, want %v", a.ServiceMiB, want)
	}
	if a.UnmappedMiB != 692 || a.UnlistedMiB != 9000-7392 || a.ForeignMiB != 692+1608 {
		t.Errorf("unmapped %d unlisted %d foreign %d", a.UnmappedMiB, a.UnlistedMiB, a.ForeignMiB)
	}
	if len(a.Processes) != 6 || a.Processes[0].Service != "whisper" || a.Processes[4].Owner.Container != "advbot-oracle" {
		t.Errorf("processes %+v", a.Processes)
	}
}

func TestNilConfig(t *testing.T) {
	r := New(nil, Options{ProcRoot: "testdata/proc", Docker: &fakeLister{list: testContainers()}})
	svc, o, err := r.Service(context.Background(), 1001)
	if err != nil || svc != "" || o.Container != "whisper-api" {
		t.Fatalf("svc %q owner %+v err %v", svc, o, err)
	}
}

func TestCgroupPath(t *testing.T) {
	cases := map[string]string{
		"0::/system.slice/foo.service\n":         "/system.slice/foo.service",
		"12:pids:/a\n1:name=systemd:/b\n0::/c\n": "/c",
		"12:pids:/a\n1:name=systemd:/b\n":        "/b",
		"12:pids:/a\n":                           "/a",
		"":                                       "",
	}
	for in, want := range cases {
		if got := cgroupPath(in); got != want {
			t.Errorf("cgroupPath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		path string
		want Owner
	}{
		{"/system.slice/docker-" + idA + ".scope", Owner{ContainerID: idA, Unit: "docker-" + idA + ".scope"}},
		{"/docker/" + idB, Owner{ContainerID: idB}},
		{"/docker/" + idB + "/sub", Owner{ContainerID: idB}},
		{"/system.slice/foo.service/payload", Owner{Unit: "foo.service"}},
		{"/user.slice/user-1000.slice/user@1000.service/app.slice/bar.service", Owner{Unit: "bar.service", UserUnit: true}},
		{"/user.slice/user-1000.slice/user@1000.service/init.scope", Owner{Unit: "init.scope", UserUnit: true}},
		{"/user.slice/user-1000.slice/user@1000.service", Owner{}},
		{"/user.slice/user-1000.slice/session-3.scope", Owner{Unit: "session-3.scope"}},
		{"/system.slice/docker-" + idA[:20] + ".scope", Owner{Unit: "docker-" + idA[:20] + ".scope"}}, // not a full ID
		{"/", Owner{}},
	}
	for _, c := range cases {
		c.want.Cgroup = c.path
		if got := classify(c.path); !reflect.DeepEqual(got, c.want) {
			t.Errorf("classify(%q) = %+v, want %+v", c.path, got, c.want)
		}
	}
}

func TestNormalizeUnit(t *testing.T) {
	for in, want := range map[string]string{"ollama": "ollama.service", "x.service": "x.service", "y.scope": "y.scope", "a.b": "a.b.service"} {
		if got := normalizeUnit(in); got != want {
			t.Errorf("normalizeUnit(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestComposeFileMatches(t *testing.T) {
	l := map[string]string{"com.docker.compose.project.config_files": "/srv/tts/docker-compose.yml,/srv/tts/override.yml"}
	for file, want := range map[string]bool{
		"/srv/tts/docker-compose.yml":  true,
		"/srv/tts/override.yml":        true,
		"/srv/tts/../tts/override.yml": true,
		"tts/docker-compose.yml":       true,
		"docker-compose.yml":           true,
		"/other/docker-compose.yml":    false,
		"s/docker-compose.yml":         false,
	} {
		if got := composeFileMatches(l, file); got != want {
			t.Errorf("composeFileMatches(%q) = %v, want %v", file, got, want)
		}
	}
	if !composeFileMatches(nil, "/x.yml") {
		t.Error("no label: want match on service alone")
	}
}

func TestParentPID(t *testing.T) {
	if got, err := parentPID("testdata/proc", 1005); err != nil || got != 1006 {
		t.Fatalf("parentPID(1005) = %d, %v; want 1006 (command name has a space and parens)", got, err)
	}
}

func TestDockerAPI(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "docker.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/containers/json" {
			http.Error(w, "page not found", http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode([]map[string]any{
			{"Id": idA, "Names": []string{"/whisper-api"}, "Labels": map[string]string{"x": "y"}, "State": "running"},
		})
	})}
	go srv.Serve(ln)
	defer srv.Close()

	cs, err := NewDockerAPI(sock).ListContainers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 1 || cs[0].ID != idA || cs[0].Name() != "whisper-api" || cs[0].Labels["x"] != "y" {
		t.Fatalf("got %+v", cs)
	}

	if _, err := NewDockerAPI(filepath.Join(t.TempDir(), "nope.sock")).ListContainers(context.Background()); err == nil {
		t.Fatal("missing socket: want error")
	}
}

func TestDockerHostEnv(t *testing.T) {
	t.Setenv("DOCKER_HOST", "unix:///run/user/1000/docker.sock")
	if got := NewDockerAPI("").Socket; got != "/run/user/1000/docker.sock" {
		t.Fatalf("socket %q", got)
	}
	t.Setenv("DOCKER_HOST", "tcp://1.2.3.4:2375")
	if got := NewDockerAPI("").Socket; got != DefaultDockerSocket {
		t.Fatalf("socket %q", got)
	}
}

func TestCanSeePIDs(t *testing.T) {
	r := New(nil, Options{ProcRoot: "testdata/proc", Docker: &fakeLister{}})
	for _, tc := range []struct {
		pids []int
		want bool
	}{
		{nil, true},
		{[]int{1001}, true},
		{[]int{999999, 1003}, true},
		{[]int{999998, 999999}, false},
	} {
		if got := r.CanSeePIDs(tc.pids); got != tc.want {
			t.Errorf("CanSeePIDs(%v) = %v, want %v", tc.pids, got, tc.want)
		}
	}
}
