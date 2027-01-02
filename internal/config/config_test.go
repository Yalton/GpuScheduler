package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadFull(t *testing.T) {
	c, err := Load("testdata/full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if got := c.ServiceNames(); strings.Join(got, ",") != "comfyui,custom,kokoro,ollama,speaker,whisper" {
		t.Fatalf("service names = %v", got)
	}

	w := c.Services["whisper"]
	if w.Name != "whisper" || w.VRAMMiB != 5500 || w.Priority != Interactive {
		t.Errorf("whisper = %+v", w)
	}
	if w.QueueTimeout.Duration != 2*time.Hour {
		t.Errorf("whisper queue_timeout = %v, want 2h", w.QueueTimeout)
	}
	if w.IdleStopAfter.Duration != 30*time.Minute || w.StartTimeout.Duration != DefaultStartTimeout || w.Busy.Grace.Duration != DefaultBusyGrace {
		t.Errorf("whisper defaults not applied: idle=%v start=%v grace=%v", w.IdleStopAfter, w.StartTimeout, w.Busy.Grace)
	}
	if w.UpstreamURL == nil || w.UpstreamURL.Host != "whisper-api:8000" {
		t.Errorf("whisper upstream url = %v", w.UpstreamURL)
	}

	cu := c.Services["comfyui"]
	if cu.Busy.Probe == nil || cu.Busy.Probe.Path != "/queue" || cu.Busy.Probe.Interval.Duration != time.Second ||
		cu.Busy.Probe.Timeout.Duration != DefaultProbeTimeout {
		t.Errorf("comfyui probe = %+v", cu.Busy.Probe)
	}
	if len(cu.Unload) != 2 || cu.Unload[0].HTTP == nil || cu.Unload[0].HTTP.Path != "/free" || !cu.Unload[1].Stop {
		t.Errorf("comfyui unload = %+v", cu.Unload)
	}

	o := c.Services["ollama"]
	if o.Models == nil || o.Models.Key != "json:.model" || o.Models.VRAMMiB["qwen3:14b"] != 14400 {
		t.Fatalf("ollama models = %+v", o.Models)
	}
	if !strings.Contains(o.Models.Unload.HTTP.Body, "{{.Model}}") || o.Models.Loaded.Probe.Interval.Duration != 5*time.Second {
		t.Errorf("ollama models unload/loaded = %+v %+v", o.Models.Unload.HTTP, o.Models.Loaded)
	}

	if k := c.Services["kokoro"]; k.IdleStopAfter.Duration != 0 {
		t.Errorf("kokoro idle_stop_after = %v, want 0 (never)", k.IdleStopAfter)
	}
	if s := c.Services["speaker"]; !s.Lifecycle.User || s.Lifecycle.Unit != "speaker.service" {
		t.Errorf("speaker lifecycle = %+v", s.Lifecycle)
	}
}

func TestLoadMinimalDefaults(t *testing.T) {
	c, err := Load("testdata/minimal.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if c.GPU.ReserveMiB != DefaultReserveMiB || c.GPU.SampleHz != DefaultSampleHz {
		t.Errorf("gpu defaults = %+v", c.GPU)
	}
	if c.Admin.Listen != DefaultAdminListen || c.StateFile != DefaultStateFile {
		t.Errorf("admin/state defaults = %q %q", c.Admin.Listen, c.StateFile)
	}
	s := c.Services["tts"]
	if s.Priority != Interactive || s.QueueTimeout.Duration != DefaultQueueTimeout || s.IdleStopAfter.Duration != DefaultIdleStopAfter {
		t.Errorf("service defaults = %+v", s)
	}
}

func svc2(lifecycle string) string {
	return "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: " + lifecycle + "}\n"
}

func TestCommandPidfile(t *testing.T) {
	c, err := Parse([]byte(svc2("{driver: command, start: s, stop: t, pidfile: /run/a.pid}")))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Services["a"].Lifecycle.Pidfile; got != "/run/a.pid" {
		t.Fatalf("pidfile = %q", got)
	}
}

func TestParseErrors(t *testing.T) {
	const svc = `
services:
  a:
    listen: ":8001"
    upstream: "http://a:1"
    lifecycle: { driver: docker, container: a }
`
	tests := []struct {
		name, yaml, want string
	}{
		{"no services", "gpu: {index: 0}\n", "at least one service"},
		{"unknown field", svc + "    bogus: 1\n", "field bogus not found"},
		{"bad duration", svc + "    queue_timeout: soon\n", "invalid duration"},
		{"queue deadline under an hour", svc + "    queue_timeout: 35s\n", "queue_timeout: 0 (no deadline) or at least 1h"},
		{"start guard under an hour", svc + "    start_timeout: 5m\n", "start_timeout: must be at least 1h"},
		{"default queue deadline under an hour", "defaults: {queue_timeout: 2m}\n" + svc, "defaults.queue_timeout"},
		{"start guard zero", svc + "    start_timeout: 0\n", "start_timeout: must be at least 1h"},
		{"no driver", "services:\n  a: {listen: ':1', upstream: 'http://a:1'}\n", "driver: required"},
		{"unknown driver", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: k8s}}\n", `driver "k8s"`},
		{"docker without container", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: docker}}\n", "needs container"},
		{"compose without service", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: compose, file: f}}\n", "needs service"},
		{"command without stop", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: command, start: s}}\n", "needs stop"},
		{"pidfile on docker", svc2("{driver: docker, container: c, pidfile: /run/a.pid}"), "pidfile applies to driver command only"},
		{"relative pidfile", svc2("{driver: command, start: s, stop: t, pidfile: a.pid}"), "pidfile: must be an absolute path"},
		{"missing listen", "services:\n  a: {upstream: 'http://a:1', lifecycle: {driver: none}}\n", "listen: required"},
		{"bad upstream", "services:\n  a: {listen: ':1', upstream: 'a:1', lifecycle: {driver: none}}\n", "not an http(s) URL"},
		{"duplicate listen", svc + "  b:\n    listen: \":8001\"\n    upstream: \"http://b:1\"\n    lifecycle: {driver: none}\n", "already used by services.a"},
		{"listen clashes with admin", "admin: {listen: ':9400'}\n" + strings.Replace(svc, ":8001", ":9400", 1), "already used by admin.listen"},
		{"bad priority", svc + "    priority: urgent\n", `"urgent"`},
		{"bad unload scalar", svc + "    unload: [kill]\n", `"kill"`},
		{"stop with driver none", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, unload: [stop]}\n", "not possible with driver none"},
		{"unload path", svc + "    unload: [{http: {path: free}}]\n", "must start with /"},
		{"probe bad expr", svc + "    busy: {probe: {path: /queue, expr: \"(.a |\"}}\n", "busy.probe: expr:"},
		{"probe without expr", svc + "    busy: {probe: {path: /queue}}\n", "expr: required"},
		{"probe timeout zero", svc + "    busy: {probe: {path: /queue, expr: .a, timeout: 0}}\n", "busy.probe: timeout: must be positive"},
		{"loaded probe timeout", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: {http: {path: /x}}, loaded: {probe: {path: /p, expr: '[]', timeout: 5s}}}}\n", "loaded.probe.timeout: not supported"},
		{"models key", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: model, unload: {http: {path: /x}}}}\n", "want json:<path>"},
		{"models unload stop", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: stop}}\n", "http action is required"},
		{"keep_loaded word", svc + "    keep_loaded: sometimes\n", "keep_loaded: want true, false or a mapping"},
		{"keep_loaded unknown key", svc + "    keep_loaded: {after: 1m}\n", "field after not found"},
		{"keep_loaded with idle stop", svc + "    keep_loaded: true\n    idle_stop_after: 90m\n", "keep_loaded: cannot be combined with idle_stop_after"},
		{"keep_loaded settle", svc + "    keep_loaded: {settle: -1s}\n", "settle: must not be negative"},
		{"keep_loaded vram", svc + "    keep_loaded: {vram_mib: -1}\n", "keep_loaded: vram_mib: must not be negative"},
		{"keep_loaded empty warm", svc + "    keep_loaded: {warm: {}}\n", "warm: set either http or exec"},
		{"keep_loaded both warms", svc + "    keep_loaded: {warm: {exec: [a], http: {path: /w}}}\n", "warm: set either http or exec"},
		{"keep_loaded warm path", svc + "    keep_loaded: {warm: {http: {path: w}}}\n", "warm: http.path: must start with /"},
		{"keep_loaded exec driver", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: systemd, unit: u}, keep_loaded: {warm: {exec: [a]}}}\n", "exec: needs driver docker or compose"},
		{"keep_loaded with models", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, keep_loaded: true, models: {key: json:.model, unload: {http: {path: /x}}}}\n", "keep_loaded: not supported together with models"},
		{"negative vram", svc + "    vram_mib: -1\n", "must not be negative"},
		{"empty passthrough matcher", svc + "    passthrough: [{}]\n", "passthrough[0]: needs method, path or both"},
		{"passthrough path", svc + "    passthrough: [{path: history}]\n", "passthrough[0].path: must start with /"},
		{"passthrough method", svc + "    passthrough: [{method: FETCH}]\n", `passthrough[0].method "FETCH"`},
		{"none hint container and unit", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none, container: c, unit: u}}\n", "not both"},
		{"none hint user without unit", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none, user: true}}\n", "user needs unit"},
		{"none with start", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none, start: s}}\n", "only container or unit"},
		{"models tags path", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: {http: {path: /x}}, tags: api/tags}}\n", "models.tags: must start with /"},
		{"models show path", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: {http: {path: /x}}, tags: /api/tags, show: api/show}}\n", "models.show: must start with /"},
		{"models show without tags", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: {http: {path: /x}}, show: /api/show}}\n", "models.show: needs models.tags"},
		{"models context length", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: {http: {path: /x}}, context_length: -1}}\n", "models.context_length: must not be negative"},
		{"models kv cache type", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: {http: {path: /x}}, kv_cache_type: q5_1}}\n", "models.kv_cache_type"},
		{"passthrough unknown key", svc + "    passthrough: [{prefix: /x}]\n", "field prefix not found"},
		{"profiles key", svc + "    profiles: {key: .a, rules: [{name: q, vram_mib: 1, within: [x]}]}\n", "profiles.key"},
		{"profiles empty form field", svc + "    profiles: {key: 'form:', rules: [{name: q, vram_mib: 1, within: [x]}]}\n", "profiles.key:"},
		{"profiles bad expr", svc + "    profiles: {key: 'json:[', rules: [{name: q, vram_mib: 1, within: [x]}]}\n", "profiles.key:"},
		{"profiles no rules", svc + "    profiles: {key: json:.a}\n", "at least one rule"},
		{"profiles rule name", svc + "    profiles: {key: json:.a, rules: [{vram_mib: 1, within: [x]}]}\n", "rules[0].name: required"},
		{"profiles duplicate name", svc + "    profiles: {key: json:.a, rules: [{name: q, vram_mib: 1, within: [x]}, {name: q, vram_mib: 1, within: [y]}]}\n", "used twice"},
		{"profiles vram", svc + "    profiles: {key: json:.a, rules: [{name: q, within: [x]}]}\n", "vram_mib: must be positive"},
		{"profiles within", svc + "    profiles: {key: json:.a, rules: [{name: q, vram_mib: 1}]}\n", "within: at least one value"},
		{"profiles idle without jobs", svc + "    profiles: {key: json:.a, idle_mib: 1024, rules: [{name: q, vram_mib: 1, within: [x]}]}\n", "idle_mib: needs profiles.jobs"},
		{"profiles jobs path", svc + "    profiles: {key: json:.a, jobs: [{path: prompt}], rules: [{name: q, vram_mib: 1, within: [x]}]}\n", "jobs[0].path: must start with /"},
		{"profiles with models", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: {http: {path: /x}}}, profiles: {key: json:.a, rules: [{name: q, vram_mib: 1, within: [x]}]}}\n", "not supported together with models"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			if err == nil {
				t.Fatalf("no error, want one containing %q", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v\nwant it to contain %q", err, tt.want)
			}
		})
	}
}

func TestNoneAttributionHint(t *testing.T) {
	c, err := Parse([]byte(`
services:
  ollama:
    listen: ":1"
    upstream: "http://a:1"
    lifecycle: { driver: none, container: ollama-ollama-1 }
    models: { key: json:.model, unload: {http: {path: /x}}, tags: /api/tags, show: /api/show, context_length: 32768, kv_cache_type: q8_0 }
  vllm:
    listen: ":2"
    upstream: "http://a:2"
    lifecycle: { driver: none, unit: vllm.service, user: true }
`))
	if err != nil {
		t.Fatal(err)
	}
	if l := c.Services["ollama"].Lifecycle; l.Container != "ollama-ollama-1" {
		t.Errorf("ollama lifecycle %+v", l)
	}
	if l := c.Services["vllm"].Lifecycle; l.Unit != "vllm.service" || !l.User {
		t.Errorf("vllm lifecycle %+v", l)
	}
	if got := c.Services["ollama"].Models.Tags; got != "/api/tags" {
		t.Errorf("models.tags = %q", got)
	}
	if m := c.Services["ollama"].Models; m.Show != "/api/show" || m.ContextLength != 32768 || m.KVCacheType != "q8_0" {
		t.Errorf("models show %q, context_length %d, kv_cache_type %q", m.Show, m.ContextLength, m.KVCacheType)
	}
}

func TestUnloadDefaultMethod(t *testing.T) {
	c, err := Parse([]byte(`
services:
  a:
    listen: ":1"
    upstream: "http://a:1"
    lifecycle: { driver: none }
    unload: [{http: {path: /free}}]
`))
	if err != nil {
		t.Fatal(err)
	}
	if m := c.Services["a"].Unload[0].HTTP.Method; m != "POST" {
		t.Errorf("method = %q, want POST", m)
	}
}

func TestPassthrough(t *testing.T) {
	c, err := Parse([]byte(`
services:
  probe_default:
    listen: ":1"
    upstream: "http://a:1"
    lifecycle: { driver: none }
    busy: { probe: { path: /queue, expr: .busy } }
  probe_off:
    listen: ":2"
    upstream: "http://a:1"
    lifecycle: { driver: none }
    busy: { probe: { path: /queue, expr: .busy } }
    passthrough: []
  sync_default:
    listen: ":3"
    upstream: "http://a:1"
    lifecycle: { driver: none }
  explicit:
    listen: ":4"
    upstream: "http://a:1"
    lifecycle: { driver: none }
    passthrough: [{method: get}, {path: /history}, {method: POST, path: /api/show}]
`))
	if err != nil {
		t.Fatal(err)
	}
	match := func(svc, method, path string) bool {
		for _, m := range c.Services[svc].Passthrough {
			if m.Match(method, path) {
				return true
			}
		}
		return false
	}
	tests := []struct {
		svc, method, path string
		want              bool
	}{
		{"probe_default", "GET", "/history/abc", true},
		{"probe_default", "HEAD", "/", true},
		{"probe_default", "POST", "/prompt", false},
		{"probe_off", "GET", "/history", false},
		{"sync_default", "GET", "/v1/models", false},
		{"explicit", "GET", "/anything", true},
		{"explicit", "PUT", "/history/1", true},
		{"explicit", "POST", "/api/show", true},
		{"explicit", "POST", "/api/generate", false},
		{"explicit", "HEAD", "/", false},
	}
	for _, tt := range tests {
		if got := match(tt.svc, tt.method, tt.path); got != tt.want {
			t.Errorf("%s %s %s: passthrough = %v, want %v", tt.svc, tt.method, tt.path, got, tt.want)
		}
	}
	if p := c.Services["probe_off"].Passthrough; p == nil || len(p) != 0 {
		t.Errorf("explicit empty list = %#v, want empty and not replaced by the default", p)
	}
	if p := c.Services["explicit"].Passthrough[0].Method; p != "GET" {
		t.Errorf("method = %q, want upper-cased GET", p)
	}
}

func TestProbeTimeout(t *testing.T) {
	c, err := Parse([]byte(`
services:
  a:
    listen: ":1"
    upstream: "http://a:1"
    lifecycle: { driver: docker, container: a }
    busy: { probe: { path: /v1/stats, expr: '.n > 0', timeout: 60s } }
`))
	if err != nil {
		t.Fatal(err)
	}
	if d := c.Services["a"].Busy.Probe.Timeout.Duration; d != time.Minute {
		t.Errorf("timeout = %v, want 1m", d)
	}
}

func TestProfiles(t *testing.T) {
	c, err := Parse([]byte(`
services:
  comfyui:
    listen: ":8188"
    upstream: "http://c:8188"
    lifecycle: { driver: docker, container: c }
    vram_mib: 23400
    profiles:
      key: 'json:[.prompt[]?.inputs[]? | strings]'
      rules:
        - { name: qwen-image-2.1, vram_mib: 10000, within: [a.safetensors, b.safetensors] }
`))
	if err != nil {
		t.Fatal(err)
	}
	p := c.Services["comfyui"].Profiles
	if p == nil || len(p.Rules) != 1 || p.Rules[0].VRAMMiB != 10000 || len(p.Rules[0].Within) != 2 {
		t.Fatalf("profiles = %+v", p)
	}
}

func TestIdleOnlyProfilesAndWhenStopped(t *testing.T) {
	c, err := Parse([]byte(`
services:
  ui:
    listen: ":8188"
    upstream: "http://c:8188"
    lifecycle: { driver: docker, container: c }
    vram_mib: 16000
    profiles:
      jobs: [{ method: post, path: /run }]
      idle_mib: 600
    when_stopped:
      - { method: get, path: /queue, body: '{"queue_running":[],"queue_pending":[]}' }
      - { method: get, path: /status, status: 204 }
`))
	if err != nil {
		t.Fatal(err)
	}
	s := c.Services["ui"]
	if s.Profiles == nil || s.Profiles.IdleMiB != 600 || len(s.Profiles.Rules) != 0 || s.Profiles.Jobs[0].Method != "POST" {
		t.Fatalf("profiles = %+v", s.Profiles)
	}
	if len(s.WhenStopped) != 2 {
		t.Fatalf("when_stopped = %+v", s.WhenStopped)
	}
	if ws := s.WhenStopped[0]; ws.Method != "GET" || ws.Status != 200 || ws.ContentType != "application/json" {
		t.Fatalf("when_stopped[0] = %+v", ws)
	}
	if ws := s.WhenStopped[1]; ws.Status != 204 || ws.ContentType != "" {
		t.Fatalf("when_stopped[1] = %+v", ws)
	}
	// Invalid when_stopped entries fail validation.
	for name, bad := range map[string]string{
		"empty":      "when_stopped: [{}]",
		"bad path":   "when_stopped: [{path: queue}]",
		"bad status": "when_stopped: [{path: /queue, status: 999}]",
		"bad method": "when_stopped: [{method: BOGUS, path: /queue}]",
	} {
		_, err := Parse([]byte("services:\n  a:\n    listen: ':1'\n    upstream: 'http://a:1'\n    lifecycle: {driver: none}\n    " + bad + "\n"))
		if err == nil {
			t.Errorf("%s: want error, got nil", name)
		}
	}
}

func TestNoDeadlineByDefault(t *testing.T) {
	svc := "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}}\n"
	for name, y := range map[string]string{
		"omitted":            svc,
		"explicit zero":      "defaults: {queue_timeout: 0}\n" + svc,
		"service zero":       "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, queue_timeout: 0s}\n",
		"hour start and cap": "defaults: {start_timeout: 1h, queue_timeout: 1h}\n" + svc,
	} {
		c, err := Parse([]byte(y))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		a := c.Services["a"]
		wantQ := time.Duration(0)
		if name == "hour start and cap" {
			wantQ = time.Hour
		}
		if a.QueueTimeout.Duration != wantQ {
			t.Errorf("%s: queue_timeout = %v, want %v", name, a.QueueTimeout.Duration, wantQ)
		}
		if a.StartTimeout.Duration != DefaultStartTimeout || DefaultStartTimeout < time.Hour {
			t.Errorf("%s: start_timeout = %v, want guard of at least 1h", name, a.StartTimeout.Duration)
		}
	}
}
