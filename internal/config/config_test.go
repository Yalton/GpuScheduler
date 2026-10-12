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
	if w.QueueTimeout.Duration != 35*time.Second {
		t.Errorf("whisper queue_timeout = %v, want 35s", w.QueueTimeout)
	}
	if w.IdleStopAfter.Duration != 30*time.Minute || w.StartTimeout.Duration != DefaultStartTimeout || w.Busy.Grace.Duration != DefaultBusyGrace {
		t.Errorf("whisper defaults not applied: idle=%v start=%v grace=%v", w.IdleStopAfter, w.StartTimeout, w.Busy.Grace)
	}
	if w.UpstreamURL == nil || w.UpstreamURL.Host != "whisper-api:8000" {
		t.Errorf("whisper upstream url = %v", w.UpstreamURL)
	}

	cu := c.Services["comfyui"]
	if cu.Busy.Probe == nil || cu.Busy.Probe.Path != "/queue" || cu.Busy.Probe.Interval.Duration != time.Second {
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
		{"no driver", "services:\n  a: {listen: ':1', upstream: 'http://a:1'}\n", "driver: required"},
		{"unknown driver", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: k8s}}\n", `driver "k8s"`},
		{"docker without container", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: docker}}\n", "needs container"},
		{"compose without service", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: compose, file: f}}\n", "needs service"},
		{"command without stop", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: command, start: s}}\n", "needs stop"},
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
		{"models key", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: model, unload: {http: {path: /x}}}}\n", "want json:<path>"},
		{"models unload stop", "services:\n  a: {listen: ':1', upstream: 'http://a:1', lifecycle: {driver: none}, models: {key: json:.model, unload: stop}}\n", "http action is required"},
		{"negative vram", svc + "    vram_mib: -1\n", "must not be negative"},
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
