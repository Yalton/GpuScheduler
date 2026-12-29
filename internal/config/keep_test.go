package config

import (
	"testing"
	"time"
)

func TestKeepLoaded(t *testing.T) {
	parse := func(extra string) *Service {
		t.Helper()
		c, err := Parse([]byte("services:\n  a:\n    listen: ':1'\n    upstream: 'http://a:1'\n    lifecycle: {driver: docker, container: a}\n" + extra))
		if err != nil {
			t.Fatal(err)
		}
		return c.Services["a"]
	}
	for _, off := range []string{"", "    keep_loaded: false\n"} {
		if s := parse(off); s.KeepLoaded != nil || s.IdleStopAfter.Duration != DefaultIdleStopAfter {
			t.Errorf("%q: keep_loaded %+v, idle stop %v", off, s.KeepLoaded, s.IdleStopAfter)
		}
	}
	s := parse("    keep_loaded: true\n")
	if s.KeepLoaded == nil || s.KeepLoaded.Settle.Duration != DefaultKeepSettle {
		t.Fatalf("keep_loaded = %+v", s.KeepLoaded)
	}
	if s.IdleStopAfter.Duration != 0 {
		t.Errorf("idle stop %v, want none: the default must not stop a kept service", s.IdleStopAfter)
	}
	s = parse("    keep_loaded: { settle: 5s, vram_mib: 3500, warm: { http: { path: /warm } } }\n")
	if k := s.KeepLoaded; k.Settle.Duration != 5*time.Second || k.VRAMMiB != 3500 || k.Warm.HTTP.Method != "POST" {
		t.Errorf("keep_loaded = %+v, warm %+v", k, k.Warm.HTTP)
	}
}
