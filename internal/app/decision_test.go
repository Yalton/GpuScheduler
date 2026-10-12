package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gpusched/internal/busy"
	"gpusched/internal/config"
	"gpusched/internal/sched"
)

// Probe-failure rule (gpusched-j5m) with upgrades (gpusched-naq): a normal
// admission followed by a probe timeout makes the unit busy, a WebSocket
// admission does not.
func TestUpgradeAdmissionIsNotAJobForBusyProbe(t *testing.T) {
	for _, tc := range []struct {
		name     string
		upgrade  bool
		wantBusy bool
	}{{"job", false, true}, {"upgrade", true, false}} {
		t.Run(tc.name, func(t *testing.T) {
			var stall atomic.Bool
			var hits atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if stall.Load() {
					select {
					case <-time.After(time.Second):
					case <-r.Context().Done():
						return
					}
				}
				w.Write([]byte(`{"running":0}`))
			}))
			t.Cleanup(srv.Close)
			u, _ := url.Parse(srv.URL)
			svcs := map[string]*config.Service{"svc": {Name: "svc", UpstreamURL: u, Busy: config.Busy{Probe: &config.Probe{
				Path: "/s", Expr: `.running > 0`,
				Interval: &config.Duration{Duration: 10 * time.Millisecond},
				Timeout:  &config.Duration{Duration: 30 * time.Millisecond},
			}}}}
			var mu sync.Mutex
			var busyNow bool
			p, err := busy.New(context.Background(), svcs, busy.Options{Notify: func(_ string, b bool) {
				mu.Lock()
				busyNow = b
				mu.Unlock()
			}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(p.Close)
			a := &App{poller: p, metrics: newMetrics(func() sched.Status { return sched.Status{} })}
			p.SetLoaded("svc", true)
			eventually(t, "idle polls", func() bool { return hits.Load() >= 2 })

			a.onDecision(sched.Decision{Kind: sched.DecideAdmit, Unit: "svc", Upgrade: tc.upgrade})
			stall.Store(true)
			h := hits.Load()
			eventually(t, "timeouts", func() bool { return hits.Load() >= h+4 })
			mu.Lock()
			defer mu.Unlock()
			if busyNow != tc.wantBusy {
				t.Fatalf("busy = %v, want %v", busyNow, tc.wantBusy)
			}
		})
	}
}
