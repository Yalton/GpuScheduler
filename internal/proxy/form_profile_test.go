package proxy

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gpusched/internal/config"
	"gpusched/internal/profiles"
	"gpusched/internal/sched"
)

// gpusched-j2w: trial jobs at a resolution the service no longer accepts left
// a learned peak of 22650 MiB. With the deployed rules, a job that names its
// resolution reserves that resolution's peak: the idle dictation model stays
// loaded and can run beside the job, unless long clips raised its own learned
// peak above what is left. Without the field, the service's own peak holds and
// the dictation model makes room. The sizes are those seen on mlbox in
// December 2026 and January 2027; the idle Ollama server holds 432 MiB or none.
func TestDeployedTrellisJobKeepsDictationLoaded(t *testing.T) {
	c, err := config.Load("../../deploy/mlbox/gpusched.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, resolution string
		ollama, parakeet int // held by the Ollama server; parakeet's learned peak
		evicts, dictates bool
	}{
		{"512", "512", 432, 3198, false, true},
		{"1024", "1024", 432, 3198, false, true},
		{"1024 after long clips", "1024", 0, 7160, false, true},
		{"1024 after long clips, Ollama holds memory", "1024", 432, 7160, false, false},
		{"1024 after a very long clip", "1024", 0, 9266, false, false},
		{"no resolution", "", 432, 3198, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			snap := sched.VRAMSnapshot{TotalMiB: 24564, ForeignMiB: 534, UsedMiB: map[string]int{"ollama": tc.ollama, "parakeet": 3198}}
			use := func(unit string, mib int) {
				mu.Lock()
				defer mu.Unlock()
				snap.UsedMiB[unit] = mib
			}
			var unloads atomic.Int32
			b := sched.NewBroker(sched.Options{
				ReserveMiB: c.GPU.ReserveMiB,
				Units: []sched.UnitConfig{
					{Name: "ollama", VRAMMiB: 600, Pin: true},
					{Name: "parakeet", VRAMMiB: 7000},
					{Name: "trellis", VRAMMiB: c.Services["trellis"].VRAMMiB},
				},
				View: &dynView{mu: &mu, snap: &snap},
				Controls: map[string]sched.Control{
					"parakeet": funcControlUnload{unload: func(context.Context) error {
						unloads.Add(1)
						use("parakeet", 0)
						return nil
					}},
					"trellis": funcControl{start: func(context.Context) error { use("trellis", 500); return nil }},
				},
			})
			t.Cleanup(b.Close)
			b.SetRunning("ollama", true)
			b.SetRunning("parakeet", true)
			b.SetLearnedPeak("trellis", 22650)
			b.SetLearnedPeak("parakeet", tc.parakeet)

			dictated := false
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if v := r.FormValue("resolution"); v != tc.resolution {
					t.Errorf("upstream got resolution %q, want %q", v, tc.resolution)
				}
				if tc.evicts {
					return
				}
				// Dictation while the job runs.
				ctx, cancel := context.WithTimeout(r.Context(), time.Second)
				defer cancel()
				if tk, err := b.Admit(ctx, sched.Request{Service: "parakeet", Priority: config.Interactive}); err == nil {
					dictated = true
					tk.Release()
				}
			}))
			t.Cleanup(up.Close)
			svc := *c.Services["trellis"]
			svc.UpstreamURL, _ = url.Parse(up.URL)
			m, err := profiles.New(svc.Profiles)
			if err != nil {
				t.Fatal(err)
			}
			p := httptest.NewServer(New(&svc, b, slog.New(slog.DiscardHandler), WithProfiles(m)))
			t.Cleanup(p.Close)

			var body bytes.Buffer
			w := multipart.NewWriter(&body)
			if tc.resolution != "" {
				w.WriteField("resolution", tc.resolution)
			}
			f, _ := w.CreateFormFile("image", "a.png")
			io.WriteString(f, "png")
			w.Close()
			resp, err := http.Post(p.URL+"/v1/image-to-3d", w.FormDataContentType(), &body)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status %d", resp.StatusCode)
			}
			if got := unloads.Load() > 0; got != tc.evicts {
				t.Errorf("dictation model unloaded: %v, want %v", got, tc.evicts)
			}
			if dictated != tc.dictates {
				t.Errorf("dictation ran beside the job: %v, want %v", dictated, tc.dictates)
			}
		})
	}
}
