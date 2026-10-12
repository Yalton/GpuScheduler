package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"gpusched/internal/config"
	"gpusched/internal/sched"
)

func TestStatus(t *testing.T) {
	cfg, err := config.Load("../config/testdata/full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	h := Handler(sched.NewAdmitAll(cfg))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	if rec.Code != 200 {
		t.Fatalf("status code = %d", rec.Code)
	}
	var st sched.Status
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Services) != len(cfg.Services) || st.Services[0].Name != "comfyui" || st.Services[0].PeakMiB != 23500 {
		t.Errorf("services = %+v", st.Services)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/status", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /status = %d, want 405", rec.Code)
	}
}

type fakeUnloader struct{ err error }

func (f fakeUnloader) Unload(context.Context, string) error { return f.err }

func TestUnloadStatusCodes(t *testing.T) {
	cfg, err := config.Load("../config/testdata/full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		err  error
		want int
	}{
		{nil, 200},
		{sched.ErrBusy, 409},
		{sched.ErrNotLoaded, 409},
		{sched.ErrUnknownUnit, 404},
		{errors.New("docker down"), 502},
	} {
		h := New(Options{Scheduler: sched.NewAdmitAll(cfg), Unloader: fakeUnloader{tc.err}})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/services/comfyui/unload", nil))
		if rec.Code != tc.want {
			t.Errorf("err %v: status %d, want %d", tc.err, rec.Code, tc.want)
		}
	}
}

func TestStartAdmitsAndReleases(t *testing.T) {
	cfg, err := config.Load("../config/testdata/full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := sched.NewAdmitAll(cfg)
	rec := httptest.NewRecorder()
	New(Options{Scheduler: s}).ServeHTTP(rec, httptest.NewRequest("POST", "/services/comfyui/start", nil))
	if rec.Code != 200 {
		t.Fatalf("start = %d %s", rec.Code, rec.Body)
	}
	for _, st := range s.Status().Services {
		if st.InFlight != 0 {
			t.Errorf("%s in flight %d after start", st.Name, st.InFlight)
		}
	}
}
