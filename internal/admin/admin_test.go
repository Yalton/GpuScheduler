package admin

import (
	"encoding/json"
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
