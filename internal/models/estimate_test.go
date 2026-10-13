package models

import (
	"context"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"gpusched/internal/sched"
)

// Real /api/show replies and /api/tags file sizes from mlbox (Ollama 0.32.12,
// 2026-10-12). Real VRAM: qwen3:14b size_vram 13708 MiB at ctx 32768 (8423
// MiB weights + 5120 KV + 328 compute in CUDA, per the runner log);
// mxbai-embed-large about 590 MiB (577 weights + 13 compute in CUDA, no KV
// cache: BERT is not causal).
const (
	qwen3File    = 9276198565
	qwen3Real    = 13708
	mxbaiFile    = 669615493
	mxbaiReal    = 590
	mlboxContext = 32768
)

func readShow(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func within(got, want int, frac float64) bool {
	d := float64(got - want)
	return d <= frac*float64(want) && -d <= frac*float64(want)
}

func TestEstimateFromShow(t *testing.T) {
	qwen3, mxbai := readShow(t, "show-qwen3-14b.json"), readShow(t, "show-mxbai-embed-large.json")
	tests := []struct {
		name   string
		file   int64
		show   []byte
		ctx    int
		kv     string
		want   int // exact
		real   int // within 10%, if set
		reason string
	}{
		{"qwen3 at mlbox's context", qwen3File, qwen3, mlboxContext, "", 8847 + 5120, qwen3Real, "40 blocks x 32768 x 8 heads x 256 x 2 B = 5120 MiB"},
		{"qwen3, server context unknown", qwen3File, qwen3, 0, "", 8847 + 5120, qwen3Real, "context_length 40960 capped at 32768"},
		{"qwen3 at 4096", qwen3File, qwen3, 4096, "", 8847 + 640, 0, ""},
		{"qwen3 above its context_length", qwen3File, qwen3, 131072, "", 8847 + 6400, 0, "capped at 40960"},
		{"qwen3 q8_0", qwen3File, qwen3, mlboxContext, "q8_0", 8847 + 2720, 0, ""},
		{"qwen3 q4_0", qwen3File, qwen3, mlboxContext, "q4_0", 8847 + 1440, 0, ""},
		{"mxbai", mxbaiFile, mxbai, mlboxContext, "", 639, mxbaiReal, "num_ctx 512, not causal: no KV cache"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := EstimateFromShow(tt.file, tt.show, tt.ctx, tt.kv)
			if !ok || got != tt.want {
				t.Errorf("EstimateFromShow = %d, %v; want %d (%s)", got, ok, tt.want, tt.reason)
			}
			if tt.real > 0 && !within(got, tt.real, 0.10) {
				t.Errorf("estimate %d is not within 10%% of the real %d MiB", got, tt.real)
			}
		})
	}
	// The old estimate was 15% low for qwen3:14b.
	if within(EstimateMiB(qwen3File), qwen3Real, 0.10) {
		t.Errorf("EstimateMiB(qwen3) = %d: expected the file-size formula to be off by more than 10%%", EstimateMiB(qwen3File))
	}
}

func TestEstimateFromShowNumCtxWinsOverServer(t *testing.T) {
	show := []byte(`{"parameters":"num_ctx 8192\ntemperature 0.6","model_info":{"general.architecture":"llama",
		"llama.block_count":32,"llama.attention.head_count":32,"llama.attention.head_count_kv":8,"llama.embedding_length":4096,"llama.context_length":131072}}`)
	// 32 x 8192 x 8 x (128+128) x 2 B = 1024 MiB; key/value length from 4096/32.
	if got, ok := EstimateFromShow(4<<30, show, 32768, ""); !ok || got != 4096+1024 {
		t.Errorf("got %d, %v; want %d", got, ok, 4096+1024)
	}
}

func TestEstimateFromShowFallback(t *testing.T) {
	for name, show := range map[string]string{
		"not json":        `nope`,
		"no model_info":   `{"details":{"format":"gguf"},"model_info":{}}`,
		"no architecture": `{"model_info":{"llama.block_count":32}}`,
		"no block_count":  `{"model_info":{"general.architecture":"llama","llama.attention.head_count":32,"llama.embedding_length":4096}}`,
		"no head_count":   `{"model_info":{"general.architecture":"llama","llama.block_count":32,"llama.embedding_length":4096}}`,
		"no value length": `{"model_info":{"general.architecture":"gemma3n","gemma3n.block_count":30,"gemma3n.attention.head_count":8,"gemma3n.attention.head_count_kv":null,"gemma3n.attention.key_length":256}}`,
	} {
		if got, ok := EstimateFromShow(4<<30, []byte(show), 32768, ""); ok {
			t.Errorf("%s: got %d, ok; want a fallback", name, got)
		}
	}
	if _, ok := EstimateFromShow(0, readShow(t, "show-qwen3-14b.json"), 32768, ""); ok {
		t.Error("no file size: want a fallback")
	}
}

// With models.show, the tracker's first estimate for a model never loaded
// comes from /api/show; a model whose reply lacks the fields (the fake's
// default), or a failing /api/show, falls back to the file-size formula.
func TestTrackerEstimateUsesShow(t *testing.T) {
	fake, up := newFakeOllama(t, map[string]int{"qwen3:14b": 14400, "phi4:latest": 9000, "mxbai-embed-large:latest": 1100})
	fake.show = map[string][]byte{"qwen3:14b": readShow(t, "show-qwen3-14b.json"), "mxbai-embed-large:latest": readShow(t, "show-mxbai-embed-large.json")}
	fake.tagBytes = map[string]int64{"qwen3:14b": qwen3File, "mxbai-embed-large:latest": mxbaiFile}
	cfg := ollamaConfig(t, up.URL, "      tags: /api/tags\n      show: /api/show\n      context_length: 32768\n")
	svc := cfg.Services["ollama"]
	svc.Models.VRAMMiB = nil // all three never loaded
	est := map[string]int{}
	tr, err := New(svc, Options{TagsRefresh: time.Millisecond, OnUnit: func(unit string, mib int) { est[unit] = mib }})
	if err != nil {
		t.Fatal(err)
	}
	tr.Attach(unitsFunc(func(sched.UnitConfig) {}))
	lookup := func(model string) {
		t.Helper()
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "/api/generate", strings.NewReader(`{"model":"`+model+`"}`))
		if got, unknown := tr.Lookup(req); unknown || got == "" {
			t.Fatalf("%s: unit %q, unknown %v", model, got, unknown)
		}
	}
	for _, m := range []string{"qwen3:14b", "phi4", "mxbai-embed-large"} {
		lookup(m)
	}
	if est["ollama/qwen3:14b"] != 8847+5120 {
		t.Errorf("qwen3:14b estimate %d, want %d from /api/show", est["ollama/qwen3:14b"], 8847+5120)
	}
	if est["ollama/mxbai-embed-large"] != 639 {
		t.Errorf("mxbai estimate %d, want 639 from /api/show", est["ollama/mxbai-embed-large"])
	}
	if want := EstimateMiB(int64(9000) << 20 * 3 / 4); est["ollama/phi4"] != want {
		t.Errorf("phi4 estimate %d, want the file-size fallback %d", est["ollama/phi4"], want)
	}

	// /api/show down: the file-size formula.
	fake.mu.Lock()
	fake.showDown = true
	fake.sizes["llama3:8b"] = 7500
	fake.mu.Unlock()
	start := time.Now()
	lookup("llama3:8b")
	if want := EstimateMiB(int64(7500) << 20 * 3 / 4); est["ollama/llama3:8b"] != want {
		t.Errorf("llama3:8b estimate %d with /api/show down, want %d", est["ollama/llama3:8b"], want)
	}
	if d := time.Since(start); d > 4*time.Second {
		t.Errorf("fallback took %v", d)
	}
}
