package profiles

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"gpusched/internal/config"
)

// The ComfyUI key used on mlbox: every model file a workflow names.
const comfyKey = `json:[.prompt[]?.inputs? // {} | .[] | strings | select(test("\\.(safetensors|ckpt|pt|pth|bin|gguf|sft)$"))]`

func comfy(t *testing.T) *Matcher {
	t.Helper()
	m, err := New(&config.Profiles{Key: comfyKey, Rules: []config.Profile{{
		Name: "qwen-image-2.1", VRAMMiB: 10000,
		Within: []string{"qwen_image_2.1_int8_convrot.safetensors", "qwen3vl_8b_fp8_scaled.safetensors", "qwen_image_2.1_vae_bf16.safetensors"},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// The Qwen-Image 2.1 workflow from mlbox (2026-11-25), trimmed to its loaders.
const qwenWorkflow = `{"client_id":"x","prompt":{
 "1":{"class_type":"UNETLoader","inputs":{"unet_name":"qwen_image_2.1_int8_convrot.safetensors","weight_dtype":"default"}},
 "3":{"class_type":"CLIPLoader","inputs":{"clip_name":"qwen3vl_8b_fp8_scaled.safetensors","type":"qwen_image","device":"default"}},
 "4":{"class_type":"TextEncodeQwenImage21","inputs":{"clip":["3",0],"prompt":"a cat","resolution":1024}},
 "6":{"class_type":"KSampler","inputs":{"seed":1,"steps":25,"sampler_name":"euler","model":["1",0]}},
 "7":{"class_type":"VAELoader","inputs":{"vae_name":"qwen_image_2.1_vae_bf16.safetensors"}}}}`

func TestQwenWorkflowMatches(t *testing.T) {
	peak, name := comfy(t).FromJSON([]byte(qwenWorkflow))
	if peak != 10000 || name != "qwen-image-2.1" {
		t.Fatalf("got %d %q, want 10000 qwen-image-2.1", peak, name)
	}
}

func TestOtherWorkflowsGetServicePeak(t *testing.T) {
	m := comfy(t)
	for name, body := range map[string]string{
		"extra lora": strings.Replace(qwenWorkflow, `"7":`, `"8":{"class_type":"LoraLoader","inputs":{"lora_name":"style.safetensors"}},"7":`, 1),
		"wan":        `{"prompt":{"1":{"class_type":"UNETLoader","inputs":{"unet_name":"wan2.2_ti2v_5B_fp16.safetensors"}}}}`,
		"no models":  `{"prompt":{"1":{"class_type":"SaveImage","inputs":{"filename_prefix":"x"}}}}`,
		"not json":   `prompt=1`,
		"empty":      ``,
		"no prompt":  `{"client_id":"x"}`,
	} {
		if peak, _ := m.FromJSON([]byte(body)); peak != 0 {
			t.Errorf("%s: peak %d, want 0", name, peak)
		}
	}
}

func TestMatchLeavesBodyReadable(t *testing.T) {
	r := httptest.NewRequest("POST", "/prompt", strings.NewReader(qwenWorkflow))
	if peak, _ := comfy(t).Match(r); peak != 10000 {
		t.Fatalf("peak %d", peak)
	}
	b, _ := io.ReadAll(r.Body)
	if string(b) != qwenWorkflow {
		t.Fatal("body changed")
	}
}

func TestTooLargeBodyPassesThrough(t *testing.T) {
	m := comfy(t)
	m.limit = 10
	r := httptest.NewRequest("POST", "/prompt", strings.NewReader(qwenWorkflow))
	if peak, _ := m.Match(r); peak != 0 {
		t.Fatalf("peak %d, want 0", peak)
	}
	if b, _ := io.ReadAll(r.Body); string(b) != qwenWorkflow {
		t.Fatal("body changed")
	}
}

func TestBadKey(t *testing.T) {
	if _, err := New(&config.Profiles{Key: "json:[", Rules: []config.Profile{{Name: "a", VRAMMiB: 1, Within: []string{"x"}}}}); err == nil {
		t.Fatal("want error")
	}
}

func TestPeakJobsAndIdle(t *testing.T) {
	m, err := New(&config.Profiles{Key: comfyKey, IdleMiB: 1024,
		Jobs: []config.Matcher{{Method: "POST", Path: "/prompt"}, {Method: "POST", Path: "/api/prompt"}},
		Rules: []config.Profile{{Name: "qwen", VRAMMiB: 10000, Within: []string{
			"qwen_image_2.1_int8_convrot.safetensors", "qwen3vl_8b_fp8_scaled.safetensors", "qwen_image_2.1_vae_bf16.safetensors"}}}})
	if err != nil {
		t.Fatal(err)
	}
	wan := `{"prompt":{"1":{"inputs":{"unet_name":"wan.safetensors"}}}}`
	for _, tc := range []struct {
		method, path, body string
		light              bool
		peak               int
	}{
		{"POST", "/prompt", qwenWorkflow, false, 10000},
		{"POST", "/api/prompt", qwenWorkflow, false, 10000},
		{"POST", "/prompt", wan, false, 0},
		{"POST", "/upload/image", "x", false, 1024},
		{"POST", "/free", `{"unload_models":true}`, false, 1024},
		{"GET", "/queue", "", true, 1024},
		{"POST", "/prompt", qwenWorkflow, true, 1024}, // light or upgraded
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if got, _ := m.Peak(r, tc.light); got != tc.peak {
			t.Errorf("%s %s light=%v: peak %d, want %d", tc.method, tc.path, tc.light, got, tc.peak)
		}
	}
}

func TestIdleOnlyProfileWithoutKeyOrRules(t *testing.T) {
	m, err := New(&config.Profiles{
		Jobs:    []config.Matcher{{Method: "POST", Path: "/v1/image-to-3d"}},
		IdleMiB: 600,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, body string
		light              bool
		wantPeak           int
		wantName           string
	}{
		{"GET", "/healthz", "", true, 600, "idle"},
		{"GET", "/v1/info", "", false, 600, "idle"},
		{"POST", "/v1/unload", "", false, 600, "idle"},
		{"POST", "/v1/image-to-3d", "multipart-bytes", false, 0, ""},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		peak, name := m.Peak(r, tc.light)
		if peak != tc.wantPeak || name != tc.wantName {
			t.Errorf("%s %s light=%v: got (%d, %q), want (%d, %q)", tc.method, tc.path, tc.light, peak, name, tc.wantPeak, tc.wantName)
		}
		b, _ := io.ReadAll(r.Body)
		if string(b) != tc.body {
			t.Errorf("%s %s: body mutated", tc.method, tc.path)
		}
	}
}
