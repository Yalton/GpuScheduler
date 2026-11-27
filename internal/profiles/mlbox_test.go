package profiles

import (
	"testing"

	"gpusched/internal/config"
)

// The deployed mlbox config's ComfyUI rule matches the real Qwen-Image 2.1
// workflow and nothing with another model file.
func TestMlboxConfigQwenRule(t *testing.T) {
	c, err := config.Load("../../deploy/mlbox/gpusched.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(c.Services["comfyui"].Profiles)
	if err != nil {
		t.Fatal(err)
	}
	if peak, name := m.FromJSON([]byte(qwenWorkflow)); peak != 10000 || name != "qwen-image-2.1" {
		t.Fatalf("qwen workflow: %d %q", peak, name)
	}
	wan := `{"prompt":{"1":{"inputs":{"unet_name":"wan2.2_ti2v_5B_fp16.safetensors"}},"2":{"inputs":{"vae_name":"qwen_image_2.1_vae_bf16.safetensors"}}}}`
	if peak, _ := m.FromJSON([]byte(wan)); peak != 0 {
		t.Fatalf("wan workflow: peak %d, want 0", peak)
	}
}
