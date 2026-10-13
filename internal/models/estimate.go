package models

import (
	"encoding/json"
	"strconv"
	"strings"
)

// MaxDefaultContext caps the context the Show estimate assumes when neither
// the model's num_ctx nor models.context_length says what the server will
// use: the model's own context_length can be 128k tokens or more, far beyond
// what a server picks by default.
const MaxDefaultContext = 32768

// ShowOverheadMiB is the fixed part of the Show estimate on top of the
// weights file and the KV cache. Calibrated on mlbox (Ollama 0.32) to 0: the
// file holds tensors the runner keeps in host memory (qwen3:14b: 417 MiB,
// mxbai-embed-large: 61 MiB), which already cover its CUDA compute buffer
// (328 and 13 MiB). Weights + KV cache come out at 13967 MiB for qwen3:14b
// (size_vram 13708 to 13872 at ctx 32768) and 639 MiB for mxbai-embed-large
// (about 590 in CUDA buffers).
const ShowOverheadMiB = 0

// EstimateFromShow estimates the VRAM of a model never loaded from its file
// size (/api/tags) and its /api/show reply: the weights file, plus the KV cache
// for the context the server will use, plus ShowOverheadMiB (gpusched-c8d).
//
// The KV cache is block_count × context × head_count_kv × (key_length +
// value_length) elements of kvType (f16 when empty; q8_0, q4_0), read from
// model_info under the model's general.architecture. head_count_kv defaults
// to head_count, and key and value lengths to embedding_length / head_count.
// A non-causal model (attention.causal false: BERT embedders) has none. The
// context is num_ctx from the model's parameters, else serverCtx (0:
// unknown), else the model's context_length capped at MaxDefaultContext; it
// is never above the model's context_length, as Ollama caps it there too.
//
// ok is false when the reply lacks the fields; the caller then falls back to
// EstimateMiB.
func EstimateFromShow(fileBytes int64, show []byte, serverCtx int, kvType string) (mib int, ok bool) {
	if fileBytes <= 0 {
		return 0, false
	}
	var r struct {
		Parameters string         `json:"parameters"`
		ModelInfo  map[string]any `json:"model_info"`
	}
	if json.Unmarshal(show, &r) != nil {
		return 0, false
	}
	arch, _ := r.ModelInfo["general.architecture"].(string)
	if arch == "" {
		return 0, false
	}
	num := func(key string) int {
		f, ok := r.ModelInfo[arch+"."+key].(float64)
		if !ok || f <= 0 {
			return 0
		}
		return int(f)
	}
	blocks, heads := num("block_count"), num("attention.head_count")
	kvHeads := num("attention.head_count_kv")
	if kvHeads == 0 {
		kvHeads = heads
	}
	keyLen, valLen := num("attention.key_length"), num("attention.value_length")
	if heads > 0 && num("embedding_length") > 0 {
		if keyLen == 0 {
			keyLen = num("embedding_length") / heads
		}
		if valLen == 0 {
			valLen = num("embedding_length") / heads
		}
	}
	if blocks == 0 || kvHeads == 0 || keyLen == 0 || valLen == 0 {
		return 0, false
	}

	trained := num("context_length")
	ctx := numCtx(r.Parameters)
	if ctx == 0 {
		ctx = serverCtx
	}
	if ctx == 0 {
		ctx = MaxDefaultContext
		if trained > 0 {
			ctx = min(trained, MaxDefaultContext)
		}
	}
	if trained > 0 {
		ctx = min(ctx, trained)
	}

	// Bytes per element, as a fraction: q8_0 and q4_0 store 32 values in 34
	// and 18 bytes.
	num32 := int64(64) // f16: 2 bytes
	switch kvType {
	case "q8_0":
		num32 = 34
	case "q4_0":
		num32 = 18
	}
	var kv int64
	if causal, isBool := r.ModelInfo[arch+".attention.causal"].(bool); !isBool || causal {
		kv = int64(blocks) * int64(ctx) * int64(kvHeads) * int64(keyLen+valLen) * num32 / 32
	}
	return int((fileBytes+kv+(1<<20)-1)>>20) + ShowOverheadMiB, true
}

// numCtx returns num_ctx from Ollama's /api/show "parameters" text (one
// "name value" per line), or 0.
func numCtx(params string) int {
	for _, line := range strings.Split(params, "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && f[0] == "num_ctx" {
			if n, err := strconv.Atoi(f[1]); err == nil && n > 0 {
				return n
			}
		}
	}
	return 0
}
