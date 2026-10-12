#!/usr/bin/env bash
# One typical request per GPU service through the given ports. Runs on mlbox.
# Usage: smoke.sh [service...]   (default: all)
# Env: H (host, default 127.0.0.1), P_<SERVICE> port overrides.
# Secrets are read into variables and never printed.
set -u
H=${H:-127.0.0.1}
P_KOKORO=${P_KOKORO:-8880}; P_WHISPER=${P_WHISPER:-8001}; P_SPEAKER=${P_SPEAKER:-8060}
P_A1111=${P_A1111:-7860}; P_COMFYUI=${P_COMFYUI:-8188}; P_ACESTEP=${P_ACESTEP:-8002}
P_OLLAMA=${P_OLLAMA:-11434}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
WAV=/tmp/gpusched-smoke.wav

hdr() { grep -i '^x-gpu-wait-ms' "$1" | tr -d '\r' | awk '{print $2}'; }
report() { printf '%-8s http=%s wait_ms=%s %s\n' "$1" "$2" "${3:-none}" "$4"; }

kokoro() {
  local c; c=$(curl -s -m 200 -o "$WAV" -D "$T/h" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d '{"model":"kokoro","input":"Hello from the GPU scheduler. This is a short smoke test of speech.","voice":"af_bella","response_format":"wav"}' \
    "http://$H:$P_KOKORO/v1/audio/speech")
  report kokoro "$c" "$(hdr "$T/h")" "wav_bytes=$(stat -c %s "$WAV" 2>/dev/null)"
}

whisper() {
  [ -s "$WAV" ] || kokoro >/dev/null
  local tok; tok=$(grep -m1 '^AUTH_TOKEN=' ~/Documents/Docker/Whisper_API/.env | cut -d= -f2- | tr -d '"'"'")
  local c; c=$(curl -s -m 200 -o "$T/b" -D "$T/h" -w '%{http_code}' -H "Authorization: Bearer $tok" \
    -F "file=@$WAV" -F model=whisper-1 "http://$H:$P_WHISPER/v1/audio/transcriptions/")
  unset tok
  report whisper "$c" "$(hdr "$T/h")" "text=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("text","")[:70])' "$T/b" 2>/dev/null)"
}

speaker() {
  [ -s "$WAV" ] || kokoro >/dev/null
  local key; key=$(grep -m1 '^SPEAKER_INFERENCE_API_KEY=' ~/.config/slop-suite/speaker-inference.env | cut -d= -f2- | tr -d '"'"'")
  local c; c=$(curl -s -m 200 -o "$T/b" -D "$T/h" -w '%{http_code}' -H "Authorization: Bearer $key" \
    -F "audio=@$WAV" "http://$H:$P_SPEAKER/diarize")
  unset key
  report speaker "$c" "$(hdr "$T/h")" "body=$(head -c 120 "$T/b")"
}

a1111() {
  local c; c=$(curl -s -m 300 -o "$T/b" -D "$T/h" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d '{"prompt":"a red balloon in a blue sky","steps":20,"width":512,"height":512}' \
    "http://$H:$P_A1111/sdapi/v1/txt2img")
  report a1111 "$c" "$(hdr "$T/h")" "images=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["images"]))' "$T/b" 2>/dev/null)"
}

comfyui() {
  local wf=~/Documents/Docker/Wan2.2-TI2V-5B/workflows/ti2v-5b-smoke.json
  local c; c=$(curl -s -m 300 -o "$T/b" -D "$T/h" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "{\"prompt\": $(cat "$wf")}" "http://$H:$P_COMFYUI/prompt")
  local w; w=$(hdr "$T/h")
  local id; id=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["prompt_id"])' "$T/b" 2>/dev/null)
  [ -n "$id" ] || { report comfyui "$c" "$w" "submit failed: $(head -c 200 "$T/b")"; return; }
  local t0=$SECONDS st=""
  while [ $((SECONDS - t0)) -lt 300 ]; do
    sleep 3
    st=$(curl -s -m 20 "http://$H:$P_COMFYUI/history/$id" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(next(iter(d.values()))["status"]["status_str"] if d else "")' 2>/dev/null)
    [ -n "$st" ] && break
  done
  report comfyui "$c" "$w" "prompt=$id status=${st:-timeout} job_s=$((SECONDS - t0))"
}

acestep() {
  local c; c=$(curl -s -m 300 -o "$T/b" -D "$T/h" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d '{"prompt":"calm solo piano, slow tempo","lyrics":"[inst]","audio_duration":15,"thinking":false}' \
    "http://$H:$P_ACESTEP/release_task")
  local w; w=$(hdr "$T/h")
  local id; id=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["data"]["task_id"])' "$T/b" 2>/dev/null)
  [ -n "$id" ] || { report acestep "$c" "$w" "submit failed: $(head -c 200 "$T/b")"; return; }
  local t0=$SECONDS st=0
  while [ $((SECONDS - t0)) -lt 400 ]; do
    sleep 5
    st=$(curl -s -m 20 -H 'Content-Type: application/json' -d "{\"task_id_list\":[\"$id\"]}" "http://$H:$P_ACESTEP/query_result" \
      | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"][0]["status"])' 2>/dev/null)
    [ "$st" = 1 ] || [ "$st" = 2 ] && break
  done
  report acestep "$c" "$w" "task=$id status=$st (1=ok 2=failed) job_s=$((SECONDS - t0))"
}

ollama() {
  local c; c=$(curl -s -m 30 -o "$T/b" -D "$T/h" -w '%{http_code}' "http://$H:$P_OLLAMA/api/tags")
  report ollama-tags "$c" "$(hdr "$T/h")" "models=$(python3 -c 'import json,sys; print([m["name"] for m in json.load(open(sys.argv[1]))["models"]])' "$T/b" 2>/dev/null)"
  c=$(curl -s -m 200 -o "$T/b" -D "$T/h" -w '%{http_code}' \
    -d '{"model":"qwen3:14b","prompt":"Reply with the single word: ready","stream":false,"think":false,"options":{"num_predict":10}}' \
    "http://$H:$P_OLLAMA/api/generate")
  report ollama-gen "$c" "$(hdr "$T/h")" "response=$(python3 -c 'import json,sys; print(repr(json.load(open(sys.argv[1]))["response"][:40]))' "$T/b" 2>/dev/null)"
}

for s in "${@:-kokoro whisper speaker a1111 comfyui acestep ollama}"; do
  for x in $s; do "$x"; done
done
