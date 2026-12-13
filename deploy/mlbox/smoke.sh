#!/usr/bin/env bash
# One typical request per GPU service through the given ports. Runs on the GPU host.
# Usage: smoke.sh [service...]   (default: all)
# Env: H (host, default 127.0.0.1), P_<SERVICE> port overrides, and the
# SMOKE_* paths below. Each SMOKE_* value comes from the environment, or else
# from deploy/mlbox/.env next to this script (see env.example):
#   SMOKE_WHISPER_ENV     env file holding AUTH_TOKEN for Whisper
#   SMOKE_SPEAKER_ENV     env file holding SPEAKER_INFERENCE_API_KEY
#   SMOKE_COMFY_WORKFLOW  ComfyUI API-format workflow JSON to submit
# A check whose variable is unset prints "skipped". Exits 1 if any request
# got a non-2xx answer or a configured file could not be read.
# Secrets are read into variables and never printed.
set -u
H=${H:-127.0.0.1}
P_KOKORO=${P_KOKORO:-8880}; P_WHISPER=${P_WHISPER:-8001}; P_SPEAKER=${P_SPEAKER:-8060}
P_COMFYUI=${P_COMFYUI:-8188}; P_ACESTEP=${P_ACESTEP:-8002}
P_OLLAMA=${P_OLLAMA:-11434}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
WAV=$T/smoke.wav
FAILED=0

# Read KEY=value from an env file without sourcing it (no code runs from it).
env_value() { grep -m1 "^$1=" "$2" 2>/dev/null | cut -d= -f2- | tr -d '"'"'"; }

ENV_FILE=${SMOKE_ENV_FILE:-$(dirname "$0")/.env}
for v in SMOKE_WHISPER_ENV SMOKE_SPEAKER_ENV SMOKE_COMFY_WORKFLOW; do
  if [ -z "${!v:-}" ] && [ -r "$ENV_FILE" ]; then
    printf -v "$v" '%s' "$(env_value "$v" "$ENV_FILE")"
  fi
done

hdr() { grep -i '^x-gpu-wait-ms' "$1" | tr -d '\r' | awk '{print $2}'; }
report() {
  printf '%-8s http=%s wait_ms=%s %s\n' "$1" "$2" "${3:-none}" "$4"
  case "$2" in 2??) ;; *) FAILED=1 ;; esac
}
skip() { printf '%-8s skipped: %s unset\n' "$1" "$2"; }
# need NAME VAR: true when VAR names a readable file; otherwise reports why.
need() {
  local f=${!2:-}
  if [ -z "$f" ]; then skip "$1" "$2"; return 1; fi
  if [ ! -r "$f" ]; then printf '%-8s failed: %s is not readable\n' "$1" "$2"; FAILED=1; return 1; fi
}

kokoro() {
  local c; c=$(curl -s -m 200 -o "$WAV" -D "$T/h" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d '{"model":"kokoro","input":"Hello from the GPU scheduler. This is a short smoke test of speech.","voice":"af_bella","response_format":"wav"}' \
    "http://$H:$P_KOKORO/v1/audio/speech")
  report kokoro "$c" "$(hdr "$T/h")" "wav_bytes=$(stat -c %s "$WAV" 2>/dev/null)"
}

whisper() {
  need whisper SMOKE_WHISPER_ENV || return 0
  [ -s "$WAV" ] || kokoro >/dev/null
  local tok; tok=$(env_value AUTH_TOKEN "$SMOKE_WHISPER_ENV")
  local c; c=$(curl -s -m 200 -o "$T/b" -D "$T/h" -w '%{http_code}' -H "Authorization: Bearer $tok" \
    -F "file=@$WAV" -F model=whisper-1 "http://$H:$P_WHISPER/v1/audio/transcriptions/")
  unset tok
  report whisper "$c" "$(hdr "$T/h")" "text=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("text","")[:70])' "$T/b" 2>/dev/null)"
}

speaker() {
  need speaker SMOKE_SPEAKER_ENV || return 0
  [ -s "$WAV" ] || kokoro >/dev/null
  local key; key=$(env_value SPEAKER_INFERENCE_API_KEY "$SMOKE_SPEAKER_ENV")
  local c; c=$(curl -s -m 200 -o "$T/b" -D "$T/h" -w '%{http_code}' -H "Authorization: Bearer $key" \
    -F "audio=@$WAV" "http://$H:$P_SPEAKER/diarize")
  unset key
  report speaker "$c" "$(hdr "$T/h")" "body=$(head -c 120 "$T/b")"
}

comfyui() {
  need comfyui SMOKE_COMFY_WORKFLOW || return 0
  local wf=$SMOKE_COMFY_WORKFLOW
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
    -d '{"model":"qwen3.5:2b-q4_K_M","prompt":"Reply with the single word: ready","stream":false,"think":false,"options":{"num_predict":10}}' \
    "http://$H:$P_OLLAMA/api/generate")
  report ollama-gen "$c" "$(hdr "$T/h")" "response=$(python3 -c 'import json,sys; print(repr(json.load(open(sys.argv[1]))["response"][:40]))' "$T/b" 2>/dev/null)"
}

for s in "${@:-kokoro whisper speaker comfyui acestep ollama}"; do
  for x in $s; do "$x"; done
done
exit $FAILED
