# gpusched: overflow to another GPU

Status: draft, waiting for owner approval (bead gpusched-48j). Nothing here is
built. It replaces the sketch in design.md section 10.

Overflow lets a small interactive request run on a second GPU when the main
GPU would make it wait. It is a generic gpusched feature: any service can list
other targets, each with its own GPU or host. On mlbox the example is Kokoro,
Whisper and the mxbai embeddings spilling to mediabox's RTX 2070 while a Wan
or ACE-Step job holds the 4090. The owner's rule stands: anything the 2070 can
do the 4090 does better, so overflow is never the default route. It is only
used when the alternative is waiting.

## 1. When it would help

On mlbox a small request waits only behind a big job that cannot be evicted.
Kokoro (1.3 GB) does not fit next to a running Wan job (23.5 GB), and Whisper
(5.6 GB) does not fit next to ACE-Step (18.8 GB): the capacity is 24 564 −
512 reserve − about 600 resident. A Wan smoke job takes about 25 s and an
ACE-Step song about 90 s, so a TTS or transcription call that arrives during
one waits that long (gpusched has no queue deadline). Overflow
removes exactly that wait, and nothing else. Whether it happens often enough
to matter is the first question (section 9).

## 2. Config shape

The service's `upstream` stays the primary target: the local GPU that this
gpusched schedules. Other targets go in an optional `overflow` block. Existing
configs stay valid, and a config without `overflow` behaves exactly as today.

```yaml
services:
  kokoro:
    listen: ":8880"
    upstream: "http://kokoro-tts:8880"         # primary: this host's GPU
    lifecycle: { driver: docker, container: kokoro-tts }
    priority: interactive
    overflow:
      after: 10s              # route away only if the local wait would exceed this
      max_body_bytes: 8MiB    # larger requests are long jobs: always local
      targets:                # tried in order; the first eligible one wins
        - name: mediabox
          url: "http://192.168.50.149:8880"    # the remote gpusched's listener for this service
          admin: "http://192.168.50.149:9400"  # the remote gpusched's admin (for /status)
          service: kokoro                      # its name there (default: same name)
          cold_start: 25s                      # expected start time there if it is stopped

  ollama:
    # ... as today ...
    overflow:
      after: 10s
      models: ["mxbai-embed-large:latest"]     # required for a models service: only these spill
      targets:
        - { name: mediabox, url: "http://192.168.50.149:11434", admin: "http://192.168.50.149:9400" }
```

Rules checked by the config loader:

- `overflow` is refused on a service with `priority: batch` or a `busy.probe`.
  A probe means jobs are submitted and then polled, and the polls would reach
  the wrong host.
- A models service must list `overflow.models`. Model-less requests and other
  models never spill, so qwen3:14b cannot end up on an 8 GB card.
- Each target is another gpusched, never a bare service (section 3). A second
  GPU in the same machine works the same way: run a second gpusched with
  `gpu.index: 1` and point a target at its loopback listener. One gpusched
  still schedules exactly one GPU.

## 3. How a remote target's VRAM is known

**Chosen: a second gpusched on the remote host.** The target URL is that
gpusched's listener, not the service. The remote gpusched does everything it
does at home: VRAM admission, on-demand start, idle stop, attribution of
foreign VRAM. The primary needs only two things from it:

1. **Status.** The primary polls the remote `GET /status` every 2 s (and right
   before routing if the last answer is older than 5 s). It reads the
   service's state, `peak_mib`, `used_mib`, `wait_estimate_ns`, the GPU
   headroom, and a new `accepting_overflow` flag (section 5).
2. **Admit now or refuse.** The forwarded request carries
   `X-GPU-Overflow: <origin name>`. A gpusched that receives it admits the
   request only if it can do so at once (starting the service or evicting idle
   units is allowed, queueing is not), and otherwise answers `503` at once.
   It never overflows such a request further, so two hosts cannot bounce a
   request between them.

Every error that gpusched itself produces (503, 507, 502 start failure,
404 unknown service) gets a new header, `X-GPU-Rejected: <reason>`. That is
how the primary knows the upstream service never saw the request.

The status poll is only a hint. The remote decides with its own fresh VRAM
numbers, so two primaries, or a Jellyfin transcode that started a second ago,
cannot oversubscribe it: the loser gets a 503 and runs locally.

**Rejected: a plain health check plus a static concurrency limit.** It looks
simpler but is not. It cannot see Jellyfin's VRAM, so protecting NVENC would
rest on a guess. It cannot start and stop the remote service on demand, so
Kokoro and Whisper would hold about 7 GB of the 2070 all day. It would also
need its own health-check config, while the gpusched route reuses the same
binary, the same config format and the same `/status` that already exist. On
any host the setup is the same: run gpusched next to the GPU, the same way
as on the primary.

## 4. Routing rule

For each request to a service with `overflow`:

1. Stay local unless the request is interactive (after `X-GPU-Priority`), is
   not light (passthrough), not a WebSocket, not itself an overflow request,
   for an allowed model if it is a models service, and has a body of at most
   `max_body_bytes`.
2. Ask the local scheduler whether the request would be admitted right now.
   If yes, stay local. This check comes first because the gpusched-5lk wait
   estimate is the longest remaining job on any other unit, whether or not
   this request fits beside it. While Whisper runs, Kokoro's estimate is
   Whisper's remaining time even though Kokoro would be admitted at once.
3. If it would queue, take the local estimate as in `/status`
   (`wait_estimate_ns`, from gpusched-5lk). If that is unknown or at most
   `after`, stay local.
4. Otherwise pick the first target that is eligible: its last status is under
   5 s old, it reports `accepting_overflow`, the service has no wait estimate
   there, and it is either loaded or fits the remote headroom. A target whose
   service is stopped also needs the local estimate to exceed
   `after + cold_start`, since a cold start on the remote costs its own wait.
5. Forward the request there. If no target is eligible, queue locally as
   today.

The decision is made once, on arrival. A request that is already in the local
queue does not move later: taking it out and putting it back would lose its
FIFO place, and the estimate at arrival is good enough to decide.

`max_body_bytes` is what keeps long jobs local. A two-minute WAV is about
4 MiB at 16 kHz mono, so the default of 8 MiB lets ordinary Whisper calls
spill and keeps hour-long files on the 4090. Bodies are buffered up to this
size so they can be replayed (section 6). A request without a
`Content-Length` is read up to the limit, and if it is longer it stays local
with the buffered part replayed in front of the rest.

## 5. Protecting NVENC on mediabox

Jellyfin is not a gpusched service on mediabox, so its ffmpeg processes count
as foreign VRAM there, and the remote gpusched already subtracts them from its
headroom. Two settings on the remote instance protect transcoding further:

- `gpu.reserve_mib`: keep room for a transcode that starts while an overflow
  job runs. Proposed 1536 MiB on the 2070, to be replaced by a measured value
  (an NVENC transcode with tone mapping, measured once the GPU is back).
- `gpu.overflow.max_foreign_mib` (new): while foreign VRAM is above this, the
  instance reports `accepting_overflow: false` and refuses every request that
  carries `X-GPU-Overflow`. Proposed: just above the idle baseline, so any
  running transcode stops overflow entirely. Requests sent straight to the
  mediabox gpusched (not as overflow) are not affected.

The second setting matters more than the first. Whisper and Kokoro share the
2070's compute with Jellyfin's CUDA tone mapping, so even with enough VRAM a
transcription could make a 4K stream stutter. Overflow is opportunistic, so
giving it up while a film is being transcoded costs little.

## 6. Failure handling

The rule: retry on the primary only when the remote service certainly did not
see the request.

| What happens | Result |
|---|---|
| Remote answers with `X-GPU-Rejected` (503 no room, 507, 502 start failure) | Fall back: admit locally through the normal queue. The buffered body is replayed. |
| Connecting to the target fails (dial error, refused, no route) | Fall back, and mark the target unhealthy until a status poll succeeds. |
| Error after the request was sent (timeout, reset, remote gpusched restarted) | `502` to the client with `X-GPU-Target`, no retry. The service may have run it. |
| Upstream error from the remote service itself (its own 4xx or 5xx, no `X-GPU-Rejected`) | Passed to the client unchanged, as on the primary. |
| Status poll fails | Target ineligible until the next successful poll. |

No request runs twice unless the client retries it. All of mlbox's candidates
are pure functions (TTS, transcription, embeddings), so a client retry is
harmless, but gpusched does not assume that for any service. A fallback
costs little: a remote refusal comes back in milliseconds, and the connect
timeout to a target is 2 s. The request then queues locally as any other.

## 7. Which mlbox services qualify

A service qualifies only if both hosts run the same API with the same model,
so a client cannot tell which one answered, and it fits the 2070 next to the
NVENC reserve (8192 − 1536 = about 6.6 GB usable).

| Service | Qualifies | Notes |
|---|---|---|
| Kokoro-82M | yes | 1.3 GB. Same pinned image digest and voices. It ran on mediabox from 2026-08-15 until the GPU went away. |
| Whisper large-v3 | yes, with a decision | 5.6 GB peak at batch 8 fits alone but not next to Kokoro and the reserve. Options: batch 4 on mediabox (same model and output, lower peak, to measure), or `int8_float16` (about half the VRAM, slightly different transcripts). Proposed: batch 4, fp16. |
| Ollama mxbai-embed-large | yes, that model only | 1.1 GB. Same model digest on both hosts. Vectors will not be bit-identical across GPU generations; acceptance check: cosine ≥ 0.9999 and the same top-10 neighbours on 100 sample texts. |
| speaker (pyannote + ECAPA) | possible later | 2.6 GB and interactive, but speaker IDs are matched against stored embeddings, so it needs the same vector check. Not in the first set. |
| ComfyUI / Wan, ACE-Step | never | 23.5 and 18.8 GB; also async jobs with a busy probe. |
| A1111 | never | Batch, a web UI with state and outputs on the primary host. |
| qwen3:14b and any LLM | never | 14 GB does not fit; LLM inference belongs on agentbox (owner policy). |

## 8. Observability

- Response header `X-GPU-Target: <target name>` on every overflowed response;
  absent means local, so today's responses do not change.
- `GET /status` on the primary: per service with overflow, a `targets` list
  with name, healthy, last poll age, the remote state and wait estimate, and
  the reason the last routing decision stayed local. The remote gpusched's
  own `/status` adds `accepting_overflow` and the foreign VRAM that decided it.
- Metrics: `gpusched_overflow_total{service,target,result}` with result
  `served`, `fell_back` or `failed`; `gpusched_overflow_skipped_total{service,reason}`
  for requests that would have queued but stayed local (`no_target`,
  `target_busy`, `not_accepting`, `body_too_large`, `estimate_unknown`,
  `below_after`); and `gpusched_overflow_target_up{service,target}`.
- The `admit` log line gets `target` for overflowed requests, and fallbacks
  are logged with the remote's rejection reason.

## 9. Measure first

Bead gpusched-0nc (due 2026-10-19) reads the 30 s VRAM log, which shows
overlaps but not waits. The question here is about waits, and gpusched's own
logs on mlbox answer it directly: every `admit` line has `waited_ms`, every
`start` line marks a cold start, and every queue timeout is a `rejected` line
with status 503 (`docker logs gpusched`, kept as 5 × 20 MB; save them before
they rotate or the container is recreated). For the week, per unit (kokoro,
whisper, ollama/mxbai-embed-large, speaker):

1. Admissions, and how many waited more than 10 s and more than 30 s, not
   counting the unit's own cold start (a `start` line for the same unit just
   before the admit).
2. 503s from queue timeouts.
3. What they waited behind: the busy units at that moment (expected: comfyui
   and acestep).
4. The hour of day, to compare with when Jellyfin transcodes (overflow is off
   then anyway).

Proposed threshold: build overflow only if the qualifying units together see
at least 5 waits over 10 s per week, or any 503. Below that, close this bead
as not needed. In between, two cheaper fixes may be enough: a longer
no queue deadline for the interactive services (now the default: no 503s,
just a slower answer), or moving Kokoro to mediabox permanently, as it was from August to
October, which costs the 4090 nothing but makes every TTS call a little slower.

## 10. What mediabox looks like today (2026-10-12)

Checked read-only over ssh as yalt (direct ssh worked):

- mediabox is a KVM virtual machine (Debian 12, kernel 6.1, 16 vCPU, 23 GB
  RAM). **The RTX 2070 is not passed through at the moment.** `lspci` shows
  only the QEMU display adapter, there is no `/dev/nvidia*`, and `nvidia-smi`
  cannot reach a driver. The driver (535.309, CUDA 12.2, DKMS modules built
  for the running kernel) and nvidia-container-toolkit 1.20.1 are installed,
  and Docker has the `nvidia` runtime, so the software side is ready.
- Jellyfin (linuxserver 12.2) runs without a GPU. Its compose file says the
  GPU reservation was removed on 2026-10-12 because the VM has no GPU "until
  the RTX 2070 is passed through again"; NVENC is off until then.
- `kokoro-tts` and `whisper_api` containers exist but exited three days ago
  (status 128). Whisper was retired to `~/retired/Whisper_API.mediabox-20261012`
  (large-v3, its 10.4 GB image is still there). Both used `runtime: nvidia`
  and an empty tmpfs over `/usr/local/cuda/compat`, which is needed for CUDA
  12.8 images on driver 535. No Kokoro image is listed any more, and there is
  no Ollama and no embedding model.
- Docker 29.9 and Compose v5.6 are installed. Other containers: Plex image
  (stopped), bugreportserver, portainer agent.
- Disk: 11 GB free of 78 GB (86 % used). Kokoro's GPU image (several GB),
  Ollama with mxbai (about 4 GB) and gpusched fit, but only just; the old
  Whisper image would have to go or the disk grow.

So the first step for any deployment is the owner's: pass the 2070 through to
the VM again (or say where it is now).

## 11. Implementation plan (beads, created after approval)

Each bead is one session. Code beads run `go test ./...` plus the package
tests named.

1. **Overflow requests and rejection marker.** `X-GPU-Overflow` means admit
   now or 503, never queue and never overflow further; every gpusched error
   gets `X-GPU-Rejected`. Files: `internal/sched/{sched,core,broker}.go`,
   `internal/proxy/proxy.go`, tests. Test: `go test ./internal/sched/ ./internal/proxy/`.
2. **Accepting overflow.** `gpu.overflow.max_foreign_mib`, the
   `accepting_overflow` flag in `/status`, and refusal of overflow requests
   while foreign VRAM is above it. Files: `internal/config/config.go`,
   `internal/sched/{sched,core}.go`, tests. Test: `go test ./internal/config/ ./internal/sched/`.
3. **Config.** The `overflow` block (section 2) with validation and README
   reference. Files: `internal/config/config.go`, `config_test.go`, testdata,
   `README.md`. Test: `go test ./internal/config/`.
4. **Local probe.** `Scheduler.Probe(req) (fitsNow bool, wait time.Duration)`
   from Core's admission check and gpusched-5lk's estimate, without enqueueing.
   Files: `internal/sched/{sched,core,broker,admitall}.go`, tests. Test:
   `go test ./internal/sched/`. Label `size:l` (changes the Scheduler interface).
5. **Target poller and chooser.** New `internal/overflow`: polls remote
   `/status`, keeps health, and a pure `Choose` that applies section 4 steps
   3 and 4. Test: `go test ./internal/overflow/` against `httptest` servers.
6. **Routing in the proxy.** Eligibility, body buffering and replay,
   forwarding with `X-GPU-Overflow`, the fallback rules of section 6,
   `X-GPU-Target`, wiring in `internal/app/app.go`. Files:
   `internal/proxy/proxy.go`, `proxy_test.go`, `internal/app/app.go`. Test:
   `go test ./internal/proxy/ ./internal/app/` with a fake primary and a fake
   remote gpusched. Label `size:l`.
7. **Observability.** Metrics, `/status` targets, log fields (section 8).
   Files: `internal/app/{metrics,view}.go`, `internal/sched/sched.go`. Test:
   `go test ./internal/app/`.
8. **Docs.** `examples/overflow.yaml` (two hosts, generic names), README
   section, design.md section 10 replaced by a pointer here. Test:
   `go test ./internal/config/` (the examples test loads every example).
9. **mediabox: gpusched and Kokoro** (needs the 2070 back). Measure an NVENC
   transcode's VRAM, deploy gpusched on mediabox with Kokoro on demand,
   `reserve_mib` and `max_foreign_mib` from the measurement, files in
   `deploy/mediabox/`. Test: a smoke script against mediabox, and
   `nvidia-smi` shows Kokoro on the GPU, not CPU.
10. **mlbox: turn on overflow for Kokoro.** Add the target to
    `deploy/mlbox/gpusched.yaml`, roll out, and force a spill by running a
    Wan job and a Kokoro call together. Test: `X-GPU-Target: mediabox` on the
    Kokoro response, and a fallback when mediabox's gpusched is stopped.
11. **Whisper and mxbai on mediabox.** Whisper large-v3 at batch 4 and Ollama
    with mxbai on the mediabox gpusched, the vector check from section 7, and
    the mlbox targets. Test: the smoke script, plus the cosine check script.

## 12. Decisions for the owner

1. Build at all: only if the section 9 numbers pass the threshold. The
   alternatives are the queue wait with no deadline (now the default) or moving Kokoro to mediabox
   for good.
2. Remote targets are always another gpusched (no static-limit mode).
3. NVENC policy: no overflow while any transcode runs (proposed), or only a
   VRAM reserve.
4. `after` default 10 s, and whether a local cold start should count as wait
   (proposed: no; the 4090 cold-starts Kokoro in about 20 s anyway).
5. Whisper on the 2070: batch 4 fp16 (proposed), int8, or not at all.
6. The first set of services: Kokoro, Whisper, mxbai; speaker later.
7. Restore the 2070 passthrough to the mediabox VM.
8. The remote admin `/status` must be reachable from mlbox on the LAN, without
   authentication, as mlbox's own `0.0.0.0:9400` is today.
