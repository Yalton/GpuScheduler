# gpusched: design

Status: approved by the owner on 2026-10-12 (bead gpusched-72u). Decisions:
Go, idle stop after 30 minutes, and the Ancilla gateway left alone.

gpusched is a small reverse proxy that sits in front of every service that uses
a GPU. It starts a service only when its VRAM fits. If the VRAM does not fit,
it unloads idle services, least recently used first. If that is still not
enough, the request waits in a queue. It never interrupts a running job.

It must be setup-agnostic. Someone with their own inference server writes one
config file listing their GPU services, runs one container, and points their
clients at it. mlbox is the first deployment and the test bed. Nothing about
mlbox, Traefik or Sablier is built into the program.

## 1. Why: the numbers

Measured on mlbox's RTX 4090 (24 564 MiB) on 2026-10-12, one service at a
time, sampling nvidia-smi every 1 s (bead gpusched-419). A resident process
(advbot oracle) holds 592 MiB permanently.

| Service | Peak MiB | Held after job, MiB | Gives VRAM back while running | Cold start + first load |
|---|---|---|---|---|
| ComfyUI / Wan2.2 TI2V-5B (`--lowvram`) | 23 056 | 17 170 | no; `POST /free` drops it to 526 | 15 s + in job |
| ACE-Step XL + 4B LM | 18 356 | 10 394 | no | 30 s + about 55 s |
| Ollama qwen3:14b (32k context) | 14 328 | 14 328 | yes, keep_alive 3 min | about 9 s |
| Whisper large-v3, batch 8 | 5 460 | 4 212 | yes, after 300 s idle | 10 s + about 3 s |
| A1111 SD 1.5 (`--medvram`) | 2 874 | 506 | yes, right after each job | 20 s |
| Speaker diarization (pyannote + ECAPA) | 2 564 | 2 564 | no | 15 s |
| Kokoro-82M | 1 258 | 1 258 | no | 20 s |
| Ollama mxbai-embed-large | 1 020 | 1 020 | yes, keep_alive 3 min | about 1 s |

What the numbers show:

- Contention is certain, not occasional. Wan plus any other big service does
  not fit (Wan + Whisper = 28.5 GB), and neither does ACE-Step + qwen3:14b
  (32.7 GB). Today Sablier starts each of these on its first request with no
  VRAM check, and keeps it for 30 minutes after its last request.
- Half the services keep their VRAM until stopped. That is fine for a
  scheduler, as long as it can take the VRAM back once their job is done.
- Peaks are short. The 30 s VRAM log saw Wan at 17 GB, not 23 GB. Admission
  has to use the peak, and footprint learning has to sample fast (section 6).
- Cold starts range from about 1 s (Ollama) to about 90 s (ACE-Step). An
  eviction has a real cost, so services stay loaded for as long as nothing
  else needs the room.

The week of VRAM logging (gpusched-0nc, ready 2026-10-19) will show how often
these collisions happen in practice. It is no longer needed to decide whether
to build this.

## 2. Options considered

**(a) llama-swap.** It swaps model servers based on the OpenAI `model` field,
supports exclusive groups and TTL unloads, and can run `docker run`. Rejected
because it routes on `model`, so it cannot front ComfyUI, A1111 or their web
UIs. Its groups also say which services may run together, not how much VRAM
each one needs, so on another person's GPU the groups would have to be
redesigned by hand.

**(b) A small custom broker that replaces Sablier for GPU services.** Chosen.
It does VRAM-based admission for any HTTP service, web UIs included, with one
config file. It is a modest amount of code (estimate 2 000 to 3 000 lines of
Go).

**(c) Hybrid: llama-swap for APIs plus Sablier with a "one big service at a
time" rule.** Rejected. It means two schedulers that cannot see each other's
VRAM, and the Sablier half is specific to mlbox, which fails the portability
requirement.

**The existing Ancilla GPU admission gateway (:11436).** This is a Go binary
(source not on mlbox) in front of Ollama only. It has foreground and
background tokens and a waiter queue, and it opens its gate when Ollama has
no model loaded. It does not read VRAM. It is not a starting point for
gpusched, because it knows only Ollama's API, but it can stay: see section 9.

## 3. Architecture

```
clients ──> gpusched (one listener per service, same ports as today)
               │  admission + queue + eviction
               ├──> lifecycle drivers: docker | compose | systemd | command | none
               ├──> NVML: free VRAM, per-process VRAM, sampled 1-4 Hz
               └──> upstream services (containers on a private network / loopback)
```

- One process, written in Go and shipped as one static binary plus a
  container image. It needs the NVIDIA driver's `libnvidia-ml.so` (NVML,
  loaded at runtime), and the Docker socket if it uses the docker or compose
  drivers.
- Each service gets its own listen address, so existing URLs keep working: on
  mlbox, `:8001` stays Whisper and `:8188` stays ComfyUI.
- The proxy is a normal HTTP reverse proxy with streaming responses (SSE and
  ndjson) and WebSocket passthrough, so web UIs work through it.
- State is in memory. Learned footprints and LRU history are saved to one
  JSON file so they survive restarts.
- On startup, and every few seconds afterwards, gpusched reconciles with
  reality: which containers are running, which PIDs hold VRAM, and which
  models Ollama has loaded. If gpusched restarts, the services keep running
  and gpusched picks up where they are.

## 4. Service config

One YAML file. Everything about a particular host lives here.

```yaml
gpu:
  index: 0                  # NVML device
  reserve_mib: 512          # always keep this much free
  sample_hz: 2              # 4 while any job runs

defaults:
  # queue_timeout: 0        # default: no deadline, a request waits as long as it needs
  idle_stop_after: 30m      # stop an idle service even without pressure (0 = never)

services:
  whisper:
    listen: ":8001"
    upstream: "http://whisper-api:8000"
    lifecycle: { driver: docker, container: whisper-api }
    ready: { path: /docs }              # poll until 200 after start
    vram_mib: 5500                      # optional: floor and initial guess; learned value wins if higher
    priority: interactive               # interactive | batch

  comfyui:
    listen: ":8188"
    upstream: "http://wan22-comfyui:8188"
    lifecycle: { driver: docker, container: wan22-comfyui }
    ready: { path: /system_stats }
    vram_mib: 23500
    priority: batch
    busy:                               # job runs after the HTTP call returns
      probe: { path: /queue, expr: '(.queue_running + .queue_pending) | length > 0' }   # also interval: 1s, timeout: 5s
    unload:                             # cheaper than stopping; stop runs later (parked, section 5)
      - { http: { method: POST, path: /free, body: '{"unload_models":true,"free_memory":true}' } }
      - stop

  ollama:
    listen: ":11434"
    upstream: "http://127.0.0.1:11435"
    lifecycle: { driver: none, container: ollama }  # always running; container: attribution hint
    models:                             # matched on the request's "model" field
      key: json:.model
      unload: { http: { method: POST, path: /api/generate, body: '{"model":"{{.Model}}","keep_alive":0}' } }
      loaded: { probe: { path: /api/ps, expr: '[.models[].name]' } }
      tags: /api/tags                   # installed models: typo check, first estimate
      show: /api/show                   # first estimate counts the KV cache (section 6)
      context_length: 32768             # Ollama's default context on this GPU
      vram_mib: { "qwen3:14b": 14400, "mxbai-embed-large": 1100 }
```

**Lifecycle drivers.**

| Driver | Start | Stop | Notes |
|---|---|---|---|
| `docker` | `docker start` | `docker stop` | Container must already exist (created by compose or run) |
| `compose` | `docker compose -f F up -d S` | `docker compose -f F stop S` | |
| `systemd` | `systemctl start U` | `systemctl stop U` | System or `--user` units; gpusched must run on the host (section 11) |
| `command` | run `start` command | run `stop` command | Escape hatch for anything else. Optional `pidfile`: the root PID is read after start (polled briefly, the command may daemonize), registered for attribution, dropped on stop, and used for status |
| `none` | already running | n/a | Only `unload` actions apply; used for Ollama, vLLM and similar. Optional `container` or `unit` (and `user`) is an attribution hint only (gpusched-nqb) |

**Busy detection** decides when a job has finished. That is the moment its
VRAM becomes reclaimable.

- Default: the service is busy while any proxied request is in flight. This
  covers synchronous APIs (Whisper, Kokoro, speaker, Ollama, A1111's
  `/sdapi/v1/txt2img`).
- `busy.probe`: for services that accept a job and return at once (ComfyUI,
  ACE-Step). gpusched polls the endpoint while the service is loaded and
  evaluates a jq expression (gojq) against the JSON response. A1111's
  `/sdapi/v1/progress` works the same way, and also catches jobs started from
  its web UI. Each probe request is bounded by `timeout` (default 5 s). A
  probe that fails keeps the last answer, except that a request admitted
  since the last idle answer makes the service busy: ACE-Step's `/v1/stats`
  stalls for about 40 s while its first job loads the models, and that job
  must not look idle meanwhile (gpusched-j5m; mlbox sets `timeout: 60s` for
  it). The probe is paused before a `stop` action, so a deliberate stop logs
  no probe failure (gpusched-1e1).
- `busy.grace` (default 60 s): the service still counts as busy for this long
  after its last request. This keeps a web UI user from losing their loaded
  model between two clicks. Grace protects a service only from batch
  requests and from idle stop; an interactive request may end it (section 5).
  Keep it short for synchronous APIs (mlbox uses 10 s) and longer for web
  UIs. Open WebSocket connections do not count as busy, or a browser tab left
  open would pin the service forever.

**Passthrough (light requests).** Status polls and page loads start no GPU
work, but without help each one would need the service's full peak
reservation (gpusched-ckd: ComfyUI's `GET /history` polls queued behind
A1111 for about 65 s). `passthrough` lists matchers on method and/or path
prefix:

```yaml
passthrough: [{ method: GET }, { path: /history }, { method: POST, path: /api/show }]
```

A matcher with both fields needs both to match; the path is a plain prefix.
Left out, the list is `[{method: GET}, {method: HEAD}]` for a service with a
`busy.probe` (its jobs are submitted by POST, and the probe tracks them) and
empty otherwise, since any request to a synchronous API may be GPU work. An
explicit `[]` turns it off. On a service with `models` the match comes before
the model lookup: the request is for the server, not for the model in its
body (gpusched-4sk: bursts of `POST /api/show` each booked a 21 GB model and
evicted Parakeet from an empty GPU). A matching request to a running service is
admitted at once with no reservation and is not counted in flight: it does
not make the service busy, restart its grace or postpone its idle stop. If
the service is stopped, starting or being unloaded, the request goes through
normal admission, because it has to start the service (after the unload in
progress). Since a light request is not in flight, the service can be
unloaded while one is being answered; that request then fails, as an open
WebSocket does.

**VRAM attribution.** gpusched maps each NVML process to a service through its
cgroup (`docker-<id>.scope`, container ID to name) for docker and compose, the
unit's cgroup for systemd, or the PID tree for `command`. A `none` service has
nothing to match unless its lifecycle names a `container` or `unit` as an
attribution hint (gpusched-nqb); that is matched like docker or systemd and is
never started or stopped. VRAM used by processes that are not mapped to any
service counts as "foreign": gpusched never touches it, but it does reduce
what is free.

Ollama models use the `size_vram` that `/api/ps` reports for each loaded
model. The server process holds that same memory, so the models' total is
taken back from the service unit (with the hint) or from foreign (without),
and what is left there is the server's own overhead: about 450 MiB per runner
on mlbox (qwen3:14b: 13708 MiB `size_vram`, 14154 MiB in NVML). With the hint
that overhead sits on the pinned service unit instead of shrinking the
capacity as foreign.

A model that was started (a cold load) but that `/api/ps` does not list yet is
loading. The server's remainder (service unit plus foreign, after the listed
models) is recorded at its start, and whatever it grows by is counted on the
loading model, so the runner is not counted both outside and in the model's
reservation (gpusched-3ab: on mlbox this once evicted an idle whisper for
nothing). The tracker polls `/api/ps` at once on a start, every second while a
model is loading, and right after each model request ends (debounced to one
probe per 250 ms), so the window is short.

**Installed models (`models.tags`).** With `tags: /api/tags`, a request is
checked against the installed models (cached; on a miss the list is fetched
again, at most every 2 s, waiting for that if needed so a model pulled a
moment ago is not mistaken for a typo). A model that is not installed gets no
unit: the request goes to the service unit as a light request, with no
reservation, and Ollama answers 404 at once instead of after the GPU was
cleared for it (gpusched-741). If the list cannot be fetched, the model counts
as installed. Models in `vram_mib` are checked too (one may have been
removed from the server). Model-less requests and models listed by
`/api/ps` are not checked.

**Profiles (per-job peaks).** One process can run workloads of very
different sizes: ComfyUI runs a Qwen-Image 2.1 job in about 10 GB and a Wan
video job in the whole GPU. A single `vram_mib` must cover the largest, so
every small job evicted everything else. `profiles` gives a job its own peak
from its request body:

```yaml
comfyui:
  vram_mib: 23400
  profiles:
    # every model file the workflow in POST /prompt names
    key: 'json:[.prompt[]?.inputs? // {} | .[] | strings | select(test("\\.(safetensors|ckpt|pt|pth|bin|gguf|sft)$"))]'
    jobs: [{ method: POST, path: /prompt }, { method: POST, path: /api/prompt }]
    idle_mib: 1024                 # ComfyUI with no model loaded holds ~526
    rules:
      - name: qwen-image-2.1
        vram_mib: 10000
        within: [qwen_image_2.1_int8_convrot.safetensors, qwen3vl_8b_fp8_scaled.safetensors, qwen_image_2.1_vae_bf16.safetensors]
```

`jobs` (matchers as in `passthrough`) lists the requests that submit work;
with `idle_mib`, every other request, and every light or upgraded one,
reserves `idle_mib` instead of the service's peak. Without it, opening
ComfyUI's web UI on a stopped ComfyUI (a GET, then its WebSocket) cleared
the GPU for a Wan job nobody had submitted, and a Qwen job sent within the
following grace stayed at the full peak. A service that only wants an idle
reservation (with every job reserving the service's own peak) may omit `key`
and `rules` and set only `jobs` and `idle_mib` (gpusched-7x0).

**Stopped-unit poll responses (`when_stopped`).** Background browser tabs
left open on a stopped web UI poll endpoints such as `GET /queue`. Listing
them under `when_stopped` (`method`, `path`, optional `status` defaulting to
`200`, `content_type` defaulting to `application/json`, and `body`) answers
those polls directly from the proxy while the unit is stopped (not running,
starting, or parked), avoiding an unwanted cold start (gpusched-7x0). Once
the unit is running or parked, the same requests pass through to the upstream.

The key is `json:<jq expression>`, which yields strings or arrays of strings,
or `form:<field>`, which yields the values of that field in a
`multipart/form-data` or URL-encoded body (`form:resolution` for an
image-to-3D upload whose resolution decides the memory). The first rule whose
`within` lists every value gives the job's peak; values are compared as exact
strings. A body that yields nothing, is not of the key's type or is cut off,
is over 16 MiB, has a file under the field's name, or names any value no rule
lists gets the service's own peak, so an unknown workload is never
under-reserved. Light
and upgraded requests are not matched. Not with `models`.

A unit remembers the peak of the jobs admitted since it was last idle (its
job peak): a profile peak while every job matched a profile, else its own
peak. A busy or starting unit reserves `max(job peak, used)`, and a job
whose peak is above the current job peak (a Wan job queued behind a Qwen
job) needs the difference. The job peak resets with the next admission once
the unit is idle. Profile peaks are not learned: ComfyUI under `--lowvram`
caches models in whatever is free, so what it holds is not what a job needs
(measured on mlbox 2026-11-27: the same Qwen job ran at the same speed with
3.7 GB or 20 GB free). Give such a service a fixed margin instead
(ComfyUI's `--reserve-vram`) so that what it holds beside a profile job
leaves room for the services meant to run with it. `/status` shows the job
peak as `job_peak_mib`.

## 5. Admission, eviction and queueing

Definitions, per GPU:

- `used(s)`: VRAM that service `s` holds now (from NVML).
- `peak(s)`: the expected peak: max(learned peak, `vram_mib`), or for a job
  that matched a profile, the profile's peak (section 4).
- `reserved(s)`: for a busy service (requests in flight, the busy probe, or
  within `busy.grace`), `max(peak(s), used(s))`, with the job peak of its
  current jobs as `peak(s)`; for an idle one, `used(s)`.
- `headroom = total − reserve_mib − foreign − Σ reserved(s)`.

A request for service X (or Ollama model X) is admitted when
`peak(X) − used(X) ≤ headroom`. Using the reservations rather than the NVML
free value alone stops two jobs from both being admitted during the few
seconds before either has allocated its memory.

Light requests (passthrough, section 4) to a running service skip all of
this: no reservation, no queue.

A request whose client closes its connection leaves the queue. Go's server
watches for that only once the request body has been read, so the proxy reads
a body of up to 16 MiB before it asks for admission (gpusched-7qu). For a
larger upload, a client that goes away is noticed only after admission.

If X does not fit:

1. Candidates for eviction: loaded services that are not busy, not in their
   `busy.grace`, not pinned, and not X itself, in least-recently-used order.
   For an interactive request (including aged batch), grace does not protect
   (gpusched-26j): a service that is only in grace (no request in flight, no
   busy signal from its probe) first has its grace ended, least recently used
   first, so it reserves `used` instead of `peak`. If that is enough, X is
   admitted beside it with no unload. Otherwise such services become
   eviction candidates after the ones past their grace. Grace is ended only
   when ending it and evicting every candidate together would make X fit. A
   service with a request in flight or a busy probe is never evicted, and a
   batch request never ends or ignores grace.
2. If unloading all candidates would make X fit, unload them in LRU order
   until it fits. Each unload runs the service's `unload` actions in order.
   gpusched waits until NVML confirms the VRAM is released (timeout 30 s),
   then moves to the next action (`stop`). A failed unload is logged, and
   that service is skipped for this round.
3. Otherwise, the request joins the queue. It is re-checked whenever a
   service finishes a job, an unload completes, or foreign VRAM drops.

**Queue rules.**

- Two classes: `interactive` before `batch`. The class comes from the service
  config, and a client can lower its own request with `X-GPU-Priority: batch`.
- Strict FIFO within a class. A request at the head of the queue that is
  waiting for a busy service to finish blocks the requests behind it. This
  prevents a stream of small Kokoro calls from starving a Wan job forever.
- Exception (backfill): a request behind the head is admitted early if it fits
  right now without evicting anything, and the head would still fit once the
  busy services it is waiting for finish. That is, `peak(head) − used(head)`
  must stay within the headroom left after the backfilled request, plus what
  the busy services and idle candidates would release. Without the second
  condition, a backfilled job could be busy at the moment the head's blocker
  finishes, and the head would wait again.
- Fairness: a batch request older than 10 minutes moves up to interactive.
- A waiting request holds its client connection open and waits as long as it
  needs: `queue_timeout` defaults to `0`, which means no deadline (nothing
  that calls a model or the GPU may put a deadline on the answer). Only if a
  `queue_timeout` of at least 1 h is set does a request that waits longer get
  a `503` with `Retry-After` set to its wait estimate, and gpusched does
  nothing to the service.
- Wait estimate (gpusched-5lk): per unit, gpusched keeps the mean of its last
  8 job durations (admit to release; passthrough and upgraded connections are
  not jobs). The estimate for a request is the longest remaining time among
  the jobs running on other unpinned units (mean minus elapsed, at least 1 s),
  plus the mean job time of each request ahead of it in its class. It is
  capped at 10 minutes. With no job history for a unit it needs, or nothing
  to wait for, `Retry-After` falls back to the unit's `queue_timeout` (1 s if none is set).
  `/status` shows the estimate for a new interactive request as
  `wait_estimate_ns` per service (absent when 0 or unknown).
- Requests to a service that is already loaded and fits are proxied
  straight through. Sending several concurrent requests to one loaded service
  is the service's own business (Whisper batches, ComfyUI queues jobs).

**Requests that can never fit** (`vram_mib(X) > total − reserve_mib`) are
answered `507` at once, with the numbers in the body. VRAM held by pinned
services cannot be freed by eviction, so it counts: a request is also `507`
when `vram_mib(X) > total − reserve_mib − Σ used(pinned services other than
X)` (gpusched-3is). A pinned unit counts there at most at its own peak,
`max(learned, vram_mib)`, when it has one: memory above that is transient.
On mlbox, `/api/ps` stops listing an unloaded Ollama model about a second
before its runner frees the memory, and with the attribution hint that memory
sits on the pinned ollama unit meanwhile (gpusched-3rl); normal headroom
still counts all of it, so the request just waits that second. The ollama
unit's own learned peak never takes that memory in (section 6), so the cap
stays at its runner overhead. Queued
requests are re-checked on every evaluation and get the same `507` when
pinned usage grows, instead of blocking the queue until their timeout, but
only once the condition has held for 5 s (`NeverFitsHold`) with no unload in
progress; at enqueue the check is immediate. A peak that is only
above the current `total − reserve_mib − foreign − Σ used(pinned services
other than X)` (each pinned one counted at most at its peak, as above) is
capped there: the unit waits for the whole GPU, because foreign VRAM moves
(other processes come and go; without an attribution hint, an Ollama runner's
overhead of about 450 MiB beyond `size_vram` counts as foreign until the
model unloads). Pinned usage is subtracted because nothing can free it: with
the hint, ComfyUI (learned peak above the capacity) otherwise waited forever
next to the ollama unit's 444 MiB (gpusched-3rl). A unit that is never-fits
keeps the cap at `total − reserve_mib − foreign`, so it is not admitted while
its `507` hold runs.

**Idle stop.** An idle service is stopped after `idle_stop_after` even if no
other service needs the room. This matches Sablier's 30 minutes today. Set it
to `0` for services that should stay warm for as long as there is room.

**Keep loaded** (gpusched-4sk). Without it an evicted service comes back only
with its next request, which pays for the load (about 35 s for Parakeet).
A `keep_loaded` service has no idle stop, is evicted after every other idle
service (but before one whose grace was just ended), and is reloaded by
gpusched itself:

- When: it is stopped, or running with its model not loaded (it holds less
  than half of `keep_loaded.vram_mib`); the queue is empty; no unit is
  starting or unloading; and `keep_loaded.vram_mib − used` fits in the
  headroom. All of that must hold for `settle`, so back-to-back jobs do not
  make it go in and out.
- It uses free VRAM only. It never evicts a service or ends a grace, so an
  idle service that fills the GPU keeps it out until that one stops.
- The reload reserves `keep_loaded.vram_mib`, starts the service, waits for
  `ready`, and runs `warm`. Until a request joins it, it is an eviction
  candidate for any job, batch included: it is cancelled, and the unload
  starts once the start has ended, so a start never lands after the stop.
  The reservation is held until then.
- A reload is not a use: no grace follows it.
- Failures back off from 1 to 30 minutes. A request that joined a reload
  whose `warm` failed is still served; the service loads its model for it.

A candidate that holds no VRAM is never evicted, since that frees nothing.

**Parked services** (gpusched-v4a). When an `http` unload action frees the
VRAM and actions remain after it (ComfyUI: `/free`, then `stop`), the
service is still running with a CUDA context (526 MiB for ComfyUI). It is
then parked: for admission it is stopped (a request that needs the GPU
starts it, which is a no-op start, and reserves `peak − used`), its leftover
VRAM is its own `used` (not foreign), and passthrough requests reach it. The
remaining actions run when `idle_stop_after` has passed since its last use
(so an idle stop of a loaded ComfyUI runs `/free` and then `stop` at once),
when it is evicted as a candidate like an idle service, or on a manual
unload. If they fail it stays parked and is retried after 30 s. `/status`
shows it as `parked`. Reconciliation keeps it parked while the process
runs and holds at most what it held after the unload plus 512 MiB; if the
process goes away it is stopped, and if it holds more (loaded outside
gpusched) it is loaded again.

**Starting a service.** The service is first admitted, with the reservation
`peak(X)`. Then gpusched starts it and polls `ready` (a dead-process
guard, not an answer deadline: `start_timeout`, default 1 h, at least 1 h). The original request is forwarded once it is
ready. A start failure answers `502` and releases the reservation.

## 6. Footprint learning

- gpusched samples NVML per-process memory at `sample_hz` (2 Hz), and faster
  (4 Hz) while any job is running. Even 1 Hz caught the Wan peak that the 30 s
  log missed.
- For each service (and Ollama model) it records the highest VRAM seen across
  each job. The learned peak is the maximum over the last 20 jobs, so one
  unusually large job raises it at once, and an old one stops counting after
  20 jobs.
- The config `vram_mib` is a floor and the initial guess. For an unknown
  service with no `vram_mib`, the first request is admitted only when the GPU
  has nothing else loaded and idle, so that its peak can be learned safely.
- Ollama models are seeded before any job is learned (gpusched-wxt): a model's
  learned peak is at least the largest `size_vram` `/api/ps` has reported for
  it. A model never loaded and not in `vram_mib` starts, with `models.tags`,
  from an estimate. The estimate is replaced by `size_vram` once the model is
  listed, even if lower.
- With `models.show` (gpusched-c8d) the estimate is the weights file plus the
  KV cache: `block_count × context × head_count_kv × (key_length +
  value_length)` elements of 2 bytes (f16; `models.kv_cache_type` q8_0 or
  q4_0 store 32 in 34 or 18 bytes), from `model_info` in `/api/show`.
  `head_count_kv` defaults to `head_count`, and the key and value lengths to
  `embedding_length / head_count`. A non-causal model (`attention.causal`
  false: BERT embedders) has no KV cache. The context is the model's
  `num_ctx` parameter, else `models.context_length` (the server's default),
  else the model's `context_length` capped at 32768, and never above the
  model's `context_length` (Ollama caps it there). The fixed overhead is 0:
  calibrated on mlbox, the file's tensors that the runner keeps in host
  memory (qwen3:14b 417 MiB, mxbai-embed-large 61) already cover its CUDA
  compute buffer (328 and 13). qwen3:14b comes out at 13967 MiB (`size_vram`
  13708 at ctx 32768), mxbai-embed-large at 639 (about 590). If the reply
  lacks these fields, or `/api/show` fails, the estimate is the file size
  plus 20%, plus 1 GiB, which is low for long contexts (qwen3:14b: 11640).
  It assumes one parallel slot. List models you use in `vram_mib` anyway.
- A model's learned peak is learned from its `size_vram` alone, recorded at
  each NVML sample and each `/api/ps` poll while it is listed (gpusched-m83).
  While it loads, what Attribute moves onto it (the server's growth since its
  start) counts for admission only: that growth includes the runner's CUDA
  context, and, when Ollama swaps another model out for it
  (`OLLAMA_MAX_LOADED_MODELS=1`), that model's memory, which lingers about a
  second after `/api/ps` drops it. The models service's own unit learns
  nothing while a model loads, or while a model that `/api/ps` stopped
  listing may still hold memory: until the server's remainder (service unit
  plus foreign, after the listed models) is back within 256 MiB of what it
  was with the model listed, or `start_timeout` has passed. So its learned
  peak is the runners' overhead, not a departing model's memory.
- Learned values are saved to the state file and shown at `/status`. Nobody
  has to hand-measure a table like the one in section 1.
- If a job goes past its reservation and the GPU runs low, gpusched only logs
  and raises the learned peak. It does not kill anything.

## 7. Clients that skip gpusched

VRAM held by anything gpusched does not front shows up as foreign, or as an
Ollama model it did not load, and the arithmetic still holds. But the queue
can only order the requests it sees. On mlbox several LAN hosts (.24, .126,
.78 and .154) and the docker bridge call Ollama `:11434` directly today.
The plan:

- gpusched takes over the port clients already use (`:11434` for Ollama), and
  Ollama moves to `127.0.0.1:11435`, so existing clients go through gpusched
  without any change on their side.
- Each GPU service listens only on a private docker network or loopback. Then
  there is no way around gpusched.

## 8. Endpoints and observability

- `GET /status` (on an admin listener, default `127.0.0.1:9400`): GPU totals,
  each service's state (stopped, parked, starting, loaded-idle, busy,
  unloading),
  used, peak and reserved VRAM, the queue with ages, and recent events.
- `GET /metrics`: Prometheus metrics: queue length and wait time by service,
  admissions, evictions, cold starts, start failures, and VRAM per service.
- `POST /services/<name>/unload` and `/start`: manual control. `pin: true` in
  the config keeps a service resident.
- Every request carries an `X-GPU-Wait-Ms` response header, so clients and
  logs show the time spent queued.
- Structured JSON logs for each admission, eviction and unload, with the VRAM
  numbers that decided it.

## 9. Deployment on mlbox

1. Run gpusched as a container on `sablier-net` (renamed later), with
   `--pid=host` (NVML reports host PIDs; gpusched-5e8), the Docker socket,
   NVML, the config in `deploy/mlbox/gpusched.yaml`, and host
   networking or published ports for each service's current port.
2. Remove the Traefik routers and Sablier middlewares for the six GPU
   services, so gpusched takes over ports 8001, 8880, 7860, 8188, 8002 and
   8060. On mlbox Traefik and Sablier served nothing else, so both are
   stopped (Sablier would otherwise stop containers gpusched manages).
3. Ollama: join it to `sablier-net`, move its host port to `127.0.0.1:11437`
   (11435 is taken by localai-compat on mlbox), and point gpusched's `:11434`
   at `ollama-ollama-1:11434`.
   The Ancilla gateway is left alone: its config does not change, and it
   keeps `:11436`, its tokens, and its upstream `127.0.0.1:11434`. That
   address now reaches gpusched instead of Ollama directly.
4. Rollback: `deploy/mlbox/rollback.sh` stops gpusched, restores the
   backed-up Traefik, Sablier and Ollama files and recreates those
   containers. Nothing in the services themselves changes. See
   `deploy/mlbox/README.md`.

Check during rollout: Ancilla's gate opens only when Ollama has no model
loaded, and behind gpusched it will see models come and go as gpusched
unloads them. Watch its journal after the switch. If its gate stays closed,
report it to the owner rather than changing the gateway.

## 10. Overflow to another GPU (later, bead gpusched-48j)

The config allows several `targets` per service, each with its own GPU or host
(for example, Kokoro on mediabox's RTX 2070). The scheduler keeps a wait
estimate per service (from the queue and recent job times). The overflow rule
will be: when the estimated wait on the main target is over N seconds and a
secondary target is healthy and fits, route the request there. Version 1
supports one target per service and keeps the data structures ready for more.

## 11. Quickstart for another host

```bash
# 1. Describe your GPU services (copy and edit an example)
cp examples/single-gpu.yaml gpusched.yaml

# 2. Run it
docker run -d --name gpusched --gpus all \
  --pid=host \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v $PWD/gpusched.yaml:/etc/gpusched.yaml \
  -v gpusched-state:/var/lib/gpusched \
  --network host ghcr.io/<owner>/gpusched:latest

# 3. Point clients at gpusched's listen ports instead of the services' ports
curl localhost:9400/status
```

Leave `vram_mib` out at first: gpusched learns each service's peak on its
first runs (section 6).

**Not in the container: the `systemd` driver.** The image cannot reach the
host's systemd, and `systemctl --user` needs the user's own session bus, so
gpusched must run on the host for any `driver: systemd` service. Inside a
container (detected by `/.dockerenv`, `/run/.containerenv` or the container
cgroup) gpusched checks `systemctl is-system-running` at startup and exits
with an error if the config has a systemd service and the bus is
unreachable. Docker, compose, command and none work in the container; give
`command` services a `pidfile` so their VRAM is attributed.

## 12. Implementation plan (child beads)

1. Skeleton: config loader and validation, per-service reverse proxy with
   streaming and WebSocket, `/status`. Tests: config fixtures, a proxy test
   against a fake upstream.
2. NVML sampler and attribution (cgroup to container, systemd unit, PID
   tree), with a fake NVML interface for tests.
3. Lifecycle drivers: docker, compose, systemd, command, none, plus `ready`
   polling.
4. Scheduler core: reservations, admission, LRU eviction, priority queue,
   backfill, aging and timeouts. Pure logic with no I/O, driven by a
   simulated GPU in table tests that include the section 1 numbers.
5. Busy detection: in-flight counting, `busy.probe` with gojq, and `grace`.
6. Ollama model mode: `key`, model unload, and `/api/ps` reconciliation.
7. Footprint learning and the state file.
8. Metrics, the admin API and the container image.
9. mlbox rollout: `deploy/mlbox/gpusched.yaml`, the Traefik and Sablier
   changes, the Ollama port move, watching the Ancilla gateway, and the rollback steps.
10. Generic quickstart example and README.
