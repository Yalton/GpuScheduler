# gpusched

gpusched is a reverse proxy that sits in front of the services on your GPU. It starts a service only when its VRAM fits, unloads idle services (least recently used first) to make room, and queues the request when nothing can be freed. It never interrupts a running job.

Use it when several services share one GPU and their combined VRAM does not fit, for example an image generator, a speech model and an LLM server on a single 24 GB card. If everything you run fits at once, you do not need it. The full design is in [docs/design.md](docs/design.md).

```
clients ──> gpusched (one listener per service)
              │  admission, queue, eviction
              ├──> lifecycle drivers: docker | compose | systemd | command | none
              ├──> NVML: free VRAM and VRAM per process
              └──> your services (containers, units, processes)
```

## Quickstart

1. Copy the example and edit it for your services:

   ```bash
   cp examples/single-gpu.yaml gpusched.yaml
   docker run --rm -v $PWD/gpusched.yaml:/etc/gpusched.yaml:ro gpusched --config /etc/gpusched.yaml --check
   ```

2. Run it:

   ```bash
   docker run -d --name gpusched --restart unless-stopped \
     --gpus all -e NVIDIA_DRIVER_CAPABILITIES=utility \
     --pid=host \
     -v /var/run/docker.sock:/var/run/docker.sock \
     -v $PWD/gpusched.yaml:/etc/gpusched.yaml:ro \
     -v gpusched-state:/var/lib/gpusched \
     --network host \
     gpusched
   ```

   - `--gpus all` makes the NVIDIA container runtime mount `libnvidia-ml.so`, which is not in the image. The `utility` capability is all gpusched needs.
   - `--pid=host` is required. NVML reports host PIDs, and gpusched maps them to services through `/proc/<pid>/cgroup`. Without it every process counts as foreign and nothing is attributed.
   - The Docker socket is used by the `docker` and `compose` drivers and to map container IDs to names. For the `compose` driver, mount the compose project directories at the same paths as on the host.
   - `/var/lib/gpusched` holds the state file (learned VRAM peaks). Use a volume so it survives the container.
   - `--network host` lets each service listen on its configured port and reach upstreams on loopback. Without it, publish every `listen` port and the admin port.
   - Ports: the admin listener is `127.0.0.1:9400` by default, and every service listens on its own `listen` address.

3. Move your services off the ports clients use (publish them on private or loopback ports, as in the example's `upstream` values), then point clients at gpusched's `listen` ports.

4. Check it:

   ```bash
   curl -s localhost:9400/status
   ```

Leave `vram_mib` out at first if you do not know a service's footprint. gpusched learns the peak from the first runs. For a service with no `vram_mib` and no learned value, the first request is admitted only when nothing else is loaded.

To try it without a GPU, add `--fake-gpu 24576` (an in-memory GPU with 24576 MiB and no processes) and drop `--gpus all`. Nothing is attributed to services in this mode, so it is only good for checking the config, the proxying and `/status`.

## Config reference

One YAML file, default `/etc/gpusched.yaml`. Unknown keys are errors. Durations are Go durations (`30s`, `2m`, `1h`) or `0`. [examples/single-gpu.yaml](examples/single-gpu.yaml) shows most of it.

### Top level

| Field | Default | Meaning |
|---|---|---|
| `gpu.index` | `0` | NVML device index |
| `gpu.reserve_mib` | `512` | VRAM that is always kept free |
| `gpu.sample_hz` | `2` | NVML sampling rate; faster while a job runs |
| `admin.listen` | `127.0.0.1:9400` | Address of the admin listener |
| `state_file` | `/var/lib/gpusched/state.json` | Learned peaks and LRU history |
| `defaults.queue_timeout` | `0` (none) | How long a request may wait for VRAM before a 503. `0` or left out: no deadline, it waits as long as it needs. A non-zero value must be at least `1h` |
| `defaults.idle_stop_after` | `30m` | Stop an idle service after this long even without pressure; `0` = never |
| `defaults.start_timeout` | `1h` | Dead-process guard: how long a started service has to become ready before gpusched gives up on the start (502). At least `1h` |
| `defaults.busy_grace` | `60s` | A service counts as busy this long after its last request |
| `services` | required | Map of service name to service; at least one |

### Per service (`services.<name>`)

| Field | Default | Meaning |
|---|---|---|
| `listen` | required | Address gpusched listens on for this service; must be unique |
| `upstream` | required | `http://` or `https://` URL of the real service |
| `lifecycle` | required | How to start and stop it; see drivers below |
| `ready.path` | none | Path polled after a start until it returns 200. Without it, gpusched waits for a TCP connection to the upstream |
| `vram_mib` | 0 (unknown) | Floor and initial guess for the peak. A higher learned peak wins |
| `priority` | `interactive` | `interactive` or `batch`. Interactive requests are served first |
| `pin` | `false` | Never evict this service |
| `keep_loaded` | `false` | Keep this service loaded while nothing else needs its VRAM: `true`, or a mapping; see below |
| `queue_timeout` | `defaults.queue_timeout` | Per-service queue wait; `0` = no deadline |
| `idle_stop_after` | `defaults.idle_stop_after` | Per-service idle stop |
| `start_timeout` | `defaults.start_timeout` | Per-service dead-process guard; at least `1h` |
| `busy.probe` | none | Probe for jobs that outlive the HTTP call: `path`, `expr`, `interval` (default `1s`) and `timeout` (default `5s`, per request); see below |
| `busy.grace` | `defaults.busy_grace` | Per-service grace after the last request. Protects against batch requests and idle stop only; an interactive request may end it |
| `passthrough` | `[{method: GET}, {method: HEAD}]` with a `busy.probe`, else none | Requests that start no GPU work (status polls, page loads): a list of `{method, path}` matchers, path is a prefix, both must match when both are set. A match to a running service is proxied at once with no reservation and does not make it busy. `[]` turns it off. On a service with `models`, a match goes to the server itself even if the body names a model, so list the calls that load none (Ollama's `POST /api/show`) |
| `unload` | none | Ordered unload actions: `{http: {method, path, body}}` or `stop`. `method` defaults to `POST`; `GET`, `POST`, `PUT`, `DELETE`, `PATCH` are allowed. `stop` is not allowed with driver `none` |
| `models` | none | Per-model units for Ollama-style servers; see below |

Without `unload`, a service is unloaded the way its driver stops it.

An unload stops at the first action that frees the VRAM. If that is an `http` action and actions remain (ComfyUI: `/free`, then `stop`), the service keeps running with what it still holds (a CUDA context) and shows as `parked`: it counts as stopped for admission, its leftover VRAM counts as its own, and passthrough requests still reach it. The remaining actions run when `idle_stop_after` has passed since its last use, when it is evicted to make room, or on a manual unload. A request that needs the GPU starts it again (a no-op start, since it is running).

### Keep a service loaded

`pin` makes jobs that need the room fail or wait, and `idle_stop_after: 0` only stops the idle stop: once evicted, the service stays out until its next request, which then waits for the load. `keep_loaded` is for a service that should answer at once but must not be in the way. gpusched loads it at start, evicts it only for a job that needs the room (after every other idle service), and loads it again without a request.

It is loaded again once its VRAM is free, nothing is queued and no service is starting or stopping, all for `settle`. It only takes free VRAM: it never evicts another service, so it waits until an idle one that fills the GPU stops or unloads. A job that needs the room while it is loading stops the load and goes first. A request for the service itself joins the load. A failed load is tried again after 1 minute, then 2, up to 30. After a manual unload the service stays out until its next request.

| Field | Default | Meaning |
|---|---|---|
| `settle` | `30s` | How long there must have been room, with nothing queued |
| `vram_mib` | the service's peak | What loading reserves: the most the service holds while it loads and runs `warm`, which can be well above what it holds idle afterwards. If that is less than the service's peak, set it, so the service can load beside another one |
| `warm` | none | For a service that loads its model on the first request: `{http: {method, path, body}}` to the upstream, or `{exec: [command, args...]}` run inside its container (drivers `docker` and `compose`; exit code 0 means loaded). Bounded at 5 minutes |

```yaml
asr:
  vram_mib: 7000            # peak of a long job
  keep_loaded:
    vram_mib: 5600          # peak while loading and warming
    warm: { http: { path: /load } }
```

`keep_loaded` cannot be combined with `idle_stop_after` or `models`.

### Lifecycle drivers

`lifecycle` takes `driver` plus the fields for that driver.

| Driver | Fields | Start | Stop | Limits |
|---|---|---|---|---|
| `docker` | `container` | `docker start` | `docker stop` | The container must already exist |
| `compose` | `file`, `service` | `docker compose -f <file> up -d <service>` | `docker compose -f <file> stop <service>` | The file path must be the same inside the container as on the host |
| `systemd` | `unit`, `user` (`true` for a `--user` unit) | `systemctl start` | `systemctl stop` | Needs gpusched on the host, not in the container image: the container cannot reach the host's systemd, and `systemctl --user` never works there. In a container gpusched exits at startup with an error if the config has a systemd service and `systemctl` cannot reach the bus |
| `command` | `start`, `stop`, `pidfile` (optional) | `sh -c "<start>"` | `sh -c "<stop>"` | Runs inside gpusched's container (or on the host if gpusched runs there). With `pidfile` (absolute path, written by the service or its start command), gpusched reads the PID after start, attributes the process tree's VRAM to the service and uses the PID for status. Without it the service's VRAM counts as foreign (logged at startup) |
| `none` | optional `container`, or `unit` (and `user`) | already running | n/a | Only `unload` actions apply; used for Ollama, vLLM and similar. `container` or `unit` is only an attribution hint: the VRAM of that container's or unit's processes counts as the service's instead of foreign. gpusched never starts or stops it |

### Busy detection

By default a service is busy while a proxied request is in flight. That is right for synchronous APIs. Open WebSocket connections do not count, so a browser tab left open does not pin a service.

Some services accept a job and return at once. Give those a `busy.probe`: gpusched polls `path` while the service is loaded (every `interval`, default `1s`, each request bounded by `timeout`, default `5s`) and evaluates the jq expression `expr` on the JSON reply. Any result other than false or null means busy.

A probe that fails or times out keeps the last answer, with one exception: if a request was admitted to the service since the last probe that answered idle, the service counts as busy until a probe answers again. A service that is too busy loading models to answer (ACE-Step's first job) therefore never looks idle. Raise `timeout` for such a service; mlbox uses `60s` for ACE-Step. The probe is paused before gpusched stops the service, so a deliberate stop logs no probe failures.

```yaml
# ComfyUI: running or pending jobs
busy:
  probe: { path: /queue, expr: '(.queue_running + .queue_pending) | length > 0' }

# AUTOMATIC1111: /sdapi/v1/progress also sees jobs started from its web UI
busy:
  probe: { path: /sdapi/v1/progress, expr: '.state.job_count > 0 or .progress > 0' }
```

With a `busy.probe`, GET and HEAD requests pass straight through while the service runs (`passthrough`), so a client polling ComfyUI's `/history` or loading a web UI page does not wait for VRAM. For a synchronous API, where any request may be GPU work, list the light ones yourself, for example `passthrough: [{ method: GET }, { method: POST, path: /api/show }]` for Ollama (`/api/tags`, `/api/ps`, model details).

Check an expression against the live service first: `curl -s host:port/queue | jq '(.queue_running + .queue_pending) | length > 0'`.

### Models block (Ollama)

For a server that hosts several models, set `lifecycle: { driver: none }` and a `models` block. Each model becomes its own unit, chosen by the request body.

| Field | Meaning |
|---|---|
| `key` | Where the model name is in the request: `json:<jq path>`, for example `json:.model` |
| `unload` | HTTP action that unloads one model; `{{.Model}}` is replaced by the name |
| `loaded.probe` | `path` and `expr` (and optional `interval`, default `5s`); the expression returns the list of loaded model names. For Ollama, `/api/ps` with `[.models[].name]` |
| `tags` | Optional path of the installed-model list, for Ollama `/api/tags`. With it, a request for a model that is not installed (a typo, or not pulled) gets no unit and goes straight to the server with no reservation, so Ollama answers 404 at once; and a model never loaded before starts from an estimate of its peak (file size plus 20%, plus 1 GiB, or better with `show`) instead of the whole GPU. The list is cached and fetched again on a miss, at most every 2 s |
| `show` | Optional path of the model details, for Ollama `/api/show` (needs `tags`). The estimate for a model never loaded is then its file size plus its KV cache, computed from the architecture in `model_info` (layers, KV heads, key and value lengths) for the context Ollama will use: the model's `num_ctx` parameter, else `context_length`, else the model's own context length capped at 32768. It falls back to the `tags` formula when the reply lacks those fields |
| `context_length` | The server's default context in tokens, for `show`: `OLLAMA_CONTEXT_LENGTH` if set, else what Ollama picks for the GPU (32768 on a 24 GB card with Ollama 0.32; the runner log prints `n_ctx`). With `OLLAMA_NUM_PARALLEL` above 1, multiply by it. Default 0 (unknown) |
| `kv_cache_type` | `OLLAMA_KV_CACHE_TYPE`, for `show`: `f16` (default), `q8_0` or `q4_0` |
| `vram_mib` | Map of model name to its peak MiB |

```yaml
ollama:
  listen: ":11434"
  upstream: "http://127.0.0.1:11435"
  lifecycle: { driver: none, container: ollama }   # container: attribution hint only
  models:
    key: json:.model
    unload: { http: { method: POST, path: /api/generate, body: '{"model":"{{.Model}}","keep_alive":0}' } }
    loaded: { probe: { path: /api/ps, expr: '[.models[].name]' } }
    tags: /api/tags
    show: /api/show
    context_length: 32768
    vram_mib: { "qwen3:14b": 14400 }
```

Move Ollama itself to the `upstream` port so gpusched can take over the port clients already use.

Each loaded model's VRAM is the `size_vram` that `/api/ps` reports, and that size is also the model's learned peak until footprint learning has more. With the attribution hint, what the Ollama process holds beyond its models (a CUDA context per runner, about 450 MiB on mlbox) stays on the `ollama` unit; without it, it counts as foreign. While a model is loading and `/api/ps` does not list it yet, the VRAM the server gained since its start is counted on that model, and gpusched polls `/api/ps` every second, and right after each model request, until it is listed. That growth only counts for admission: a model's learned peak comes from its `size_vram` alone, and the `ollama` unit learns nothing while a model loads or while a model that `/api/ps` stopped listing may still hold its memory, so neither takes in a runner's CUDA context or a model Ollama is swapping out.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--config` | `/etc/gpusched.yaml` | Config file |
| `--check` | off | Validate the config, print the service count and exit |
| `--probe-gpu` | off | Print VRAM per process and the service each belongs to, then exit |
| `--fake-gpu <MiB>` | 0 (use NVML) | Development: an in-memory GPU of this size with no processes |
| `--debug` | off | Log at debug level |

Logs are JSON on stderr, one line per admission, eviction and unload with the numbers that decided it.

## Admin endpoints and metrics

All on `admin.listen`.

| Endpoint | Meaning |
|---|---|
| `GET /status` | GPU totals, each unit's state, used, peak and reserved VRAM, the queue and recent events |
| `GET /metrics` | Prometheus metrics |
| `POST /services/<name>/start` | Admit and start a service (evicting others if needed), leave it idle. Add `?model=<name>` for an Ollama model |
| `POST /services/<name>/unload` | Unload a service or model (`?model=`). On a parked service, runs its remaining unload actions (stop). `409` if it is busy or not loaded |

Every proxied response carries `X-GPU-Wait-Ms`, the time spent waiting for admission. A client can send `X-GPU-Priority: batch` to lower its own request.

Metrics: `gpusched_admissions_total`, `gpusched_passthrough_total` (light requests, not counted in admissions), `gpusched_rejections_total`, `gpusched_queue_wait_seconds`, `gpusched_evictions_total` (by reason: evict, idle, manual), `gpusched_unload_failures_total`, `gpusched_cold_starts_total` (`keep_loaded` loads included), `gpusched_start_failures_total`, `gpusched_queue_length`, `gpusched_vram_used_mib`, `gpusched_vram_peak_mib`, `gpusched_vram_reserved_mib`, `gpusched_unit_state` and `gpusched_gpu_mib` (kinds: total, used, foreign, reserve, headroom).

## How admission and eviction work

A request is admitted when the service's expected peak minus what it already holds fits in the headroom: total VRAM, minus `reserve_mib`, minus VRAM held by processes gpusched does not manage ("foreign"), minus what every other service has reserved. A busy service reserves its peak; an idle one reserves what it holds. Requests that match `passthrough` go straight to a running service. If the request does not fit, gpusched unloads idle services (not busy, not in grace, not pinned) in least-recently-used order until it does, waiting for NVML to confirm each release. For an interactive request, grace does not protect a service that has nothing in flight: its grace is ended (it then reserves only what it holds) and, if that is not enough, it may be unloaded too. If even that is not enough, the request waits in a queue, interactive before batch and first in first out within a class, with a limited backfill rule. With no `queue_timeout` (the default) it waits as long as it needs; with one set, it gets a 503 after that long. A request that could never fit gets a 507 at once. Sections 5 and 6 of [docs/design.md](docs/design.md) have the details, including footprint learning.

## Known limitations

- A service with `driver: none` and no attribution hint (`container` or `unit`) has its process VRAM counted as foreign. Without a `models` block (a single-model vLLM, say), it is then counted again as its own reservation while busy.
- Without `models.tags`, a model that is not in `models.vram_mib` and has not been seen in Ollama's loaded list has an unknown peak, so the first request for it unloads everything else; and a request for a model that does not exist creates a unit and can evict idle models before Ollama answers 404. With `models.tags` alone, the estimate for a model never loaded is only a guess: a long context can need more (qwen3:14b: estimate 11640 MiB, real 13708 at ctx 32768). With `models.show` it counts the KV cache (qwen3:14b: 13967), but it assumes one parallel slot and full attention on every layer (sliding-window models come out high), and it is only as right as `context_length`.
- A service whose `busy.probe` stops answering after a request was admitted stays busy (never evicted or idle-stopped) until the probe answers again or the service stops. An open WebSocket admitted to it counts as such a request.
- The `systemd` driver needs gpusched on the host, and `command` services without a `pidfile` have their VRAM counted as foreign (see the driver table).
