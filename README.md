# gpusched

gpusched is a reverse proxy that sits in front of the services on your GPU. It starts a service only when its VRAM fits, unloads idle services (least recently used first) to make room, and queues the request when nothing can be freed. It never interrupts a running job.

```text
clients ──> gpusched (one listener per service)
              │  admission, queue, eviction
              ├──> lifecycle drivers: docker | compose | systemd | command | none
              ├──> NVML: free VRAM and VRAM per process
              └──> your services (containers, units, processes)
```

## Who it is for

Use it when several services share one GPU and their combined VRAM does not fit, for example an image generator, a speech model and an LLM server on a single 24 GB card. If everything you run fits at once, you do not need it.

## Quick start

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

## An example

Try it without a GPU: start gpusched with `--fake-gpu 24576` (an in-memory GPU with 24576 MiB and no processes) and a one-service config, then ask for its status:

```bash
gpusched --config gpusched.yaml --fake-gpu 24576 &
curl -s localhost:9400/status
```

```json
{
  "gpu": {
    "total_mib": 24576,
    "used_mib": 0,
    "foreign_mib": 0,
    "reserve_mib": 512,
    "headroom_mib": 24064
  },
  "services": [
    {
      "name": "asr",
      "listen": ":18001",
      "state": "idle",
      "used_mib": 0,
      "peak_mib": 5500,
      "reserved_mib": 0,
      "in_flight": 0
    }
  ],
  "queue": []
}
```

Nothing is attributed to services in fake-GPU mode, so it is only good for checking the config, the proxying and `/status`. With a real GPU, the same status shows each service's live VRAM once its first request has run.

## Configuration

One YAML file, default `/etc/gpusched.yaml`. Unknown keys are errors. The required part is a `services` map; each service needs a `listen` address, an `upstream` URL and a `lifecycle` driver (`docker`, `compose`, `systemd`, `command` or `none`). Everything else has a default — see [examples/single-gpu.yaml](examples/single-gpu.yaml), which shows most of it, and the full reference in [docs/config.md](docs/config.md).

## Status and known limits

Stable enough to run several inference services on one GPU daily; the config surface is large and still growing.

- A service with `driver: none` and no attribution hint (`container` or `unit`) has its process VRAM counted as foreign. Without a `models` block (a single-model vLLM, say), it is then counted again as its own reservation while busy.
- Without `models.tags`, a model that is not in `models.vram_mib` and has not been seen in Ollama's loaded list has an unknown peak, so the first request for it unloads everything else; and a request for a model that does not exist creates a unit and can evict idle models before Ollama answers 404. With `models.tags` alone, the estimate for a model never loaded is only a guess: a long context can need more (qwen3:14b: estimate 11640 MiB, real 13708 at ctx 32768). With `models.show` it counts the KV cache (qwen3:14b: 13967), but it assumes one parallel slot and full attention on every layer (sliding-window models come out high), and it is only as right as `context_length`.
- A service whose `busy.probe` stops answering after a request was admitted stays busy (never evicted or idle-stopped) until the probe answers again or the service stops. An open WebSocket admitted to it counts as such a request.
- The `systemd` driver needs gpusched on the host, and `command` services without a `pidfile` have their VRAM counted as foreign (see the driver table in docs/config.md).

## Development

```bash
go vet ./... && go test -race ./...
```

Logs are JSON on stderr, one line per admission, eviction and unload with the numbers that decided it. The design, including admission, eviction, queueing and footprint learning, is in [docs/design.md](docs/design.md).

## License

MIT. See [LICENSE](LICENSE).
