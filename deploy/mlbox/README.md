# gpusched on mlbox

mlbox (an RTX 4090 host, 24564 MiB; its LAN address is `GPUSCHED_LAN_IP` in
`.env`, for example `192.0.2.10`) runs gpusched in front of its six
GPU services and Ollama. It replaced Traefik + Sablier on 2026-10-12
(bead gpusched-72u.9). Design: `docs/design.md` sections 4, 7 and 9.

| Port | Service | Container (on `sablier-net`) |
|---|---|---|
| 8001 | Whisper | `whisper-api:8000` |
| 8003 | Parakeet ASR (OpenAI-compatible, own token) | `parakeet-api:8000` |
| 8880 | Kokoro TTS | `kokoro-tts:8880` |
| 8060 | speaker-inference | `speaker-inference:8060` |
| 8188 | ComfyUI / Wan2.2 | `wan22-comfyui:8188` |
| 8002 | ACE-Step | `acestep:8001` |
| 7870 | ACE-Step Gradio UI | `acestep-ui:7860` |
| 8004 | Chatterbox TTS (voice cloning) | `chatterbox-tts:8004` |
| 8005 | TRELLIS.2 image-to-3D (`agents/trellis-api`) | `trellis-api:8000` |
| 11434 | Ollama | `ollama-ollama-1:11434` |
| 127.0.0.1:9400 | gpusched admin (`/status`, `/metrics`) | |

The service ports are published on `GPUSCHED_LAN_IP` and `127.0.0.1` only.
The loopback publication keeps local callers such as the Ancilla gateway
working. `gpusched-lan-firewall.service` installs a `DOCKER-USER` rule that
rejects traffic to those published ports from outside the LAN
(`GPUSCHED_LAN_CIDR`, for example `192.0.2.0/24`).
This also covers routed traffic that reaches mlbox's LAN address through NAT;
UFW's `INPUT` rules alone do not cover Docker's forwarded traffic. No
gpusched port is published on IPv6. A Docker service drop-in requires the
firewall unit to succeed before Docker starts publishing ports.
UFW allows `11434/tcp` only from the LAN; its former IPv4 and
IPv6 `Anywhere` allowances were removed. Keep that UFW rule scoped to the
LAN when updating the host firewall.

The Ancilla GPU gateway (user unit `ancilla-gpu-gateway.service`, `:11436`) is
unchanged. Its upstream `127.0.0.1:11434` now reaches gpusched. Open WebUI
talks to Ollama through Ancilla (`host.docker.internal:11436`).

## Files

| In this directory | On mlbox |
|---|---|
| `gpusched.yaml` | `~/Documents/Docker/gpusched/gpusched.yaml` |
| `compose.yaml` | `~/Documents/Docker/gpusched/compose.yaml` |
| `rollback.sh` | `~/Documents/Docker/gpusched/rollback.sh` |
| `smoke.sh` | `~/Documents/Docker/gpusched/smoke.sh` (one request per service) |
| `gpusched-lan-firewall` | `/usr/local/sbin/gpusched-lan-firewall` |
| `gpusched-lan-firewall.service` | `/etc/systemd/system/gpusched-lan-firewall.service` |
| `docker-gpusched-firewall.conf` | `/etc/systemd/system/docker.service.d/10-gpusched-lan-firewall.conf` |

Files changed outside that directory (originals in
`~/gpusched-backup-20261012T204905Z/files/<absolute path>`, with a preflight
record in `.../preflight/`):

- `~/Documents/Docker/Ollama/docker-compose.yml`: port `11434:11434` became
  `127.0.0.1:11437:11434` (11435 belongs to localai-compat), and the service
  joined `sablier-net`.
- `~/Documents/Docker/sablier/docker-compose.yml`: the six GPU port
  publications were removed, plus a "retired" header.
- `~/Documents/Docker/sablier/traefik/dynamic.yml`: the GPU routers, Sablier
  middlewares and services were removed (`http: {}`).
- `traefik` and `sablier` containers are stopped. They served nothing else,
  and a running Sablier would stop containers that gpusched manages.

The GPU service compose files were not changed. Their `sablier.*` labels are
harmless while Sablier is stopped.

## Deploying and smoke test

Jenkins stack-deploy runs `scripts/deploy.sh` from this repository's checkout
on the host (`.deploy.json` names the target). It builds the image, runs
`docker compose up -d` with `deploy/mlbox/compose.yaml`, then runs
`smoke.sh`; a non-zero exit from `smoke.sh` fails the deploy. Host-only
settings live in the ignored `deploy/mlbox/.env`; `env.example` lists them.
The smoke test reads its secrets and the ComfyUI workflow from the files that
`SMOKE_WHISPER_ENV`, `SMOKE_SPEAKER_ENV` and `SMOKE_COMFY_WORKFLOW` name, and
prints `skipped` for a check whose variable is unset. The deploy user must be
able to read those files; copies can go in the ignored `deploy/mlbox/local/`.

## Operating

```bash
ssh USER@GPU_HOST
curl -s 127.0.0.1:9400/status | python3 -m json.tool    # units, VRAM, queue
curl -s 127.0.0.1:9400/metrics | grep ^gpusched_
docker logs -f gpusched                                 # JSON decisions
journalctl CONTAINER_NAME=gpusched -o cat --since -7d   # same, kept across recreates
curl -s -X POST 127.0.0.1:9400/services/comfyui/unload  # manual unload (409 if busy)
curl -s -X POST '127.0.0.1:9400/services/ollama/unload?model=qwen3:14b'
bash ~/Documents/Docker/gpusched/smoke.sh kokoro whisper  # or no args for all
```

Services start on the first request and stop after 30 min idle (Whisper:
90 min, because dictation uses it all day), or sooner when another request
needs the VRAM. Whisper's own idle timer is off (`ASR_IDLE_TIMEOUT=0` in
`~/Documents/Docker/Whisper_API/.env`), so gpusched's is the only one. Parakeet is
the exception: it is kept loaded (`keep_loaded`, gpusched-4sk). A job that needs
the room evicts it, and gpusched loads it again, with no request, 30 s after
there is room and nothing is queued. After an Ollama job that is Ollama's own
keep-alive (about 3 min) plus the load. `/status` marks it `keep_loaded`; the
log lines are `start` with `reason: keep_loaded`, then `reloaded`. To keep it out,
unload it by hand; it stays out until its next request. A request that waits gets an
`X-GPU-Wait-Ms` response header. A request waits in the queue as long as it needs
(no `queue_timeout`, so no 503 for waiting). Whisper, Kokoro, speaker and Ollama stay busy
for 10 s after their last request (`busy.grace`), the web UIs (A1111,
ComfyUI) and ACE-Step for 60 s; an interactive request does not wait for
another service's grace (gpusched-26j). GET and HEAD requests to a running
A1111, ComfyUI, ACE-Step or Ollama pass straight through without a VRAM
reservation (`passthrough`, gpusched-ckd), so status polls never queue.

## Updating gpusched

```bash
# on the workstation, in this repo
docker build -t gpusched:<tag> .
docker save gpusched:<tag> | gzip -1 | ssh USER@GPU_HOST 'gunzip | docker load'
scp deploy/mlbox/{gpusched.yaml,compose.yaml,rollback.sh,smoke.sh,gpusched-lan-firewall,gpusched-lan-firewall.service,docker-gpusched-firewall.conf} USER@GPU_HOST:Documents/Docker/gpusched/
# on mlbox as an admin account with sudo:
sudo install -m 0755 /home/USER/Documents/Docker/gpusched/gpusched-lan-firewall /usr/local/sbin/
sudo install -m 0644 /home/USER/Documents/Docker/gpusched/gpusched-lan-firewall.service /etc/systemd/system/
sudo install -d -m 0755 /etc/systemd/system/docker.service.d
sudo install -m 0644 /home/USER/Documents/Docker/gpusched/docker-gpusched-firewall.conf /etc/systemd/system/docker.service.d/10-gpusched-lan-firewall.conf
# the firewall reads the LAN address and range from here (see the script)
printf 'GPUSCHED_LAN_IP=<lan-ip>\nGPUSCHED_LAN_CIDR=<lan-cidr>\n' | sudo tee /etc/default/gpusched-lan-firewall >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable --now gpusched-lan-firewall.service
# on mlbox
cd ~/Documents/Docker/gpusched
# .env holds GPUSCHED_IMAGE and GPUSCHED_LAN_IP (the host address the service
# ports are published on; compose refuses to start without it)
printf 'GPUSCHED_IMAGE=gpusched:<tag>\nGPUSCHED_LAN_IP=<lan-ip>\n' > .env
docker run --rm -v $PWD/gpusched.yaml:/etc/gpusched.yaml:ro gpusched:<tag> -check
docker compose up -d
```

Restarting gpusched does not touch the services: it reconciles with the
running containers and Ollama's `/api/ps` at startup. Learned peaks live in
the `gpusched_gpusched-state` volume.

### Reverting the profiles update (2026-11-27)

`gpusched:d140f9d` added `profiles` (per-workflow reservations, design
section 4). `gpusched:3b17187` cannot parse a config with a `profiles`
block, so image and config go back together. ComfyUI's `--reserve-vram 9`
is independent: keep it or drop it.

```bash
cd ~/Documents/Docker/gpusched
cp gpusched.yaml.bak-20261127-pre-profiles gpusched.yaml
cp compose.yaml.bak-20261127-pre-profiles compose.yaml
sed -i 's/^GPUSCHED_IMAGE=.*/GPUSCHED_IMAGE=gpusched:3b17187/' .env
docker compose up -d
# optional: ComfyUI without --reserve-vram (recreate only while it is idle)
cd ~/Documents/Docker/Wan2.2-TI2V-5B
cp .env.bak-20261127-reservevram .env && docker compose up -d --no-start
```

## Switch (what was done on 2026-10-12)

1. Preflight and backup: record `docker ps -a`, `docker network ls`,
   `nvidia-smi`, `ss -ltnp`, the Ancilla journal and `docker inspect` of
   Ollama, Traefik and Sablier into `~/gpusched-backup-<UTC ts>/preflight/`;
   copy the three Sablier/Traefik files and the Ollama compose file into
   `~/gpusched-backup-<UTC ts>/files/` with `cp -a --parents`. Check that no
   GPU job is running (Traefik access log, `nvidia-smi`).
2. Dry run: gpusched with the same config (but `idle_stop_after: 0`) on
   loopback ports 18001 and up, admin 19400, while Traefik still owned the
   real ports. One Kokoro and one Whisper request through it, a cold start of
   speaker-inference, a manual unload, `/status` attribution. Then remove it.
3. Switch (about 3 s without a listener):
   ```bash
   # new files were staged as *.new and checked with docker compose config -q
   docker stop traefik sablier
   cd ~/Documents/Docker/Ollama && docker compose up -d     # recreates on 127.0.0.1:11437 + sablier-net
   cd ~/Documents/Docker/gpusched && docker compose up -d
   ```
4. Verify: `smoke.sh` against the LAN address, Ollama through `:11434` and
   through Ancilla `:11436`, Open WebUI's path, an eviction (Whisper idle,
   then the ComfyUI smoke workflow), `/status`, `/metrics`, and the Ancilla
   journal.

## Rollback

```bash
ssh USER@GPU_HOST bash ~/Documents/Docker/gpusched/rollback.sh
```

It uses the newest `~/gpusched-backup-*/` that has a `files/` directory (or the
directory you pass), so later backups of gpusched's own files (such as
`~/gpusched-backup-*-ckd/`) are skipped. It stops and removes the gpusched container (the state volume stays), restores
the four files, recreates Ollama on `0.0.0.0:11434` without `sablier-net`,
and recreates Traefik + Sablier with the six ports. Then check one request
per service through the old ports:

```bash
bash ~/Documents/Docker/gpusched/smoke.sh
```

If only the Ollama side misbehaves (for example the Ancilla gate stays
closed), give `:11434` back to Ollama and keep gpusched for the six GPU
services:

```bash
bash ~/Documents/Docker/gpusched/rollback.sh --ollama-only
```

That restores the Ollama compose file, drops the `ollama` block from
`gpusched.yaml` (the old one is kept as `gpusched.yaml.with-ollama`),
comments out the `11434` port in `compose.yaml`, and recreates both
containers.

None of this needs root. Nothing in `/var/log/gpu-vram` or the Ancilla unit
is touched by the switch or the rollback.
