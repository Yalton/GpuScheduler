# gpusched container image (docs/design.md sections 3, 9 and 11).
#
# Run:
#   docker run -d --name gpusched \
#     --gpus all -e NVIDIA_DRIVER_CAPABILITIES=utility \
#     --pid=host \
#     -v /var/run/docker.sock:/var/run/docker.sock \
#     -v $PWD/gpusched.yaml:/etc/gpusched.yaml:ro \
#     -v gpusched-state:/var/lib/gpusched \
#     --network host gpusched
#
# - NVML (libnvidia-ml.so) is not in the image: the NVIDIA container runtime
#   mounts it with --gpus all; the "utility" capability is all gpusched needs.
# - --pid=host is required (gpusched-5e8): NVML reports host PIDs, and VRAM is
#   attributed to services through /proc/<pid>/cgroup. In a private PID
#   namespace every process silently counts as foreign.
# - The Docker socket is needed by the docker and compose drivers and by
#   attribution (container ID to name). The image has the docker CLI and the
#   compose plugin for the compose driver; mount the compose project
#   directories at the same paths as on the host, so lifecycle.file and the
#   compose labels match.
# - The systemd driver does not work from inside this container (systemctl is
#   not installed and cannot reach the host's systemd; `systemctl --user`
#   needs the user's session bus): run gpusched on the host for systemd
#   services. gpusched exits at startup with an error if it detects this
#   combination. The command driver runs its commands inside the container;
#   set lifecycle.pidfile so the service's VRAM is attributed to it.
#
# Config: /etc/gpusched.yaml. State (learned footprints): /var/lib/gpusched.

# go-nvml needs cgo, so build on glibc and run on glibc.
FROM golang:1.26.12-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/gpusched ./cmd/gpusched

FROM debian:bookworm-20260918-slim@sha256:3783cc01769c7b2b1b83a5c5ad96c815348e28ed7da68e2e3687004faa906251
# docker CLI and compose plugin from Docker's apt repository (compose driver).
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && install -m 0755 -d /etc/apt/keyrings \
 && curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc \
 && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian bookworm stable" \
      > /etc/apt/sources.list.d/docker.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends docker-ce-cli docker-compose-plugin \
 && apt-get purge -y curl && apt-get autoremove -y \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /var/lib/gpusched
COPY --from=build /out/gpusched /usr/local/bin/gpusched
ENV NVIDIA_VISIBLE_DEVICES=all \
    NVIDIA_DRIVER_CAPABILITIES=utility
VOLUME /var/lib/gpusched
EXPOSE 9400
ENTRYPOINT ["/usr/local/bin/gpusched"]
CMD ["--config", "/etc/gpusched.yaml"]
