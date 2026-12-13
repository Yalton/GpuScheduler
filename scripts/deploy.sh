#!/usr/bin/env bash
# Jenkins stack-deploy entry point for gpusched on mlbox (run with --no-pull).
set -euo pipefail
cd "$(dirname "$0")/.."
TAG="$(git rev-parse --short HEAD)"
docker build -t "gpusched:${TAG}" .
GPUSCHED_IMAGE="gpusched:${TAG}" docker compose -f deploy/mlbox/compose.yaml up -d --remove-orphans
# The recreated container needs a moment before it accepts connections; a
# smoke request sent earlier fails with http=000. Wait for the admin API
# (published on loopback, GPUSCHED_ADMIN overrides it) for up to 60 s.
ADMIN=${GPUSCHED_ADMIN:-http://127.0.0.1:9400}
for _ in $(seq 1 60); do
  curl -sf -m 2 -o /dev/null "$ADMIN/status" && break
  sleep 1
done
curl -sf -m 5 -o /dev/null "$ADMIN/status" || { echo "gpusched admin $ADMIN/status not answering after 60 s" >&2; exit 1; }
if [ -x deploy/mlbox/smoke.sh ]; then
  deploy/mlbox/smoke.sh
fi
