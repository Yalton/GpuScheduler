#!/usr/bin/env bash
# Jenkins stack-deploy entry point for gpusched on mlbox (run with --no-pull).
set -euo pipefail
cd "$(dirname "$0")/.."
TAG="$(git rev-parse --short HEAD)"
docker build -t "gpusched:${TAG}" .
GPUSCHED_IMAGE="gpusched:${TAG}" docker compose -f deploy/mlbox/compose.yaml up -d --remove-orphans
if [ -x deploy/mlbox/smoke.sh ]; then
  deploy/mlbox/smoke.sh
fi
