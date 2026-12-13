#!/usr/bin/env bash
# Roll mlbox back from gpusched to Traefik + Sablier and Ollama on :11434.
# Run on the GPU host as the account that owns the stack files (docker group; no root needed):
#
#   bash ~/Documents/Docker/gpusched/rollback.sh [BACKUP_DIR] [--ollama-only]
#
# BACKUP_DIR defaults to the newest ~/gpusched-backup-*/ that has a files/
# directory (the pre-switch files, under files/<absolute path>). Backups made
# for later gpusched updates hold only gpusched's own files and are skipped.
#
# Full rollback: stop and remove the gpusched container, restore the Traefik,
# Sablier and Ollama files, recreate Ollama (publishes 0.0.0.0:11434 again,
# leaves sablier-net) and Traefik + Sablier (publish the six GPU ports again).
# The GPU service containers are not touched: Sablier stops them after its
# session timeout, as before.
#
# --ollama-only: keep gpusched for the six GPU services but give :11434 back
# to Ollama (use if the Ancilla gateway misbehaves behind gpusched). This
# restores only the Ollama compose file and restarts gpusched with a config
# that has no ollama service.
set -euo pipefail

OLLAMA_ONLY=0
BACKUP=""
for a in "$@"; do
  case "$a" in
    --ollama-only) OLLAMA_ONLY=1 ;;
    -h|--help) sed -n 2,20p "$0"; exit 0 ;;
    *) BACKUP="$a" ;;
  esac
done
if [ -z "$BACKUP" ]; then
  BACKUP=$(ls -d "$HOME"/gpusched-backup-*/files/ 2>/dev/null | sort | tail -1 || true)
  BACKUP=${BACKUP%/files/}
fi
BACKUP=${BACKUP%/}
[ -d "$BACKUP/files" ] || { echo "no backup at '$BACKUP' (want BACKUP_DIR/files/...)" >&2; exit 1; }

GPUSCHED_DIR=$HOME/Documents/Docker/gpusched
SABLIER_DIR=$HOME/Documents/Docker/sablier
OLLAMA_DIR=$HOME/Documents/Docker/Ollama

restore() { # restore one absolute path from the backup
  local f=$1
  [ -f "$BACKUP/files$f" ] || { echo "missing in backup: $f" >&2; exit 1; }
  cp -a "$BACKUP/files$f" "$f"
  echo "restored $f"
}

if [ "$OLLAMA_ONLY" = 1 ]; then
  echo "== Ollama-only rollback from $BACKUP"
  # gpusched must let go of :11434 before Ollama can bind it.
  if [ -f "$GPUSCHED_DIR/gpusched.yaml" ]; then
    cp -a "$GPUSCHED_DIR/gpusched.yaml" "$GPUSCHED_DIR/gpusched.yaml.with-ollama"
    python3 - "$GPUSCHED_DIR/gpusched.yaml" <<'EOF'
import re, sys
p = sys.argv[1]
s = open(p).read()
# Drop the "  ollama:" service block (up to the next 2-space-indented key or comment line at that level).
s2 = re.sub(r"\n  ollama:\n(?:(?:    .*|\s*)\n)*", "\n", s)
if s2 == s:
    sys.exit("ollama block not found in " + p)
open(p, "w").write(s2)
EOF
    sed -i 's/^\(\s*- "11434:11434".*\)$/#\1/' "$GPUSCHED_DIR/compose.yaml"
    docker compose -f "$GPUSCHED_DIR/compose.yaml" up -d --force-recreate
  fi
  restore "$OLLAMA_DIR/docker-compose.yml"
  docker compose -f "$OLLAMA_DIR/docker-compose.yml" up -d
  docker network disconnect sablier-net ollama-ollama-1 2>/dev/null || true
  sleep 3
  curl -sf -m 10 -o /dev/null http://127.0.0.1:11434/api/tags && echo "ok: Ollama answers on :11434" || echo "WARN: Ollama not answering on :11434 yet"
  exit 0
fi

echo "== Full rollback from $BACKUP"

# 1. Stop gpusched so the ports are free. Keep its state volume.
if docker inspect gpusched >/dev/null 2>&1; then
  if [ -f "$GPUSCHED_DIR/compose.yaml" ]; then
    docker compose -f "$GPUSCHED_DIR/compose.yaml" down
  else
    docker rm -f gpusched
  fi
fi
docker rm -f gpusched-dryrun >/dev/null 2>&1 || true

# 2. Restore the files.
restore "$SABLIER_DIR/docker-compose.yml"
restore "$SABLIER_DIR/traefik/traefik.yml"
restore "$SABLIER_DIR/traefik/dynamic.yml"
restore "$OLLAMA_DIR/docker-compose.yml"

# 3. Ollama back on 0.0.0.0:11434, off sablier-net.
docker compose -f "$OLLAMA_DIR/docker-compose.yml" up -d
docker network disconnect sablier-net ollama-ollama-1 2>/dev/null || true

# 4. Traefik + Sablier back on the six GPU ports.
docker compose -f "$SABLIER_DIR/docker-compose.yml" up -d --force-recreate

# 5. Quick check.
sleep 5
for p in 8001 8880 8060 7860 8188 8002 11434; do
  if ss -ltn "( sport = :$p )" | grep -q LISTEN; then echo "port $p: listening"; else echo "port $p: NOT LISTENING"; fi
done
docker ps --filter name=traefik --filter name=sablier --filter name=ollama-ollama-1 --format '{{.Names}}\t{{.Status}}\t{{.Ports}}'
echo "Rolled back. Verify one request per service: bash $GPUSCHED_DIR/smoke.sh"
