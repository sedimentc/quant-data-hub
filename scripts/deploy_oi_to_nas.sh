#!/usr/bin/env bash
# Deploy Multi-Exchange OI Anomaly Monitor updates to UGREEN NAS (/volume2/docker/quant-data-hub/src)
# Strictly follows HANDOFF.md operational rules:
#   - Uses legacy scp (-O) for UGREEN NAS compatibility
#   - Uses -o PreferredAuthentications=password -o PubkeyAuthentication=no to avoid 20s macOS SSH stall
#   - Verifies py_compile inside quant-api before restarting ONLY quant-api & quant-daily-scheduler
#   - Never touches mac-mini-1 :443/:8443 or running backfill containers (quant-phase1-runner / quant-csi1000)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MAC_MINI="${MAC_MINI_SSH_HOST:-user@mac-mini-host}"
NAS_HOST="${NAS_SSH_HOST:-user@nas-host}"
NAS_SRC="/volume2/docker/quant-data-hub/src"
SSH_OPTS=(-o PreferredAuthentications=password -o PubkeyAuthentication=no -o ConnectTimeout=8)

FILES=(
  "src/quant_hub/config.py"
  "src/quant_hub/schemas.py"
  "src/quant_hub/storage.py"
  "src/quant_hub/jobs/daily_sync.py"
  "src/quant_hub/collectors/oi_anomaly_collector.py"
  "src/quant_hub/api/fee_profile.py"
  "src/quant_hub/api/l2_depth.py"
  "src/quant_hub/api/live_radar.py"
  "src/quant_hub/api/alert_engine.py"
  "src/quant_hub/api/oi_monitor.py"
  "src/quant_hub/api/oi_monitor_board.html"
  "src/quant_hub/api/radar_board.html"
  "src/quant_hub/api/server.py"
)

echo "=== [1/4] Local syntax check & tarball pack (13 files) ==="
cd "$REPO_ROOT"
python3 -m py_compile \
  src/quant_hub/config.py \
  src/quant_hub/schemas.py \
  src/quant_hub/storage.py \
  src/quant_hub/jobs/daily_sync.py \
  src/quant_hub/collectors/oi_anomaly_collector.py \
  src/quant_hub/api/fee_profile.py \
  src/quant_hub/api/l2_depth.py \
  src/quant_hub/api/live_radar.py \
  src/quant_hub/api/alert_engine.py \
  src/quant_hub/api/oi_monitor.py \
  src/quant_hub/api/server.py

TAR_LOCAL="/tmp/quant_oi_deploy_$(date +%Y%m%d_%H%M%S).tar.gz"
tar -czf "$TAR_LOCAL" "${FILES[@]}"
TAR_NAME="$(basename "$TAR_LOCAL")"
ls -lh "$TAR_LOCAL"

cleanup() { rm -f "$TAR_LOCAL"; }
trap cleanup EXIT

# Auto-detect direct LAN vs remote Tailscale via mac-mini-1
if nc -z -w 2 192.168.110.79 22 2>/dev/null; then
  echo "=== [2/4] Direct LAN detected -> uploading to NAS ($NAS_HOST) ==="
  scp -q -O "${SSH_OPTS[@]}" "$TAR_LOCAL" "${NAS_HOST}:/tmp/${TAR_NAME}"
  echo "=== [3/4] Extracting, verifying & restarting quant-api on NAS ==="
  ssh "${SSH_OPTS[@]}" "$NAS_HOST" bash -s -- "$TAR_NAME" <<'REMOTE_NAS'
set -euo pipefail
TAR_NAME="$1"
tar -xzf "/tmp/${TAR_NAME}" -C /volume2/docker/quant-data-hub/
rm -f "/tmp/${TAR_NAME}"
DCMD="docker"; docker info >/dev/null 2>&1 || DCMD="sudo docker"
$DCMD exec quant-api python -m py_compile \
  /app/src/quant_hub/config.py \
  /app/src/quant_hub/schemas.py \
  /app/src/quant_hub/storage.py \
  /app/src/quant_hub/jobs/daily_sync.py \
  /app/src/quant_hub/collectors/oi_anomaly_collector.py \
  /app/src/quant_hub/api/fee_profile.py \
  /app/src/quant_hub/api/l2_depth.py \
  /app/src/quant_hub/api/live_radar.py \
  /app/src/quant_hub/api/alert_engine.py \
  /app/src/quant_hub/api/oi_monitor.py \
  /app/src/quant_hub/api/server.py
$DCMD restart quant-api quant-daily-scheduler
REMOTE_NAS
else
  echo "=== [2/4] Remote network detected -> uploading via mac-mini-1 ($MAC_MINI) to NAS ($NAS_HOST) ==="
  echo "  -> Step 2a: Enter mac-mini-1 (liu3) password once to upload tarball:"
  scp -q "${SSH_OPTS[@]}" "$TAR_LOCAL" "${MAC_MINI}:/tmp/${TAR_NAME}"
  echo "  -> Step 2b: Forwarding from mac-mini-1 to NAS (enter liu3 then NAS pfg password):"
  ssh -t "${SSH_OPTS[@]}" "$MAC_MINI" "scp -q -O -o PreferredAuthentications=password -o PubkeyAuthentication=no /tmp/${TAR_NAME} ${NAS_HOST}:/tmp/${TAR_NAME} && rm -f /tmp/${TAR_NAME} && ssh -t -o PreferredAuthentications=password -o PubkeyAuthentication=no ${NAS_HOST} 'tar -xzf /tmp/${TAR_NAME} -C /volume2/docker/quant-data-hub/ && rm -f /tmp/${TAR_NAME} && (DCMD=docker; docker info >/dev/null 2>&1 || DCMD=\"sudo docker\"; \$DCMD exec quant-api python -m py_compile /app/src/quant_hub/api/oi_monitor.py /app/src/quant_hub/api/server.py /app/src/quant_hub/collectors/oi_anomaly_collector.py && \$DCMD restart quant-api quant-daily-scheduler)'"
fi

echo "=== [4/4] Verifying live NAS /oi-monitor & /v1/oi/overview ==="
for i in $(seq 1 20); do
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 4 "http://100.108.78.8:8088/oi-monitor" || true)
  if [ "$code" = "200" ]; then
    echo "ONLINE_OK: http://100.108.78.8:8088/oi-monitor (HTTP 200)"
    curl -s --max-time 30 "http://100.108.78.8:8088/v1/oi/overview?mode=anomaly&limit=5" | python3 -c "import sys,json; d=json.load(sys.stdin); print('LIVE_NAS_SUMMARY:', d.get('summary'), 'TOP3:', [(r['sym'], r['oi_to_circ_pct'], r['anomaly_tags']) for r in d.get('rows',[])[:3]])"
    exit 0
  fi
  sleep 1.5
done
echo "WARN: quant-api still warming up, check http://100.108.78.8:8088/oi-monitor in 10s"
