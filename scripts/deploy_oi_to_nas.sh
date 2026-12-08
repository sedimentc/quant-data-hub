#!/usr/bin/env bash
# Deploy Multi-Exchange OI Anomaly Monitor updates to UGREEN NAS (/volume2/docker/quant-data-hub/src)
# Strictly follows HANDOFF.md operational rules:
#   - Uses legacy scp (-O) for UGREEN NAS compatibility
#   - Uses -o PreferredAuthentications=password -o PubkeyAuthentication=no to avoid 20s macOS SSH stall
#   - Verifies py_compile inside quant-api before restarting ONLY quant-api & quant-daily-scheduler
#   - Never touches mac-mini-1 :443/:8443 or running backfill containers (quant-phase1-runner / quant-csi1000)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MAC_MINI="${MAC_MINI_SSH_HOST:-liu3@100.108.78.8}"
NAS_HOST="${NAS_SSH_HOST:-pfg@192.168.110.79}"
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
ENV_PATCH_LOCAL="/tmp/quant_oi_env_patch_$(date +%Y%m%d_%H%M%S).env"
umask 077
tar -czf "$TAR_LOCAL" "${FILES[@]}"
python3 - "$REPO_ROOT/.env" "$ENV_PATCH_LOCAL" <<'PYENV'
import pathlib, sys
src_p, dst_p = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
allowed = {"BYBIT_API_KEY", "BYBIT_API_SECRET", "OKX_API_KEY", "OKX_API_SECRET", "OKX_API_PASSPHRASE"}
lines = []
if src_p.exists():
    for raw in src_p.read_text(encoding="utf-8").splitlines():
        s = raw.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        k, v = k.strip(), v.strip()
        if k in allowed and v:
            lines.append(f"{k}={v}")
dst_p.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
print("Prepared NAS env patch keys:", [ln.split("=", 1)[0] for ln in lines])
PYENV
TAR_NAME="$(basename "$TAR_LOCAL")"
ENV_PATCH_NAME="$(basename "$ENV_PATCH_LOCAL")"
ls -lh "$TAR_LOCAL"

cleanup() { rm -f "$TAR_LOCAL" "$ENV_PATCH_LOCAL"; }
trap cleanup EXIT

# Auto-detect direct LAN vs remote Tailscale via mac-mini-1 (use real SSH banner check so Clash/Mihomo TUN fake TCP accept never false-positives)
if ssh-keyscan -T 2 192.168.110.79 2>/dev/null | grep -q "ssh-"; then
  echo "=== [2/4] Direct LAN detected -> uploading tarball & env patch to NAS ($NAS_HOST) ==="
  scp -q -O "${SSH_OPTS[@]}" "$TAR_LOCAL" "$ENV_PATCH_LOCAL" "${NAS_HOST}:/tmp/"
  echo "=== [3/4] Extracting, upserting NAS .env, verifying & recreating quant-api on NAS ==="
  ssh "${SSH_OPTS[@]}" "$NAS_HOST" bash -s -- "$TAR_NAME" "$ENV_PATCH_NAME" <<'REMOTE_NAS'
set -euo pipefail
TAR_NAME="$1"
ENV_PATCH_NAME="$2"
HUB_DIR="/volume2/docker/quant-data-hub"
tar -xzf "/tmp/${TAR_NAME}" -C "$HUB_DIR/"
sudo python3 - "/tmp/${ENV_PATCH_NAME}" "${HUB_DIR}/.env" <<'PYMERGE'
import os, pathlib, shutil, sys, time
patch_p, env_p = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
updates = dict(l.split("=", 1) for l in patch_p.read_text(encoding="utf-8").splitlines() if "=" in l)
if updates and env_p.exists():
    ts = time.strftime("%Y%m%d_%H%M%S")
    bak_p = pathlib.Path(f"{env_p}.bak_{ts}")
    shutil.copy2(env_p, bak_p)
    os.chmod(bak_p, 0o600)
    cur = env_p.read_text(encoding="utf-8").splitlines()
    out, seen = [], set()
    for ln in cur:
        s = ln.strip()
        k = s.split("=", 1)[0].strip() if ("=" in s and not s.startswith("#")) else ""
        if k in updates:
            out.append(f"{k}={updates[k]}")
            seen.add(k)
        else:
            out.append(ln)
    for k, v in updates.items():
        if k not in seen:
            out.append(f"{k}={v}")
    tmp_p = pathlib.Path(f"{env_p}.tmp_{ts}")
    tmp_p.write_text("\n".join(out) + "\n", encoding="utf-8")
    os.chmod(tmp_p, 0o600)
    os.replace(tmp_p, env_p)
    print("NAS .env keys synced:", sorted(updates.keys()))
PYMERGE
rm -f "/tmp/${TAR_NAME}" "/tmp/${ENV_PATCH_NAME}"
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
if $DCMD compose version >/dev/null 2>&1; then
  $DCMD compose -p docker -f "${HUB_DIR}/docker/docker-compose.nas.yml" up -d --no-deps quant-api
  $DCMD restart quant-daily-scheduler
else
  $DCMD restart quant-api quant-daily-scheduler
fi
REMOTE_NAS
else
  echo "=== [2/4] Remote network detected -> uploading via mac-mini-1 ($MAC_MINI) to NAS ($NAS_HOST) ==="
  echo "  -> Step 2a: Enter mac-mini-1 (liu3) password once to upload tarball:"
  scp -q "${SSH_OPTS[@]}" "$TAR_LOCAL" "$ENV_PATCH_LOCAL" "${MAC_MINI}:/tmp/"
  echo "  -> Step 2b: Forwarding from mac-mini-1 to NAS (enter liu3 then NAS pfg password):"
  ssh -t "${SSH_OPTS[@]}" "$MAC_MINI" "scp -q -O -o PreferredAuthentications=password -o PubkeyAuthentication=no /tmp/${TAR_NAME} /tmp/${ENV_PATCH_NAME} ${NAS_HOST}:/tmp/ && rm -f /tmp/${TAR_NAME} /tmp/${ENV_PATCH_NAME} && ssh -t -o PreferredAuthentications=password -o PubkeyAuthentication=no ${NAS_HOST} 'HUB_DIR=/volume2/docker/quant-data-hub && tar -xzf /tmp/${TAR_NAME} -C \$HUB_DIR/ && sudo python3 -c \"import os,pathlib,shutil,time; p=pathlib.Path(\\\"/tmp/${ENV_PATCH_NAME}\\\"); e=pathlib.Path(\\\"\$HUB_DIR/.env\\\"); u=dict(l.split(\\\"=\\\",1) for l in p.read_text().splitlines() if \\\"=\\\" in l); ts=time.strftime(\\\"%Y%m%d_%H%M%S\\\"); shutil.copy2(e,f\\\"{e}.bak_{ts}\\\") if (u and e.exists()) else None; cur=e.read_text().splitlines() if e.exists() else []; seen=set(); out=[(f\\\"{l.split(chr(61),1)[0].strip()}={u[l.split(chr(61),1)[0].strip()]}\\\" if (chr(61) in l and not l.strip().startswith(chr(35)) and l.split(chr(61),1)[0].strip() in u and not seen.add(l.split(chr(61),1)[0].strip())) else l) for l in cur]+[f\\\"{k}={v}\\\" for k,v in u.items() if k not in seen]; t=pathlib.Path(f\\\"{e}.tmp_{ts}\\\"); t.write_text(chr(10).join(out)+chr(10)) if u else None; os.chmod(t,0o600) if u else None; os.replace(t,e) if u else None\" && rm -f /tmp/${TAR_NAME} /tmp/${ENV_PATCH_NAME} && (DCMD=docker; docker info >/dev/null 2>&1 || DCMD=\"sudo docker\"; \$DCMD exec quant-api python -m py_compile /app/src/quant_hub/config.py /app/src/quant_hub/collectors/oi_anomaly_collector.py /app/src/quant_hub/api/fee_profile.py /app/src/quant_hub/api/l2_depth.py /app/src/quant_hub/api/live_radar.py /app/src/quant_hub/api/alert_engine.py /app/src/quant_hub/api/oi_monitor.py /app/src/quant_hub/api/server.py && (\$DCMD compose -p docker -f \$HUB_DIR/docker/docker-compose.nas.yml up -d --no-deps quant-api && \$DCMD restart quant-daily-scheduler || \$DCMD restart quant-api quant-daily-scheduler))'"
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
