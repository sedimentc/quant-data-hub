"""LAN Receiver & C# Native Turbo Market Data Bridge for QPro (快期专业版 8813/8814 + ZIP/CSV Upload).

Supports BOTH:
- Turbo v3 (`/api/next_batch_job` + `/api/batch_result_gz`): 8 compiled native C# threads on Windows
  looping 35 pages (35,000 ticks) locally on `127.0.0.1:8814` per batch with `Expect100Continue=false`,
  `UseNagleAlgorithm=false`, `DefaultConnectionLimit=64`, and streaming Gzipped NDJSON back to Mac.
- Legacy v2 (`/api/next_job` + `/api/job_result_raw`): automatic fallback while an older window is open.
"""

from __future__ import annotations

import cgi
import gzip
import json
import os
import queue
import shutil
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

UPLOAD_DIR = Path("/Users/sediment/.gemini/antigravity/scratch/quant-data-hub/qpro_uploads")
STATE_FILE = UPLOAD_DIR / "bridge_state.json"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

_JOBS: queue.Queue[dict[str, Any]] = queue.Queue()
_PENDING_BATCHES: list[dict[str, Any]] = []
_RESULTS: dict[str, dict[str, Any]] = {}
_LOCK = threading.Lock()
_BATCH_COND = threading.Condition(_LOCK)
_INFLIGHT_BY_IP: dict[str, int] = {}
_LAST_HEARTBEAT: float = 0.0
_LAST_TURBO_HB: float = 0.0
_CLIENT_IP: str = ""
_TURBO_CLIENTS: dict[str, float] = {}
_CLIENT_VERSIONS: dict[str, str] = {}
_PROBE_LOG: list[dict[str, Any]] = []


def _save_state() -> None:
    now = time.time()
    with _LOCK:
        active_ips = sorted(ip for ip, ts in _TURBO_CLIENTS.items() if (now - ts) < 22.0)
        active_vers = {ip: _CLIENT_VERSIONS.get(ip, "v3") for ip in active_ips}
        has_v4 = any(v == "v4" for v in active_vers.values())
        bver = "v4_multi_exchange" if has_v4 else ("v3_cffex_only" if active_ips else "offline")
        payload = {
            "connected": (now - max(_LAST_HEARTBEAT, _LAST_TURBO_HB)) < 22.0,
            "turbo_mode": (now - _LAST_TURBO_HB) < 22.0,
            "bridge_version": bver,
            "client_versions": active_vers,
            "active_clients": active_ips,
            "active_client_count": len(active_ips),
            "last_heartbeat": max(_LAST_HEARTBEAT, _LAST_TURBO_HB),
            "client_ip": ", ".join(active_ips) if active_ips else _CLIENT_IP,
            "uploaded_files": [
                {"name": p.name, "size_mb": round(p.stat().st_size / 1048576, 2)}
                for p in sorted(UPLOAD_DIR.glob("*"))
                if p.is_file() and p.name != "bridge_state.json"
            ],
            "recent_probes": _PROBE_LOG[-5:],
        }
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, STATE_FILE)


HTML_PAGE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>中证1000 (IM) 快期专业版局域网直传助手</title>
<style>
  * { box-sizing: border-box; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Microsoft YaHei", "PingFang SC", sans-serif;
    background: #0b1120; color: #f1f5f9; margin: 0; padding: 28px 16px;
  }
  .wrap { max-width: 780px; margin: 0 auto; }
  h1 { font-size: 22px; margin: 0 0 8px; color: #f8fafc; }
  .sub { font-size: 13.5px; color: #94a3b8; margin-bottom: 22px; line-height: 1.55; }
  .card {
    background: #1e293b; border: 1px solid #334155; border-radius: 12px;
    padding: 20px 22px; margin-bottom: 18px;
  }
  .card h2 { margin: 0 0 10px; font-size: 16.5px; color: #38bdf8; }
  .steps { margin: 0 0 14px; padding-left: 20px; font-size: 14px; line-height: 1.7; color: #cbd5e1; }
  .btn {
    display: inline-flex; align-items: center; gap: 8px;
    background: #0284c7; color: #fff; font-weight: 600; font-size: 14.5px;
    padding: 11px 20px; border-radius: 8px; text-decoration: none; border: none; cursor: pointer;
  }
  .btn:hover { background: #0369a1; }
  .dropzone {
    border: 2px dashed #475569; border-radius: 10px; padding: 28px 18px;
    text-align: center; background: #0f172a; cursor: pointer; transition: border-color 0.2s;
  }
  .dropzone.drag { border-color: #38bdf8; background: rgba(56, 189, 248, 0.08); }
  input[type="file"] { margin-top: 10px; color: #cbd5e1; }
  .prog-row { margin-top: 14px; }
  label.prog-label { display: block; font-size: 13px; color: #94a3b8; margin-bottom: 6px; }
  progress {
    appearance: none;
    border: 0 solid;
    overflow: clip;
    inline-size: 100%;
    height: 12px;
    --progress-bar-radius: 1e5px;
    --progress-bar-track: #0f172a;
    --progress-bar-fill: #10b981;
    border-radius: var(--progress-bar-radius);
    background: var(--progress-bar-track);
    box-shadow: inset 0 1px 2px rgb(0 0 0 / 0.25);
  }
  progress::-webkit-progress-bar { background: transparent; }
  progress::-webkit-progress-value {
    background: var(--progress-bar-fill);
    border-radius: var(--progress-bar-radius);
    transition: inline-size 0.3s;
  }
  progress::-moz-progress-bar {
    background: var(--progress-bar-fill);
    border-radius: var(--progress-bar-radius);
    transition: inline-size 0.3s;
  }
  .status { margin-top: 10px; font-size: 13.5px; color: #34d399; min-height: 20px; }
  .pill { display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; }
  .pill-ok { background: rgba(16,185,129,0.18); color: #34d399; }
  .pill-wait { background: rgba(148,163,184,0.15); color: #94a3b8; }
</style>
</head>
<body>
<div class="wrap">
  <h1>⚡ 国内全品种期货 (6大交易所) 快期专业版 · 10天风控局域网直传台 (v4 多所防封版)</h1>
  <div class="sub">
    已升级支持 <b>SHFE / DCE / CZCE / INE / GFEX / CFFEX</b> 全部 100 个品种全月合约 500ms Tick 抓取，内置 <b>2路低并发 + 150~450ms 随机抖动 + 开盘洪峰自动礼让 + 每日 13GB 风控封顶</b>：
  </div>

  <div class="card">
    <h2>方式 A（推荐 · v4 多所防封稳态引擎）：双击运行桥接脚本</h2>
    <ol class="steps">
      <li>保持 Windows 上《快期专业版》已登录打开；双击运行下方 <code>qpro_futures_bridge.bat</code>（或旧版 <code>qpro_im_bridge.bat</code> 会自动在线拉取 v4 新引擎）；</li>
      <li>保持黑框打开即可（已自动锁定 Windows 防休眠，只读访问本机 <code>127.0.0.1:8812~8814</code>，单机严格限 2 路防封）。</li>
    </ol>
    <div style="display:flex;align-items:center;gap:14px;flex-wrap:wrap;">
      <a class="btn" href="/qpro_futures_bridge.bat" download="qpro_futures_bridge.bat">📥 下载 qpro_futures_bridge.bat</a>
      <span id="bridge-pill" class="pill pill-wait">正在检测连接状态...</span>
    </div>
  </div>

  <div class="card">
    <h2>方式 B（可与方式 A 叠加双路并跑！）：快期界面批量导出 ZIP 拖入此处</h2>
    <ol class="steps">
      <li>在《快期专业版》菜单点 <b>系统 → 下载 K 线</b> → 筛 <b>CFFEX + IM</b> → 勾选较早年份合约（如 <code>IM2209~IM2412</code>）→ 周期选 <b>Tick</b> 导出 ZIP；</li>
      <li>把导出的 <code>.zip</code> 拖进下方框内，后台会自动合并入库并跳过已导入合约！</li>
    </ol>
    <div id="dropzone" class="dropzone">
      <div style="font-size:15px;font-weight:600;margin-bottom:6px;">📂 将导出的 Tick .zip / .csv 拖拽到这里，或点击选择文件</div>
      <input id="file-input" type="file" multiple accept=".zip,.csv,.gz,.parquet"/>
    </div>
    <div class="prog-row" id="prog-wrap" hidden>
      <label class="prog-label" for="up-prog" id="prog-lbl">正在上传 0%</label>
      <progress id="up-prog" max="100" value="0"></progress>
    </div>
    <div class="status" role="status" aria-live="polite" id="up-status"></div>
  </div>
</div>

<script>
const dz = document.getElementById('dropzone');
const fi = document.getElementById('file-input');
const pw = document.getElementById('prog-wrap');
const pr = document.getElementById('up-prog');
const pl = document.getElementById('prog-lbl');
const st = document.getElementById('up-status');

dz.addEventListener('dragover', e => { e.preventDefault(); dz.classList.add('drag'); });
dz.addEventListener('dragleave', () => dz.classList.remove('drag'));
dz.addEventListener('drop', e => {
  e.preventDefault(); dz.classList.remove('drag');
  if (e.dataTransfer.files.length) uploadFiles(e.dataTransfer.files);
});
fi.addEventListener('change', () => { if (fi.files.length) uploadFiles(fi.files); });

async function uploadFiles(files) {
  pw.hidden = false;
  for (const file of files) {
    pr.value = 0;
    pl.textContent = `正在上传 ${file.name} (0%)...`;
    await new Promise((resolve, reject) => {
      const fd = new FormData();
      fd.append('file', file, file.name);
      const xhr = new XMLHttpRequest();
      xhr.open('POST', '/api/upload');
      xhr.upload.onprogress = e => {
        if (e.lengthComputable) {
          const pct = Math.round(e.loaded / e.total * 100);
          pr.value = pct;
          pl.textContent = `正在上传 ${file.name} (${pct}% · ${(e.loaded/1048576).toFixed(1)} MB / ${(e.total/1048576).toFixed(1)} MB)`;
        }
      };
      xhr.onload = () => {
        if (xhr.status === 200) {
          pr.value = 100;
          st.textContent = `✅ 已成功接收 ${file.name}！后台正在自动解析推入 NAS。`;
          resolve();
        } else {
          st.textContent = `❌ 上传失败: ${xhr.statusText}`;
          reject();
        }
      };
      xhr.onerror = () => { st.textContent = '❌ 网络中断'; reject(); };
      xhr.send(fd);
    });
  }
}

setInterval(async () => {
  try {
    const r = await fetch('/api/state');
    const j = await r.json();
    const pill = document.getElementById('bridge-pill');
    if (j.connected) {
      pill.className = 'pill pill-ok';
      const cnt = j.active_client_count || 1;
      pill.textContent = j.turbo_mode
        ? `🚀 已连接 ${cnt} 台极速节点 (${j.client_ip})`
        : `✅ 标准模式连接中 (${j.client_ip})`;
    } else {
      pill.className = 'pill pill-wait';
      pill.textContent = '等待 Windows 桥接器连接...';
    }
  } catch (e) {}
}, 3000);
</script>
</body>
</html>
"""

WORKER_PS1 = r"""
$ErrorActionPreference = "Continue"
$Server = "http://__MAC_IP__:8899"

Add-Type -TypeDefinition @"
using System;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;

public static class QProTurboEngine {
  [DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);
  [DllImport("kernel32.dll")] public static extern IntPtr GetStdHandle(int nStdHandle);
  [DllImport("kernel32.dll")] public static extern bool GetConsoleMode(IntPtr hConsoleInput, out uint lpMode);
  [DllImport("kernel32.dll")] public static extern bool SetConsoleMode(IntPtr hConsoleInput, uint dwMode);

  private static string _serverUrl = "";
  private static int _totalPages = 0;

  public static void Start(string serverUrl, int workerCount) {
    _serverUrl = serverUrl;
    ServicePointManager.DefaultConnectionLimit = 64;
    ServicePointManager.Expect100Continue = false;
    ServicePointManager.UseNagleAlgorithm = false;

    try {
      SetThreadExecutionState(0x80000003u);
      IntPtr hIn = GetStdHandle(-10);
      uint mode;
      if (GetConsoleMode(hIn, out mode)) {
        mode = (mode & ~0x0040u) | 0x0080u;
        SetConsoleMode(hIn, mode);
      }
    } catch {}

    for (int i = 1; i <= workerCount; i++) {
      int wid = i;
      Thread t = new Thread(delegate() { WorkerLoop(wid); });
      t.IsBackground = true;
      t.Start();
    }
  }

  public static void PulseAwake() {
    try { SetThreadExecutionState(0x80000003u); } catch {}
  }

  private static string HttpGetString(string url, int timeoutMs) {
    HttpWebRequest req = (HttpWebRequest)WebRequest.Create(url);
    req.Method = "GET";
    req.KeepAlive = true;
    req.Timeout = timeoutMs;
    req.ReadWriteTimeout = timeoutMs;
    req.Proxy = null;
    req.ServicePoint.Expect100Continue = false;
    req.ServicePoint.UseNagleAlgorithm = false;
    req.ServicePoint.ConnectionLimit = 64;
    using (HttpWebResponse resp = (HttpWebResponse)req.GetResponse()) {
      using (Stream s = resp.GetResponseStream()) {
        using (StreamReader sr = new StreamReader(s, Encoding.UTF8)) {
          return sr.ReadToEnd();
        }
      }
    }
  }

  private static void HttpPostBytes(string url, byte[] data, int timeoutMs) {
    HttpWebRequest req = (HttpWebRequest)WebRequest.Create(url);
    req.Method = "POST";
    req.ContentType = "application/gzip";
    req.ContentLength = data.Length;
    req.KeepAlive = true;
    req.Timeout = timeoutMs;
    req.ReadWriteTimeout = timeoutMs;
    req.Proxy = null;
    req.ServicePoint.Expect100Continue = false;
    req.ServicePoint.UseNagleAlgorithm = false;
    req.ServicePoint.ConnectionLimit = 64;
    using (Stream reqStream = req.GetRequestStream()) {
      reqStream.Write(data, 0, data.Length);
    }
    using (HttpWebResponse resp = (HttpWebResponse)req.GetResponse()) {
      using (Stream s = resp.GetResponseStream()) {}
    }
  }

  private static long ReadLongAt(string s, int idx) {
    int n = s.Length;
    while (idx < n && (s[idx] == ' ' || s[idx] == '"')) idx++;
    int start = idx;
    if (idx < n && s[idx] == '-') idx++;
    while (idx < n && s[idx] >= '0' && s[idx] <= '9') idx++;
    long v = 0L;
    if (idx > start) {
      long.TryParse(s.Substring(start, idx - start), out v);
    }
    return v;
  }

  private static bool ParsePageMeta(string json, out long lastNs, out long lastId, out int itemCount) {
    lastNs = 0L;
    lastId = -1L;
    itemCount = 0;
    if (string.IsNullOrEmpty(json) || json.IndexOf("\"ok\":true", StringComparison.Ordinal) < 0) {
      return false;
    }
    if (json.IndexOf("\"items\":[]", StringComparison.Ordinal) >= 0) {
      return true;
    }
    int pos = 0;
    int lastDtValIdx = -1;
    while ((pos = json.IndexOf("\"datetime\":", pos, StringComparison.Ordinal)) >= 0) {
      itemCount++;
      lastDtValIdx = pos + 11;
      pos = lastDtValIdx;
    }
    if (itemCount == 0 || lastDtValIdx < 0) {
      return true;
    }
    lastNs = ReadLongAt(json, lastDtValIdx);
    int lastIdIdx = json.LastIndexOf("\"id\":", StringComparison.Ordinal);
    if (lastIdIdx >= 0) {
      lastId = ReadLongAt(json, lastIdIdx + 5);
    }
    return true;
  }

  private static void WorkerLoop(int wid) {
    byte[] nl = Encoding.UTF8.GetBytes("\n");
    while (true) {
      try {
        string jobLine = HttpGetString(_serverUrl + "/api/next_batch_job?v=4", 20000).Trim();
        if (string.IsNullOrEmpty(jobLine) || jobLine == "IDLE") {
          Thread.Sleep(150);
          continue;
        }
        string[] parts = jobLine.Split('\t');
        if (parts.Length < 7 || parts[0] != "BATCH") {
          Thread.Sleep(150);
          continue;
        }
        string batchId = parts[1];
        string sym = parts[2];
        long curSec = long.Parse(parts[3]);
        long endSec = long.Parse(parts[4]);
        long prevLastId = long.Parse(parts[5]);
        int maxPages = int.Parse(parts[6]);

        string instId = sym.IndexOf('.') >= 0 ? sym : ("CFFEX." + sym);
        Random rng = new Random(Guid.NewGuid().GetHashCode());

        int exhausted = 0;
        int pagesDone = 0;
        byte[] gzBytes;

        using (MemoryStream ms = new MemoryStream()) {
          using (GZipStream gz = new GZipStream(ms, CompressionMode.Compress, true)) {
            for (int p = 0; p < maxPages && curSec <= endSec; p++) {
              // Anti-ban randomized jitter (150ms ~ 450ms between pages)
              Thread.Sleep(rng.Next(150, 451));
              string qUrl = "http://127.0.0.1:8814/ticks?instrument_id=" + Uri.EscapeDataString(instId) + "&focus_time_seconds=" + curSec.ToString() + "&focus_position=0&count=1000";
              string pageJson = null;
              for (int r = 0; r < 3; r++) {
                try {
                  pageJson = HttpGetString(qUrl, 18000);
                  if (!string.IsNullOrEmpty(pageJson) && pageJson.IndexOf("\"ok\":true", StringComparison.Ordinal) >= 0) {
                    break;
                  }
                } catch {
                  Thread.Sleep(400 * (r + 1));
                }
              }
              long lastNs;
              long lastId;
              int itemCount;
              if (!ParsePageMeta(pageJson, out lastNs, out lastId, out itemCount)) {
                break;
              }
              if (itemCount == 0) {
                exhausted = 1;
                break;
              }
              byte[] raw = Encoding.UTF8.GetBytes(pageJson.Trim());
              gz.Write(raw, 0, raw.Length);
              gz.Write(nl, 0, nl.Length);
              pagesDone++;

              long lastSec = lastNs / 1000000000L;
              if (lastSec > curSec && lastId != prevLastId) {
                curSec = lastSec;
              } else {
                long mx = curSec > lastSec ? curSec : lastSec;
                curSec = mx + 1L;
              }
              prevLastId = lastId;

              if (itemCount < 1000 || lastSec > endSec) {
                exhausted = 1;
                break;
              }
            }
          }
          gzBytes = ms.ToArray();
        }

        int tot = Interlocked.Add(ref _totalPages, pagesDone);
        string postUrl = string.Format(
          "{0}/api/batch_result_gz?batch_id={1}&next_sec={2}&prev_last_id={3}&exhausted={4}&pages={5}",
          _serverUrl, batchId, curSec, prevLastId, exhausted, pagesDone
        );
        HttpPostBytes(postUrl, gzBytes, 30000);
        Console.WriteLine(string.Format("[Safe-W{0}] {1}: +{2} pages ({3:N0} KB gz) | total={4:N0}k ticks", wid, instId, pagesDone, gzBytes.Length / 1024, tot));
      } catch {
        Thread.Sleep(1200);
      }
    }
  }
}
"@

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "  QPro v4 Multi-Exchange Anti-Ban Bridge Started!" -ForegroundColor Green
Write-Host "  Target Mac Receiver: $Server" -ForegroundColor Gray
Write-Host "  Mode: 2 Safe Workers + 150~450ms Jitter + Gzip Batch" -ForegroundColor Gray
Write-Host "==========================================================" -ForegroundColor Cyan

[QProTurboEngine]::Start($Server, 2)
while ($true) {
  [QProTurboEngine]::PulseAwake()
  Start-Sleep -Seconds 30
}
"""


class QuietThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request: Any, client_address: Any) -> None:
        pass


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        pass

    def _send_bytes(self, data: bytes, content_type: str = "text/plain; charset=utf-8", code: int = 200, extra_headers: dict[str, str] | None = None) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _send_json(self, obj: Any, code: int = 200) -> None:
        self._send_bytes(json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8", code)

    def do_GET(self) -> None:
        global _LAST_HEARTBEAT, _LAST_TURBO_HB, _CLIENT_IP
        parsed = urlparse(self.path)
        host_ip = (self.headers.get("Host") or "192.168.31.173:8899").split(":")[0]

        if parsed.path == "/":
            self._send_bytes(HTML_PAGE.encode("utf-8"), "text/html; charset=utf-8")
            return

        if parsed.path in ("/qpro_im_bridge.bat", "/qpro_futures_bridge.bat"):
            fname = parsed.path.lstrip("/")
            bat = (
                "@echo off\r\n"
                "chcp 65001 >nul\r\n"
                f'powershell -NoProfile -ExecutionPolicy Bypass -Command "iwr -UseBasicParsing http://{host_ip}:8899/worker.ps1 | iex"\r\n'
                "pause\r\n"
            ).encode("utf-8")
            self._send_bytes(bat, "application/octet-stream", 200, {"Content-Disposition": f'attachment; filename="{fname}"'})
            return

        if parsed.path == "/worker.ps1":
            ps = WORKER_PS1.replace("__MAC_IP__", host_ip).encode("utf-8")
            self._send_bytes(ps, "text/plain; charset=utf-8")
            return

        if parsed.path == "/api/state":
            _save_state()
            self._send_bytes(STATE_FILE.read_bytes(), "application/json; charset=utf-8")
            return

        # --- Turbo v3/v4 Version-Aware Batch Job Poll ---
        if parsed.path == "/api/next_batch_job":
            qs = parse_qs(parsed.query)
            ver = "v4" if (qs.get("v") or [""])[0] == "4" else "v3"
            client_ip = self.client_address[0]
            now_t = time.time()
            with _LOCK:
                _LAST_TURBO_HB = now_t
                _CLIENT_IP = client_ip
                _TURBO_CLIENTS[client_ip] = now_t
                _CLIENT_VERSIONS[client_ip] = ver
            _save_state()

            def _is_cffex_sym(s: str) -> bool:
                su = s.upper()
                return ("." not in su) or su.startswith("CFFEX.")

            def _pop_compatible_job() -> dict[str, Any] | None:
                # Cap max 2 concurrent in-flight batches per Windows IP for strict anti-ban safety
                if _INFLIGHT_BY_IP.get(client_ip, 0) >= 2:
                    return None
                if not _PENDING_BATCHES:
                    return None
                if ver == "v4":
                    # v4 prefers non-CFFEX commodity contracts first so v3 node isn't starved
                    for idx, jb in enumerate(_PENDING_BATCHES):
                        if not _is_cffex_sym(jb["sym"]):
                            return _PENDING_BATCHES.pop(idx)
                    return _PENDING_BATCHES.pop(0)
                else:
                    # v3 only supports CFFEX (and expects bare symbol without 'CFFEX.' prefix!)
                    for idx, jb in enumerate(_PENDING_BATCHES):
                        if _is_cffex_sym(jb["sym"]):
                            return _PENDING_BATCHES.pop(idx)
                    return None

            bjob: dict[str, Any] | None = None
            deadline = time.monotonic() + 5.5
            with _BATCH_COND:
                while True:
                    bjob = _pop_compatible_job()
                    if bjob is not None:
                        bjob["assigned_ip"] = client_ip
                        _INFLIGHT_BY_IP[client_ip] = _INFLIGHT_BY_IP.get(client_ip, 0) + 1
                        break
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        break
                    _BATCH_COND.wait(timeout=min(rem, 1.5))

            if bjob is None:
                self._send_bytes(b"IDLE")
                return

            try:
                send_sym = str(bjob["sym"])
                send_max_pages = int(bjob["max_pages"])
                if ver != "v4":
                    # Strip CFFEX. prefix for v3 (whose C# engine always prepends 'CFFEX.')
                    if send_sym.upper().startswith("CFFEX."):
                        send_sym = send_sym.split(".", 1)[1]
                    # Add anti-ban pacing for legacy v3 worker which lacks internal per-page jitter
                    send_max_pages = min(send_max_pages, 10)
                    time.sleep(1.2)
                line = f"BATCH\t{bjob['batch_id']}\t{send_sym}\t{bjob['cur_sec']}\t{bjob['end_sec']}\t{bjob['prev_last_id']}\t{send_max_pages}"
                self._send_bytes(line.encode("utf-8"))
            except Exception:
                with _LOCK:
                    _INFLIGHT_BY_IP[client_ip] = max(0, _INFLIGHT_BY_IP.get(client_ip, 1) - 1)
                raise
            return

        # --- Mac Puller -> Windows Turbo v3/v4 Batch Dispatcher ---
        if parsed.path == "/api/proxy_batch":
            qs = parse_qs(parsed.query)
            sym = (qs.get("sym") or [""])[0]
            cur_sec = int((qs.get("cur_sec") or ["0"])[0])
            end_sec = int((qs.get("end_sec") or ["0"])[0])
            prev_last_id = int((qs.get("prev_last_id") or ["-1"])[0])
            max_pages = int((qs.get("max_pages") or ["35"])[0])

            bid = uuid.uuid4().hex
            ev = threading.Event()
            bjob_new = {
                "batch_id": bid,
                "sym": sym,
                "cur_sec": cur_sec,
                "end_sec": end_sec,
                "prev_last_id": prev_last_id,
                "max_pages": max_pages,
            }
            with _BATCH_COND:
                _RESULTS[bid] = {"event": ev, "data": None}
                _PENDING_BATCHES.append(bjob_new)
                _BATCH_COND.notify_all()
            if ev.wait(timeout=180.0):
                with _LOCK:
                    res = _RESULTS.pop(bid, {}).get("data")
                self._send_json({"ok": True, "result": res})
            else:
                with _BATCH_COND:
                    _RESULTS.pop(bid, None)
                    aip = bjob_new.get("assigned_ip")
                    if aip:
                        _INFLIGHT_BY_IP[aip] = max(0, _INFLIGHT_BY_IP.get(aip, 1) - 1)
                    _PENDING_BATCHES[:] = [x for x in _PENDING_BATCHES if x["batch_id"] != bid]
                self._send_json({"ok": False, "error": "timeout waiting for turbo batch"}, 504)
            return

        # --- Legacy v2 Single-Page Poll ---
        if parsed.path == "/api/next_job":
            _LAST_HEARTBEAT = time.time()
            _CLIENT_IP = self.client_address[0]
            _save_state()
            try:
                job = _JOBS.get(timeout=6.0)
                self._send_json(job)
            except queue.Empty:
                self._send_json({"job_id": None})
            return

        if parsed.path == "/api/proxy_get":
            qs = parse_qs(parsed.query)
            target_url = (qs.get("url") or [""])[0]
            if not target_url.startswith(("http://127.0.0.1:8812/", "http://127.0.0.1:8813/", "http://127.0.0.1:8814/")):
                self._send_json({"ok": False, "error": "URL not allowed"}, 400)
                return
            jid = uuid.uuid4().hex
            ev = threading.Event()
            with _LOCK:
                _RESULTS[jid] = {"event": ev, "data": None}
            _JOBS.put({"job_id": jid, "url": target_url})
            if ev.wait(timeout=25.0):
                with _LOCK:
                    res = _RESULTS.pop(jid, {}).get("data")
                self._send_json({"ok": True, "result": res})
            else:
                with _LOCK:
                    _RESULTS.pop(jid, None)
                self._send_json({"ok": False, "error": "timeout waiting for Windows bridge"}, 504)
            return

        self._send_json({"error": "not found"}, 404)

    def do_POST(self) -> None:
        global _LAST_HEARTBEAT, _LAST_TURBO_HB, _CLIENT_IP
        parsed = urlparse(self.path)

        if parsed.path == "/api/batch_result_gz":
            qs = parse_qs(parsed.query)
            bid = (qs.get("batch_id") or [""])[0]
            next_sec = int((qs.get("next_sec") or ["0"])[0])
            prev_last_id = int((qs.get("prev_last_id") or ["-1"])[0])
            exhausted = int((qs.get("exhausted") or ["0"])[0])
            pages = int((qs.get("pages") or ["0"])[0])
            length = int(self.headers.get("Content-Length") or 0)
            gz_bytes = self.rfile.read(length) if length > 0 else b""
            now_t = time.time()
            client_ip = self.client_address[0]
            with _BATCH_COND:
                _LAST_TURBO_HB = now_t
                _CLIENT_IP = client_ip
                _TURBO_CLIENTS[client_ip] = now_t
                _INFLIGHT_BY_IP[client_ip] = max(0, _INFLIGHT_BY_IP.get(client_ip, 1) - 1)
                _BATCH_COND.notify_all()

            ndjson_txt = gzip.decompress(gz_bytes).decode("utf-8", errors="replace") if gz_bytes else ""
            with _LOCK:
                slot = _RESULTS.get(bid)
                if slot:
                    slot["data"] = {
                        "next_sec": next_sec,
                        "prev_last_id": prev_last_id,
                        "exhausted": exhausted,
                        "pages": pages,
                        "worker_ip": client_ip,
                        "ndjson": ndjson_txt,
                    }
                    slot["event"].set()
            self._send_json({"ok": True})
            return

        if parsed.path == "/api/probe":
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length).decode("utf-8", errors="replace")
            _LAST_HEARTBEAT = time.time()
            _CLIENT_IP = self.client_address[0]
            try:
                obj = json.loads(raw)
            except Exception:
                obj = {"raw": raw}
            with _LOCK:
                _PROBE_LOG.append({"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "ip": _CLIENT_IP, "probe": obj})
            _save_state()
            self._send_json({"ok": True})
            return

        if parsed.path == "/api/job_result_raw":
            qs = parse_qs(parsed.query)
            jid = (qs.get("job_id") or [""])[0]
            st_code = int((qs.get("status") or ["0"])[0])
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length).decode("utf-8", errors="replace") if length > 0 else ""
            _LAST_HEARTBEAT = time.time()
            _CLIENT_IP = self.client_address[0]
            with _LOCK:
                slot = _RESULTS.get(jid)
                if slot:
                    slot["data"] = {"job_id": jid, "status": st_code, "body": raw}
                    slot["event"].set()
            self._send_json({"ok": True})
            return

        if parsed.path == "/api/job_result":
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length).decode("utf-8", errors="replace")
            _LAST_HEARTBEAT = time.time()
            _CLIENT_IP = self.client_address[0]
            obj = json.loads(raw)
            jid = obj.get("job_id")
            with _LOCK:
                slot = _RESULTS.get(jid)
                if slot:
                    slot["data"] = obj
                    slot["event"].set()
            self._send_json({"ok": True})
            return

        if parsed.path == "/api/upload":
            form = cgi.FieldStorage(
                fp=self.rfile,
                headers=self.headers,
                environ={"REQUEST_METHOD": "POST", "CONTENT_TYPE": self.headers.get("Content-Type", "")},
            )
            field = form["file"] if "file" in form else None
            if field is None or not getattr(field, "filename", None):
                self._send_json({"ok": False, "error": "missing file"}, 400)
                return
            safe_name = os.path.basename(field.filename)
            dst = UPLOAD_DIR / safe_name
            with open(dst, "wb") as f:
                shutil.copyfileobj(field.file, f, length=1024 * 1024)
            _save_state()
            print(f"[UPLOAD RECEIVED] {dst} ({dst.stat().st_size / 1048576:.2f} MB)", flush=True)
            self._send_json({"ok": True, "filename": safe_name, "size_bytes": dst.stat().st_size})
            return

        self._send_json({"error": "not found"}, 404)


def main() -> None:
    _save_state()
    srv = QuietThreadingHTTPServer(("0.0.0.0", 8899), Handler)
    print("QPro LAN Receiver v3.1 (Zero-Timeout + HTTP/1.1) listening on http://192.168.31.173:8899", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
