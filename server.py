#!/usr/bin/env python3
"""GPU / system metrics viewer.

A sampler thread periodically reads nvidia-smi, /proc, and the host process
table (shared via `pid: host` in docker-compose), then pushes a JSON snapshot
to every connected WebSocket client. The same port also serves the static
dashboard page.
"""
import asyncio
import gzip
import http
import json
import logging
import os
import re
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit

import websockets
from websockets.server import serve

PORT = int(os.environ.get("PORT", "8080"))
HOST = os.environ.get("HOST", "0.0.0.0")
SAMPLER_INTERVAL = 1.0
MAX_CLIENTS = int(os.environ.get("WTOP_MAX_CLIENTS", "64"))

LOG = logging.getLogger("wtop")
LOG.setLevel(os.environ.get("LOG_LEVEL", "INFO").upper())
logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stderr)

APP_DIR = os.path.dirname(os.path.abspath(__file__))
INDEX_PATH = os.path.join(APP_DIR, "index.html")
MIME = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}

NVIDIA_SMI = "nvidia-smi"
NVIDIA_FIELDS = (
    "index,name,utilization.gpu,utilization.memory,"
    "memory.total,memory.used,memory.free,"
    "temperature.gpu,power.draw,power.limit,"
    "clocks.sm,clocks.mem,fan.speed,"
    "pcie.link.gen.current,pcie.link.gen.max,"
    "pcie.link.width.current,pcie.link.width.max"
)
MAX_PROCS = 20


def fnum(s):
    """Parse a numeric field, returning None on failure (nvidia-smi emits [Not Supported])."""
    try:
        v = float(s)
        return v
    except (TypeError, ValueError):
        return None


def read_nvidia_gpus():
    out = []
    try:
        r = subprocess.run(
            [NVIDIA_SMI, f"--query-gpu={NVIDIA_FIELDS}", "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=5,
        )
        if r.returncode != 0:
            return out
    except (OSError, subprocess.SubprocessError):
        return out
    for line in r.stdout.strip().splitlines():
        p = [x.strip() for x in line.split(",")]
        if len(p) < 17:
            continue
        try:
            idx = int(p[0])
        except ValueError:
            continue
        out.append({
            "idx": idx,
            "name": p[1],
            "util": fnum(p[2]) or 0.0,
            "mem_util": fnum(p[3]) or 0.0,
            "mem_total": fnum(p[4]) or 0.0,
            "mem_used": fnum(p[5]) or 0.0,
            "mem_free": fnum(p[6]) or 0.0,
            "temp": fnum(p[7]) or 0.0,
            "power": fnum(p[8]) or 0.0,
            "power_limit": fnum(p[9]) or 0.0,
            "clk_sm": fnum(p[10]) or 0.0,
            "clk_mem": fnum(p[11]) or 0.0,
            "fan": fnum(p[12]) or 0.0,
            "pcie_gen": int(fnum(p[13]) or 0),
            "pcie_gen_max": int(fnum(p[14]) or 0),
            "pcie_width": int(fnum(p[15]) or 0),
            "pcie_width_max": int(fnum(p[16]) or 0),
        })
    return out


class CpuState:
    """Tracks /proc/stat CPU jiffies to compute % since the last sample."""

    def __init__(self):
        self._total = 0
        self._idle = 0

    def update(self, line):
        parts = line.split()
        vals = [int(x) for x in parts[1:]]
        idle = vals[3] + vals[4]  # idle + iowait
        total = sum(vals)
        dt = total - self._total
        di = idle - self._idle
        self._total, self._idle = total, idle
        if dt <= 0:
            return 0.0
        pct = 100.0 * (dt - di) / dt
        return max(0.0, min(100.0, pct))


def _proc_stat_cpu():
    with open("/proc/stat") as f:
        for line in f:
            if line.startswith("cpu "):
                return line
    return None


def read_meminfo():
    raw = {"MemTotal": 0.0, "MemAvailable": 0.0, "Buffers": 0.0,
           "Cached": 0.0, "SwapTotal": 0.0, "SwapFree": 0.0}
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                k, _, rest = line.partition(":")
                if k in raw:
                    raw[k] = int(rest.strip().split()[0]) / 1024.0
    except OSError:
        pass
    return {
        "total": raw["MemTotal"],
        "avail": raw["MemAvailable"],
        "used": raw["MemTotal"] - raw["MemAvailable"],
        "buffers": raw["Buffers"],
        "cached": raw["Cached"],
        "swap_total": raw["SwapTotal"],
        "swap_used": max(0.0, raw["SwapTotal"] - raw["SwapFree"]),
    }


def read_net():
    rx = tx = 0
    with open("/proc/net/dev") as f:
        for line in f.readlines()[2:]:
            name, sep, data = line.partition(":")
            if not sep or name.strip() == "lo":
                continue
            # receive: bytes packets errs drop fifo frame compressed multicast
            # transmit: bytes packets errs drop fifo colls carrier compressed
            fields = data.split()
            if len(fields) < 16:
                continue
            try:
                rx += int(fields[0])
                tx += int(fields[8])
            except ValueError:
                continue
    return rx, tx


class NetState:
    def __init__(self):
        self._last_rx = 0
        self._last_tx = 0
        self._t = 0.0

    def update(self, rx, tx):
        now = time.monotonic()
        if not self._t:
            # first sample establishes the baseline; no rate yet
            self._t = now
            self._last_rx, self._last_tx = rx, tx
            return 0.0, 0.0
        dt = max(1e-6, now - self._t)
        rxps = max(0.0, (rx - self._last_rx) / dt) if rx >= self._last_rx else 0.0
        txps = max(0.0, (tx - self._last_tx) / dt) if tx >= self._last_tx else 0.0
        self._t = now
        self._last_rx, self._last_tx = rx, tx
        return rxps, txps


_PROC_DIR = "/proc"
_NAME_MAP = None
_STAT_RE = re.compile(r"^\s*(\d+)\s*\((.*?)\)\s+([A-Za-z])\s+(\d+)\s+(\d+)\s+")


def _comm_name(pid):
    try:
        with open(os.path.join(_PROC_DIR, str(pid), "comm")) as f:
            return f.read().strip()
    except OSError:
        return None


def _stat(name):
    try:
        with open(os.path.join(_PROC_DIR, name, "stat")) as f:
            s = f.read()
    except OSError:
        return None
    # field 2 (comm) is in parens; strip up to the last ')' then split.
    # After ')' the fields are: state ppid pgrp ... utime stime ...
    rp = s.rfind(")")
    rest = s[rp + 1:].split()
    state_ = rest[0] if rest else "?"
    utime = int(rest[11]) if len(rest) > 11 else 0
    stime = int(rest[12]) if len(rest) > 12 else 0
    return {"state": state_, "utime": utime, "stime": stime}


def read_processes(prev, dt):
    """Build a sorted list of host processes. Returns (procs, cur_jiffies).

    prev: {pid: jiffies} from the last sample; dt: seconds since then.
    """
    pagesize = os.sysconf("SC_PAGE_SIZE")
    hz = max(1, os.sysconf("SC_CLK_TCK"))
    procs = []
    cur = {}
    for name in os.listdir(_PROC_DIR):
        if not name.isdigit():
            continue
        pid = int(name)
        st = _stat(name)
        if not st:
            continue
        comm = _comm_name(pid)
        if not comm:
            continue
        try:
            with open(os.path.join(_PROC_DIR, name, "statm")) as f:
                rss_kb = int(f.read().split()[1]) * pagesize / 1024.0
        except (OSError, ValueError, IndexError):
            rss_kb = 0.0
        total = st["utime"] + st["stime"]
        cur[pid] = total
        cpu_pct = 0.0
        if prev is not None and pid in prev and dt:
            cpu_pct = 100.0 * ((total - prev[pid]) / hz) / dt
        procs.append({
            "pid": pid,
            "name": comm,
            "cpu": round(max(0.0, cpu_pct), 1),
            "mem_mb": round(rss_kb / 1024.0, 1),
            "state": st["state"],
        })
    procs.sort(key=lambda x: (-x["cpu"], -x["mem_mb"]))
    return procs, cur


class Sampler:
    def __init__(self):
        self.cpu = CpuState()
        self.net = NetState()
        self._prev = None
        self._prev_t = 0.0
        self.snapshot = None
        self.last_ok = 0.0  # time.time() of the last successful sample (for /healthz)

    def sample(self):
        now = time.monotonic()
        dt = (now - self._prev_t) if self._prev_t else 0.0
        self._prev_t = now
        gpus = read_nvidia_gpus()
        cpu_line = _proc_stat_cpu() or "cpu 0 0 0 0 0 0 0 0 0"
        cpu_pct = self.cpu.update(cpu_line)
        mem = read_meminfo()
        rx, tx = read_net()
        rxps, txps = self.net.update(rx, tx)
        procs, cur = read_processes(self._prev, dt)
        self._prev = cur
        self.snapshot = {
            "t": round(now, 3),
            "cpu": round(cpu_pct, 1),
            "mem": mem,
            "net": {"rx_bps": rxps, "tx_bps": txps},
            "gpus": gpus,
            "procs": procs[:MAX_PROCS],
        }
        return self.snapshot


STATIC_WHITELIST = ("index.html", "logo.svg")
GZIP_EXT = {".html", ".js", ".css", ".svg", ".json"}


def _header(headers, name):
    for k, v in headers.items():
        if isinstance(k, str) and k.lower() == name and isinstance(v, str):
            return v
    return None


def _norm_netloc(netloc):
    if not netloc:
        return ""
    host, sep, port = netloc.rpartition(":")
    if sep and port in ("80", "443"):
        return host
    return netloc


def _origin_ok(origin, headers):
    """Browser WS upgrades carry an Origin; accept same-host or null (local file use)."""
    if os.environ.get("WTOP_ORIGIN"):
        return origin == os.environ["WTOP_ORIGIN"]
    if origin == "null":
        return True
    try:
        return _norm_netloc(urlsplit(origin).netloc) == _norm_netloc(_header(headers, "host") or "")
    except ValueError:
        return False


def _text(status, body):
    return status, [("Content-Type", "text/plain"), ("Content-Length", str(len(body)))], body


def _not_found():
    return _text(http.HTTPStatus.NOT_FOUND, b"Not found")


def _healthz():
    age = round(time.time() - _sampler.last_ok, 1) if _sampler and _sampler.last_ok else -1
    body = json.dumps({"ok": True, "clients": len(clients), "snapshot_age_s": age}).encode()
    return (http.HTTPStatus.OK,
            [("Content-Type", "application/json"),
             ("Cache-Control", "no-store"),
             ("Content-Length", str(len(body)))],
            body)


CSP = ("default-src 'self'; script-src 'self' 'unsafe-inline'; "
       "style-src 'self' 'unsafe-inline'; connect-src 'self' ws: wss:; "
       "img-src 'self' data:; object-src 'none'; base-uri 'self'")


def http_handler(path, headers):
    rel = (path or "/").lstrip("/")
    if rel == "healthz":
        return _healthz()
    if rel == "":
        rel = "index.html"
    if rel not in STATIC_WHITELIST or ".." in rel.split("/"):
        return _not_found()
    full = os.path.normpath(os.path.join(APP_DIR, rel))
    if not full.startswith(APP_DIR + os.sep) or not os.path.isfile(full):
        return _not_found()
    st = os.stat(full)
    etag = 'w/"%x-%x"' % (int(st.st_mtime), st.st_size)
    if _header(headers, "if-none-match") == etag:
        return http.HTTPStatus.NOT_MODIFIED, [("ETag", etag), ("Content-Length", "0")], b""
    with open(full, "rb") as f:
        body = f.read()
    ext = os.path.splitext(full)[1].lower()
    ctype = MIME.get(ext, "application/octet-stream")
    # long-lived static assets are immutable; the page itself revalidates
    cc = "public, max-age=31536000, immutable" if rel != "index.html" else "no-cache"
    resp = [("ETag", etag),
            ("Last-Modified", time.strftime("%a, %d %b %Y %H:%M:%S GMT", time.gmtime(st.st_mtime))),
            ("Content-Type", ctype),
            ("Cache-Control", cc)]
    if "gzip" in (_header(headers, "accept-encoding") or "") and ext in GZIP_EXT:
        body = gzip.compress(body, 6)
        resp += [("Content-Encoding", "gzip"), ("Vary", "Accept-Encoding")]
    if rel == "index.html":
        resp.append(("Content-Security-Policy", CSP))
    # Content-Length is added exactly once, after any compression is decided
    resp.append(("Content-Length", str(len(body))))
    return http.HTTPStatus.OK, resp, body


def process_request(path, request_headers):
    if "upgrade" not in {k.lower() for k in request_headers if isinstance(k, str)}:
        return http_handler(path, request_headers)
    if len(clients) >= MAX_CLIENTS:
        return _text(http.HTTPStatus.SERVICE_UNAVAILABLE, b"too many clients, retry soon")
    origin = _header(request_headers, "origin")
    if origin is not None and not _origin_ok(origin, request_headers):
        return _text(http.HTTPStatus.FORBIDDEN, b"Forbidden")
    return None


clients = set()
_sampler = None


async def _safe_send(ws, payload):
    try:
        await ws.send(payload)
    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        LOG.warning("send failed: %s", e)


def publish(snap):
    if not clients:
        return
    payload = json.dumps(snap)
    for c in list(clients):
        try:
            # fire-and-forget; websockets.send is a coroutine, schedule it
            asyncio.ensure_future(_safe_send(c, payload))
        except RuntimeError:
            pass  # no running loop


async def handler(ws):
    if len(clients) >= MAX_CLIENTS:  # TOCTOU backup for process_request
        await ws.close(1013, "server at capacity")
        return
    clients.add(ws)
    LOG.info("client connected (%d total)", len(clients))
    # send the current snapshot immediately so the client doesn't wait for the next tick
    if _sampler.snapshot:
        try:
            await ws.send(json.dumps(_sampler.snapshot))
        except websockets.exceptions.ConnectionClosed:
            clients.discard(ws)
            return
    try:
        async for _ in ws:
            # client -> server messages are not used; reading keeps the socket alive
            pass
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        clients.discard(ws)
        LOG.info("client disconnected (%d total)", len(clients))


_shutdown = None  # set in __main__


async def sampler_loop(s, stop):
    """Sample at 1 Hz in a worker thread. One bad sample must never kill the loop:
    log it and keep serving the last good snapshot."""
    for _ in (0, 1):
        # two quick samples to prime the CPU / network rate state
        try:
            await asyncio.to_thread(s.sample)
        except Exception as e:
            LOG.warning("sample failed: %s", e)
        await asyncio.sleep(0.2)
    while not stop.is_set():
        try:
            snap = await asyncio.to_thread(s.sample)
            s.last_ok = time.time()
            publish(snap)
        except Exception as e:
            LOG.warning("sample failed, keeping last snapshot: %s", e)
        try:
            await asyncio.wait_for(stop.wait(), timeout=SAMPLER_INTERVAL)
        except asyncio.TimeoutError:
            pass


async def main():
    global _sampler
    _sampler = Sampler()
    LOG.info("listening on %s:%d (max %d clients)", HOST, PORT, MAX_CLIENTS)
    server = await serve(
        handler, HOST, PORT,
        process_request=process_request,
        ping_interval=20, ping_timeout=20,  # drop half-open TCP peers
        max_size=8192,  # clients never send data
    )
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown.set)
        except (NotImplementedError, RuntimeError):
            pass
    try:
        await sampler_loop(_sampler, _shutdown)
    finally:
        LOG.info("shutting down")
        server.close()
        for c in list(clients):
            try:
                c.close()
            except Exception:
                pass
        await server.wait_closed()


if __name__ == "__main__":
    _shutdown = asyncio.Event()
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
