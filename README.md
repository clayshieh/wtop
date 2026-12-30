# wtop

A lightweight, real-time GPU and system metrics dashboard for GPU hosts.

Runs as a Docker container, samples `nvidia-smi` and `/proc` at 1 Hz, and pushes a JSON snapshot to every connected browser over a single WebSocket. One port serves both the page and the data stream.

![dashboard](docs/screenshot.png)

## What it shows

| Panel | Source | Metrics |
|-------|--------|---------|
| GPU (×N) | `nvidia-smi` | utilization, memory used/total, temperature, power draw/limit, SM/MEM clock, fan, memory busy, PCIe link generation/width (current and max) |
| CPU | `/proc/stat` | aggregate % since last tick |
| Memory | `/proc/meminfo` | used / total, buffers, cached, swap |
| Network | `/proc/net/dev` | aggregate RX/TX bytes-per-second across non-loopback interfaces |
| Processes | `/proc/<pid>/stat` | top 20 by CPU, then memory; PID, name, CPU%, RSS, state |

Each metric also renders a 90-second sparkline history. GPU metrics, GPU footer details (clocks, fan, memory busy, PCIe link), system panels, and the process table are toggleable from the in-page settings gear (persisted in `localStorage`).

PCIe info shows both the current and maximum negotiated link (e.g. `Gen 1 x16 / max Gen 3 x16`). GPUs commonly drop to Gen 1 while idle and retrain to their maximum generation under load, so a Gen 1 reading on an idle host is normally expected.

## Quick start

```bash
docker compose up -d --build
```

Then open <http://localhost:8080>.

Requires the [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html) on the host so the container can see the GPUs.

## Run without Docker

```bash
pip install "websockets<11"
PORT=8080 HOST=0.0.0.0 python3 server.py
```

The process table lists the *host's* processes only when the container shares its PID namespace (`pid: "host"` in `docker-compose.yml`). Without that you'll see only the container's own processes. Network counters likewise reflect the network namespace the server runs in — inside the default Docker bridge network that is the container's own `eth0`, not the host's physical interfaces.

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `8080` | Listen port (HTTP + WebSocket on the same port) |
| `HOST` | `0.0.0.0` | Bind address |
| `WTOP_MAX_CLIENTS` | `64` | Max concurrent WebSocket clients |
| `WTOP_ORIGIN` | *(unset)* | Restrict WS origins to exactly this value (overrides same-host check) |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, … |

## HTTP endpoints

| Path | Method | Purpose |
|------|--------|---------|
| `/` | GET/WS | Dashboard page + WebSocket upgrade |
| `/healthz` | GET | `{"ok": true, "clients": N, "snapshot_age_s": X}` |
| `/logo.svg` | GET | Favicon / logo |

## Architecture

```
┌─────────────────────────── container ───────────────────────────┐
│                                                               │
│  sampler thread (1 Hz)          static file server             │
│  ┌───────────────┐              ┌────────────────────┐       │
│  │ nvidia-smi    │   JSON snap   │ index.html,        │       │
│  │ /proc/stat    │ ───────────►  │ logo.svg           │       │
│  │ /proc/meminfo │   broadcast  └────────────────────┘       │
│  │ /proc/net/dev │                                            │
│  │ /proc/*/stat  │                                            │
│  └───────────────┘   WebSocket (same port)                    │
└───────────────────────────────────────────────────────────────┘
```

- **Sampler**: a background thread reads all sources, builds one JSON snapshot, and pushes it to every connected client. A bad sample is logged and the last good snapshot is kept.
- **HTTP**: the same `websockets.serve` socket doubles as a minimal static server (whitelist: `index.html`, `logo.svg`) with ETag, gzip, and a permissive CSP.
- **Client**: a single `index.html` with zero JS dependencies. Sparklines are hand-rolled on `<canvas>`. The page auto-reconnects with exponential back-off and a 6 s watchdog.

## Security notes

- The container runs as a non-root user (`wtop`).
- The static server only serves two whitelisted files; everything else returns 404.
- WebSocket upgrades are origin-checked (same-host or `null` by default; set `WTOP_ORIGIN` to pin an exact origin).
- A `Content-Security-Policy` header is sent on the HTML page.
- Process names from `/proc` are rendered as `textContent` — never `innerHTML`.

## Project layout

```
server.py         # Python 3 server (sampler + HTTP + WebSocket), no frameworks
index.html        # single-page dashboard (HTML + CSS + vanilla JS, no build step)
logo.svg          # favicon / header logo
Dockerfile        # nvidia/cuda base, Python 3, non-root
docker-compose.yml
docs/screenshot.png # dashboard screenshot used in this README
```

## License

Licensed under the [Apache License 2.0](LICENSE).
