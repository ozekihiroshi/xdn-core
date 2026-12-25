# xdn-core

[日本語 (Japanese)](README.ja.md)

A minimal, service-agnostic **ultra-low-latency (<250 ms) Origin → Edge dynamic fanout and multi-stage PLI aggregation engine** written in Rust with a strict **Sans I/O** architecture on top of [`str0m`](https://docs.rs/str0m).

Inspired by the core real-time strength of Red5 Pro's XDN (Experience Delivery Network) — dynamic Origin → Edge fanout and upstream keyframe protection — reinvented as a lightweight, GC-free Rust workspace without JVM warm-up or tail-latency spikes.

---

## Core Design Principles

1. **Pure Sans I/O Core (`core-router`)**: Zero sockets, zero HTTP, zero async runtime, zero `str0m` dependency. Every state transition is a deterministic function of `(input, now: Instant) -> Action`, making 10,000-viewer PLI bursts and packet loss reproducible in milliseconds with unit tests.
2. **Service-Agnostic Boundaries**: No application concepts (rooms, seats, user accounts, billing) exist inside `core-router`. The core routes opaque `StreamId`, `Target`, and reference-counted `Bytes` payloads.
3. **2-Stage PLI / FIR Aggregation**: Identical `PliAggregator` instances run at both Edge and Origin nodes. Thousands of simultaneous viewer keyframe requests collapse to at most one upstream PLI per cooldown interval, and arriving keyframes cancel redundant pending PLIs.
4. **MTU-Safe Origin ↔ Edge UDP Relay**: Frames larger than 1,200 bytes (such as H.264 IDR keyframes) are fragmented with a fixed 28-byte header and reassembled out-of-order on the Edge with bounded latency (`max_age`) and automatic PLI recovery on video frame drops.
5. **Low-Friction Build**: Uses `str0m`'s `rust-crypto` feature (`default-features = false, features = ["rust-crypto"]`), avoiding `cmake` and `openssl-dev` dependencies on Linux.

---

## Architecture & Workspace Layout

```text
xdn-core/
├── Cargo.toml
├── README.md                 # English overview (this file)
├── README.ja.md              # Japanese overview
├── docs/
│   └── architecture.md       # Detailed layer boundaries & 28B/9B wire protocol (JP)
├── web/
│   ├── whip-test.html        # Browser WHIP test publisher (Canvas + WebAudio, no OBS needed)
│   └── whep-test.html        # Browser WHEP viewer with live WebRTC stats
└── crates/
    ├── core-router/          # Pure Sans I/O core (bytes only): pli / router / relay / metrics
    ├── node-kit/             # Shared I/O & WebRTC helpers: HTTP WHIP/WHEP + str0m codec pinning
    ├── origin-node/          # WHIP ingest -> MTU-fragmented UDP relay -> Edges + 2nd-stage PLI
    └── edge-node/            # UDP relay reassembly -> WHEP fanout to viewers + 1st-stage PLI
```

```text
WHIP Publisher (OBS / Browser)
   │  POST /whip/{id} + WebRTC UDP (H.264 42e01f + Opus)
   ▼
origin-node  ──[ 28B header + <=1172B chunks (UDP <=1200B) ]──▶  edge-node  ──▶  WHEP Viewers
             ◀─[ 9B aggregated PLI (0x01 + stream_id)       ]──             ◀──  PLI / FIR
```

---

## Quick Start

### 1. Build and Run All Tests (Unit + Real WebRTC E2E)

Requires Rust 1.89+ (Edition 2024).

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

> **WSL2 tip**: If the repo lives under `/mnt/d/`, set `CARGO_TARGET_DIR="$HOME/.cache/cargo-target/xdn-core"` to build on the Linux filesystem at full speed.

What `cargo test --workspace` verifies:
- **`core-router` (31 tests)**: 10,000-viewer PLI burst collapse, 2-stage Edge → Origin PLI aggregation, keyframe cancellation, 45 KB MTU fragmentation/reassembly, out-of-order & duplicate chunks, missing-fragment timeout eviction, zero-copy `Bytes` fanout, `EdgeRegistry` dynamic lifecycle / least-loaded routing / scale-out threshold, 13B UDP heartbeat wire format, `CoreMetrics` snapshots.
- **`node-kit` (5 tests)**: Strict H.264 Constrained Baseline (`42e01f`, `packetization-mode=1`) + Opus codec pinning, Annex-B IDR/SPS scanner, HTTP/1.1 WHIP/WHEP `OPTIONS`/`POST`/`DELETE`/`GET /metrics` and Bearer token auth, flat JSON control helpers.
- **`edge-node` E2E (`e2e_origin_edge` & `e2e_control_plane`)**:
  - Real `str0m` WHIP Publisher → `origin-node` → fragmented UDP relay → `edge-node` → real `str0m` WHEP Viewer over localhost ICE/DTLS/SRTP, verifying PLI propagation, >MTU H.264 IDR keyframe + Opus delivery, and `DELETE` teardown.
  - Multi-Edge dynamic control plane: zero static Edges on Origin, dynamic `POST /control/edges` registration of Edge 1 & Edge 2, least-loaded `GET /control/route/{id}` selection, live >MTU fanout to both Edges, Edge 2 crash simulation & automatic heartbeat-timeout eviction from `ForwardTable`, and graceful `DELETE /control/edges/{id}`.

### 2. Run Origin & Edge Locally

Start both nodes together in one terminal:

```bash
bash scripts/run-local.sh
```

Or run them separately in two terminals (`cargo run -p origin-node` and `cargo run -p edge-node`).

Inspect live JSON metrics anytime:
- `curl http://127.0.0.1:8080/metrics`
- `curl http://127.0.0.1:8081/metrics`

> **WSL2 Mirrored Networking note**: On native Linux/EC2/VPS, `origin-node` and `edge-node` work out of the box. When running the Rust nodes inside WSL2 (Mirrored mode) while viewing from Windows Chrome, run the included Windows-side helper `node scripts/wsl-win-udp-bridge.mjs` alongside `XDN_ORIGIN_INGEST_UDP=127.0.0.1:20000 XDN_ORIGIN_PUBLIC_UDP=<LAN_IP>:10000 XDN_EDGE_VIEWER_UDP=127.0.0.1:21000 XDN_EDGE_PUBLIC_UDP=<LAN_IP>:11000 bash scripts/run-local.sh` so bidirectional UDP bypasses WSL2's shared-IP loopback hairpin quirk.

### 3. Stream with OBS Studio or Browser Test Pages

**Option A — Browser-only test (no OBS required):**
1. Open `http://127.0.0.1:8080/` in Chrome/Edge and click **Start Publishing** (`POST /whip/1`).
2. Open `http://127.0.0.1:8081/` in another tab and click **Connect** (`POST /whep/1`).

**Option B — OBS Studio WHIP:**
1. **Settings → Stream**: Service = `WHIP`, Server = `http://127.0.0.1:8080/whip/1` (set Bearer Token if `XDN_BEARER_TOKEN` is configured).
2. **Settings → Output (Advanced)**: Encoder = `x264`, Rate Control = `CBR` (~2500 Kbps), Keyframe Interval = `1 s`, Profile = `baseline`, Tune = `zerolatency`.
3. Open `web/whep-test.html` and click **Connect**.

---

## Docker & External Service Integration

A single multi-stage `distroless` image (`~38 MB`, non-root) bundles both `origin-node` and `edge-node`, switching roles via container command (`origin-node` or `edge-node`):

```bash
# Build single image and launch a 3-container dynamic cluster (origin + edge-1 + edge-2)
docker compose up --build -d

# Run external-service integration demo (health, /control/edges, /control/route/1, DataChannel injection)
bash examples/external-service-demo.sh

# Test automatic failover (edge-2 is evicted after 5s heartbeat timeout)
docker compose stop edge-2

# Clean up
docker compose down
```

Other services can attach to the same Docker network and consume `xdn-core` purely over HTTP:
- `GET http://origin:8080/control/route/{stream_id}` → obtain the least-loaded Edge's `whep_endpoint` for viewers
- `POST http://origin:8080/control/streams/{stream_id}/data` → inject synchronized WebRTC DataChannel events

## Dynamic Control Plane (Stream Manager API)

`origin-node` exposes a minimal, cloud-agnostic control plane (protected by `XDN_BEARER_TOKEN` when set):

| Method & Path | Purpose |
|---|---|
| `GET /control/edges` | List active Edges, viewer counts, cluster capacity, and `scale_out_needed` flag |
| `POST /control/edges` | Dynamically register/update an Edge (`edge_id`, `relay_addr`, `whep_url`, `max_viewers`) and attach all live streams immediately |
| `POST /control/edges/{id}/heartbeat` | Refresh Edge liveness & viewer count over HTTP (in addition to 13B UDP heartbeats `0x03`) |
| `DELETE /control/edges/{id}` | Gracefully deregister an Edge and detach it from `ForwardTable` |
| `GET /control/route/{stream_id}` | Return the least-loaded active Edge's `whep_endpoint` for a viewer (`503` if cluster is full/empty) |
| `POST /control/streams/{stream_id}/data` | Broadcast a synchronized DataChannel event (`{"label":"events","data":"..."}`) across all Edges to connected viewers |

## Configuration (Environment Variables)

| Node | Variable | Default |
|---|---|---|
| `origin-node` | `XDN_ORIGIN_HTTP` | `127.0.0.1:8080` |
| `origin-node` | `XDN_ORIGIN_INGEST_UDP` | `0.0.0.0:10000` |
| `origin-node` | `XDN_ORIGIN_PUBLIC_UDP` | auto-detected LAN IPv4 |
| `origin-node` | `XDN_ORIGIN_RELAY_UDP` | `127.0.0.1:10001` |
| `origin-node` | `XDN_EDGE_ADDR` | `127.0.0.1:11001` (comma-separated, or `none` for purely dynamic mode) |
| `origin-node` | `XDN_EDGE_HEARTBEAT_TIMEOUT_MS` | `10000` |
| `origin-node` | `XDN_SCALE_OUT_THRESHOLD` | `60` (%) |
| `edge-node` | `XDN_EDGE_ID` | `1` |
| `edge-node` | `XDN_EDGE_HTTP` | `127.0.0.1:8081` |
| `edge-node` | `XDN_EDGE_VIEWER_UDP` | `0.0.0.0:11000` |
| `edge-node` | `XDN_EDGE_PUBLIC_UDP` | auto-detected LAN IPv4 |
| `edge-node` | `XDN_EDGE_RELAY_UDP` | `127.0.0.1:11001` |
| `edge-node` | `XDN_ORIGIN_RELAY_ADDR` | `127.0.0.1:10001` |
| `edge-node` | `XDN_ORIGIN_CONTROL_HTTP` | unset (set e.g. `127.0.0.1:8080` to auto-register on startup) |
| `edge-node` | `XDN_EDGE_PUBLIC_WHEP_URL` | `http://<http_bind>` |
| `edge-node` | `XDN_EDGE_MAX_VIEWERS` | `500` |
| `edge-node` | `XDN_HEARTBEAT_INTERVAL_MS` | `2000` |
| Both | `XDN_BEARER_TOKEN` | unset (auth disabled) |
| Both | `XDN_DEBUG` | unset (set `1` for ICE/UDP trace logs) |

---

## Roadmap

- [x] **Step 0**: Workspace scaffold & architecture specification
- [x] **Step 1**: Pure Sans I/O `core-router` (`pli` / `router` / `relay` / `metrics`) + deterministic unit tests
- [x] **Step 2**: `node-kit` (HTTP WHIP/WHEP + `str0m` fixed codec pinning), `origin-node` ↔ `edge-node`, browser test pages, and real WebRTC E2E test
- [x] **Step 3-1**: Dynamic control plane (`EdgeRegistry`, `/control/edges`, `/control/route/{id}`, 13B UDP heartbeats & automatic expiry eviction)
- [x] **Step 3-2**: Synchronized WebRTC DataChannel fanout (`0x04` MTU-safe relay, publisher DC + `POST /control/streams/{id}/data` server injection)
- [x] **Step 3-3**: `mio`/epoll event-driven wakeup loop (0% idle CPU, sub-millisecond socket wakeups, exact earliest timer deadline)

## License

Dual-licensed under [MIT](https://opensource.org/licenses/MIT) or [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0).
