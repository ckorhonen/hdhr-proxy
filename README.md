# hdhr-proxy

A formally verified, zero-copy Rust virtual tuner and ring-buffer proxy for SiliconDust HDHomeRun devices.

It emulates an HDHomeRun tuner on your LAN (HTTP control API, MPEG-TS streaming, UPnP descriptor, and binary UDP port `65001` discovery) so clients like **Channels**, **Plex**, **Jellyfin**, and **VLC** can share physical tuners, re-tune instantaneously during a configurable grace window, survive transient upstream drops without closing downstream sockets, and filter out unplayable DRM channels.

## Architecture

```mermaid
flowchart LR
    HDHR["Physical HDHomeRun<br/>:80 control · :5004 TS"] --> FR["TsFramer<br/>188B sync · TEI/CC · PAT/PMT cache"]
    FR --> OPT["Optional stream_filter<br/>(stdin/stdout, e.g. ffmpeg)"]
    OPT --> RB["Zero-Copy RingBuffer<br/>Bytes Arc fan-out"]
    FR --> RB
    RB --> C1["Client 1 (Apple TV / Channels)"]
    RB --> C2["Client 2 (Plex DVR)"]
    RB --> CN["Client N (VLC / Jellyfin)"]
    MUX["PoolCore + TunerMux<br/>Z3-verified · grace period · auto-reconnect"] -. controls .-> HDHR
    MUX -. manages .-> RB
    UDP["UDP :65001 Responder<br/>CRC-32 + TLV discovery"] -. advertises .-> C1
```

## Highlights

- **1-to-N Tuner Sharing:** Multiple clients watching the same virtual channel share a single upstream physical HDHomeRun tuner.
- **Zero-Copy Fan-Out:** Chunks are stored as `bytes::Bytes` in a fixed-capacity circular ring buffer (`174 × 188 = 32,712` byte aligned chunks by default). Cloning to slow/fast readers is an `O(1)` atomic refcount bump; slow readers detect overruns and resync cleanly without stalling the producer.
- **Grace Period & Instant Re-Tune:** Keeps the upstream tuner warm briefly after the last client disconnects (`5 s` default). Re-tuning within the window serves from memory in sub-millisecond TTFB; if a new channel needs a slot on a full pool, the oldest grace slot is evicted immediately.
- **Transparent Auto-Reconnect:** Exponential-backoff reconnects keep downstream HTTP streams open across transient upstream EOFs or network hiccups.
- **188-Byte MPEG-TS Framing & PAT/PMT Priming:** Guarantees emitted chunks are exact multiples of 188 bytes starting with `0x47`, tracks TEI/CC/sync metrics, and caches PAT/PMT packets for late-joining clients.
- **HDHomeRun Firmware Compatibility:** Automatically streams from port `:5004` when `upstream_url` omits a port, omits `DashStreamURL` until native DASH streaming is supported (avoiding serving MPEG-TS on a DASH URL), validates the 8-hex-digit HDHomeRun Device ID checksum, and speaks the binary UDP `65001` discovery protocol with IEEE CRC-32 validation.
- **Lineup Filtering & Aliases:** Hide `DRM=1` ATSC 3.0 channels, restrict to favorites, hide/allow specific guide numbers, or remap virtual channels (e.g., `"7.1" = "107.1"`). Aliases respect all active filters and inherit their target's metadata, and lineup refreshes coalesce via singleflight locking with failure backoff.
- **Optional External Filter Hook:** Configure `[stream_filter]` (e.g., an `ffmpeg` audio-only remux pipeline) when needed; unset by default for pure zero-copy passthrough.
- **Built-In Observability:** Lock-free counters exported at `/api/stats` (JSON) and `/metrics` (Prometheus), plus `/healthz` and `/status.json`.

## Formal Verification

Core state-machine and buffer invariants are backed by **three layers** of verification:

| Layer | Coverage | Result |
|---|---|---|
| **Z3 SMT-LIB2 proofs** (`proofs/*.smt2`) | `16` deductive checks across `ring_buffer.smt2` (`P1`–`P5`), `tuner_mux.smt2` (`M1`–`M5`), and `ts_framer.smt2` (`T1`–`T4`, including `pending_out` conservation) | **All `unsat`** (no counterexamples exist) |
| **Exhaustive BFS model check** (`tests/model_check.rs`) | Explicit-state exploration over the real `PoolCore` struct (capacity bounds, grace biconditional, no false rejection, occupied & reallocated stale-generation safety, `clear()`, drain liveness) | **`607` unique states, `3,885` transitions verified** |
| **Property-based fuzzing** (`tests/proptest_suite.rs`) | Random byte splits/garbage and exact byte conservation for `TsFramer`, random push/read/lag schedules for `RingBuffer`, TLV/CRC bitflip fuzzing for `DiscoveryPacket`, Device ID checksums, DRM + alias lineup filter invariants | **`5/5` suites passing** *(caught and eliminated a real `prebuf == 0` overrun-flag edge case during development)* |
| **E2E integration tests** (`tests/integration_e2e.rs`) | In-process mock HDHomeRun server verifying 1-to-4 sharing, grace reuse/eviction, `503` full rejection, empty-`200` retry exhaustion, stalled-upstream read timeout/reconnect, singleflight lineup refresh & error backoff, observable filtered-subprocess cleanup, silent-filter & noisy-filter non-starving timeouts, empty-`200` EOF, broken-stdin, post-progress stalled-stdin, nonzero-exit, and truncated-body filter retry exhaustion, clean shutdown, `400` invalid duration, `DashStreamURL` omission, `lineup_status.json`/`lineup.post`/`lineup.xml`/`DeviceAuth` passthrough, and UDP `65001` discovery round-trip | **`17/17` passing** |

Run the entire verification gate locally:

```bash
./scripts/verify.sh
```

See [proofs/README.md](proofs/README.md) for theorem details.

## Benchmarks

### Criterion Micro-Benchmarks (Apple Silicon, Release Profile)

| Benchmark | Time | Throughput |
|---|---:|---:|
| `ring_fanout/1` (64 × 32 KiB chunks) | `1.24 µs` | `1,569 GiB/s` (logical zero-copy) |
| `ring_fanout/4` | `2.31 µs` | `3,373 GiB/s` |
| `ring_fanout/16` | `7.06 µs` | `4,416 GiB/s` |
| `ts_framer/aligned_1MiB` | `72.1 µs` | `13.52 GiB/s` |
| `ts_framer/resync_1MiB` | `73.8 µs` | `13.21 GiB/s` |
| `discovery_parse_and_reply` | `234 ns` | `~4.2M req/s` |

### Live Hardware 1-to-4 Shared-Tuner Test

Tested against a physical 4-tuner HDHomeRun (firmware `20261224`) streaming an ATSC 1.0 1080i HD broadcast (`~9.1 Mbps`) for `15 s` to **4 concurrent clients**:

- **Physical tuners allocated:** **`1`** (serving all `4` clients simultaneously)
- **Stream integrity across all 4 clients:** byte-for-byte identical payloads (`88,392` TS packets each), **`0` TEI errors, `0` CC errors, `0` sync losses, `0` client overruns**
- **Broadcast amplification:** `21.0 MiB` upstream → `67.8 MiB` downstream (`3.24×`) across 5 total sessions (including grace reconnect)
- **Cold TTFB (4 concurrent clients):** `414–418 ms` · **Grace-window reconnect TTFB:** **`0.8 ms`**
- **Memory & CPU:** `~11.7 MiB` RSS, low single-digit `%` CPU

*(Note: On a late-joining client reconnecting into an active grace stream, the initial PAT/PMT priming packets can cause a one-time CC jump at stream join on the client side while upstream `ts_cc_errors` stays `0`.)*

## Quick Start

### From Source (Rust 1.88+)

```bash
cp config.example.toml config.local.toml
# Edit upstream_url and advertise_addr for your LAN
cargo run --release -- --config config.local.toml
```

Or run purely with CLI flags / environment variables:

```bash
cargo run --release -- \
  --upstream http://192.168.1.50 \
  --bind 0.0.0.0:5004 \
  --advertise 192.168.1.10:5004 \
  --max-tuners 4 \
  --hide-drm
```

Use `--upstream-stream-url` if your upstream serves `/auto/v<ch>` on a custom host or port (by default port `5004` is appended automatically when `upstream_url` has no explicit port).

### Docker Compose (Linux / Synology NAS)

```bash
cp config.example.toml config.local.toml
# Edit config.local.toml with your upstream HDHomeRun IP and host LAN IP
docker compose up -d --build
```

`docker-compose.yml` uses `network_mode: host` so UDP port `65001` broadcast discovery works seamlessly with Apple TV (**Channels**), **Plex**, and **Jellyfin**.

### Client Setup

- **Channels / Plex / Jellyfin:** With `udp_discovery = true`, the virtual tuner (**HDHomeRun Proxy**) appears automatically on the same L2 subnet. For manual entry in Plex, point it at `<advertise_addr>` (e.g. `192.168.1.10:5004`).
- **VLC / mpv:** Open `http://<advertise_addr>/auto/v2.1` (optionally append `?duration=60`).

### HTTP Endpoints

| Path | Description |
|---|---|
| `GET /discover.json` | Virtual HDHomeRun identity, URLs, and upstream `DeviceAuth` passthrough (in-memory only) |
| `GET /lineup.json` | Filtered channel lineup with rewritten stream URLs (omits `DashStreamURL`) |
| `GET /lineup.xml` | XML representation of the filtered channel lineup |
| `GET /lineup_status.json` | Proxied upstream lineup scan status (invalidates lineup cache when scan completes) |
| `POST /lineup.post` | Proxied channel-scan/lineup action (adds `Origin`/`Referer` headers and invalidates cache) |
| `GET /status.json` | Live virtual tuner slot state (`active` / `grace` / idle) |
| `GET /device.xml` | UPnP device descriptor |
| `GET /auto/{channel}` / `/tuner/{channel}` | MPEG-TS stream (`video/mp2t`), optional `?duration=<secs>` |
| `GET /api/stats` | JSON telemetry snapshot |
| `GET /metrics` | Prometheus metrics |
| `GET /healthz` | Liveness probe (`ok`) |

## macOS Note

On modern macOS releases, unsigned binaries launched from a headless shell may hit Local Network Privacy (`EHOSTUNREACH` / `No route to host`) when connecting directly to LAN IPs. Run in a container/Linux host, codesign the binary, or grant your terminal/app Local Network permission in **System Settings → Privacy & Security → Local Network**.

## License

[MIT](LICENSE) © 2026 Chris Korhonen
