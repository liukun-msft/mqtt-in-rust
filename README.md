# mqtt-in-rust

[![CI](https://github.com/liukun-msft/mqtt-in-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/liukun-msft/mqtt-in-rust/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/liukun-msft/mqtt-in-rust)](https://github.com/liukun-msft/mqtt-in-rust/releases/latest)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](https://www.rust-lang.org)

A clean, lightweight **MQTT 3.1.1 & 5.0** dev broker built from scratch in Rust — with **TCP / TLS / WebSocket** transports, a real-time interactive **TUI traffic inspector**, **JSONL traffic recording/replay**, and a built-in **benchmark** tool.

Designed as a **zero-config, ~6.4 MiB single binary** for local IoT development, protocol debugging, and CI integration tests — **no Docker, no Erlang VM, no config files required**.

## TUI Traffic Inspector Preview

Launch `mqtt-in-rust serve --ws-port 8083 --tui` to inspect live traffic without adding latency to message routing (reproducible VHS recording script in [`docs/demo.tape`](docs/demo.tape)):

```text
┌ Broker Overview ─────────────────────────────────────────┐┌ Throughput: 128 msg/s (60s) ───────┐
│  LIVE  mqtt-in-rust v1.0.1  mqtt://127.0.0.1:1883        ││        ▁▂▃▅▆█▇▅▃▂▁▂▄▆▇█▆▄▂▁▂▃▅▆█ │
│        ws://127.0.0.1:8083/mqtt   Uptime: 00:04:12       ││ ▁▁▂▃▄▆▇█████████████████████████ │
│ Clients: 3 online (1 offline)  Subs: 6  Msgs: 482  54KiB │└────────────────────────────────────┘
└──────────────────────────────────────────────────────────┘
┌ Views ───────────────────────────────────────┐┌ Filter ────────────────────────────────────────┐
│ [1] Messages (482) │ [2] Clients (4) │ [3] Topic Tree ││ Press '/' to filter by topic or client...      │
└──────────────────────────────────────────────┘└────────────────────────────────────────────────┘
┌ Live Messages (482) ─────────────────────────────┐┌ Payload Inspector ─────────────────────────┐
│ #   Time    Client      Topic             QoS Sz ││ Topic: sensors/room1/temp                  │
│ 482 +42.1s  edge-gw-1   sensors/room1/..  1  37B ││ Client: edge-gw-1  QoS: 1  Retain: true    │
│ 481 +41.4s  edge-gw-2   sensors/room2/..  2  37B ││ Format: [JSON]   Size: 37 bytes            │
│ 480 +40.9s  alert-svc   alerts/gateway    1  23B ││ MQTT5: content-type=application/json       │
│ 479 +38.0s  edge-gw-1   sensors/room1/..  1  37B ││        unit=celsius                        │
│                                                  ││ ────────────────────────────────────────── │
│                                                  ││ {                                          │
│                                                  ││   "humidity": 48,                          │
│                                                  ││   "ok": true,                              │
│                                                  ││   "temp": 23.5                             │
│                                                  ││ }                                          │
└──────────────────────────────────────────────────┘└────────────────────────────────────────────┘
 [1-3/Tab] View  [↑↓/jk] Nav  [/] Filter  [Space] Pause  [x] Hex  [s] -$SYS  [c] Clear  [?] Help  [q] Quit
```

## Installation

### Option 1: Pre-built Single Binary (Recommended)

Download the latest archive for **Linux (`x86_64`)**, **macOS (`aarch64`)**, or **Windows (`x86_64`)** from [GitHub Releases](https://github.com/liukun-msft/mqtt-in-rust/releases/latest) and place `mqtt-in-rust` on your `PATH`.

### Option 2: Install via Cargo

```bash
cargo install --git https://github.com/liukun-msft/mqtt-in-rust mqtt-in-rust
```

### Option 3: Build & Run from Source

```bash
git clone https://github.com/liukun-msft/mqtt-in-rust.git
cd mqtt-in-rust
cargo run --release --bin mqtt-in-rust -- serve --tui
```

## Benchmarks

Measured locally using the built-in `mqtt-in-rust bench` command against a release build (`mqtt-in-rust 1.0.1`, `--sys-interval 0`, `RUST_LOG=error`):

- **Environment**: AMD EPYC 7763 (16 logical cores), Windows 11 Enterprise, Rust 1.100.1 (`--release`)
- **Single binary size**: **6.42 MiB**
- **Memory footprint**: **9.43 MiB** idle RSS → **10.87 MiB** peak RSS across 220,000 published messages

| Scenario (MQTT 5.0, 8 concurrent clients, 64 B payload) | Messages | Throughput | Bandwidth | Avg Latency | P95 Latency |
|---|---:|---:|---:|---:|---:|
| **QoS 0** (`-c 8 -n 20000 -s 64 -q 0`) | 160,000 | **211,169 msg/s** | 12.89 MiB/s | — | — |
| **QoS 1** (`-c 8 -n 5000 -s 64 -q 1`, per-msg `PUBACK`) | 40,000 | **32,167 msg/s** | 1.96 MiB/s | **0.25 ms** | **0.40 ms** |
| **QoS 2** (`-c 8 -n 2500 -s 64 -q 2`, 4-step handshake) | 20,000 | **15,771 msg/s** | 0.96 MiB/s | **0.50 ms** | **0.91 ms** |

### Reproduce Locally

```bash
# Terminal 1: start release broker
RUST_LOG=error mqtt-in-rust serve -p 18839 --sys-interval 0

# Terminal 2: run QoS 0 / 1 / 2 benchmarks
mqtt-in-rust bench -p 18839 --protocol 5 -c 8 -n 20000 -s 64 -q 0
mqtt-in-rust bench -p 18839 --protocol 5 -c 8 -n 5000  -s 64 -q 1
mqtt-in-rust bench -p 18839 --protocol 5 -c 8 -n 2500  -s 64 -q 2
```

## Highlights

- **Dual-Protocol Auto-Negotiation**: Simultaneously serves **MQTT 3.1.1** and **MQTT 5.0** on the same port with seamless cross-version routing.
- **Multi-Transport**: Native **TCP**, **TLS (MQTTS)** (`--tls-cert` / `--tls-key`), and **MQTT over WebSocket (WS / WSS)** (`--ws-port`, supporting `mqtt` / `mqttv3.1` subprotocols for browsers and MQTT.js).
- **Complete QoS 0 / 1 / 2**: Full QoS 2 four-step handshake (`PUBLISH → PUBREC → PUBREL → PUBCOMP`) with inbound deduplication and outbound in-flight tracking.
- **MQTT 5.0 Protocol Fidelity**:
  - Properties, Reason Codes, Subscription Options (`no_local`, `retain_as_published`, `retain_handling`, `subscription_identifiers`).
  - **Shared Subscriptions** (`$share/{group}/{filter}` round-robin delivery).
  - **Will Delay Interval** (cancels LWT if reconnected in time; fires on delay or session expiry).
  - **Server-Initiated `DISCONNECT`** (`0x8E SessionTakenOver`, `0x8D KeepAliveTimeout`, `0x82 ProtocolError`, `0x94 TopicAliasInvalid`, `0x8B ServerShuttingDown`).
  - **Client Flow Control & Limits**: Enforces client `Receive Maximum` and `Maximum Packet Size`, plus `Payload Format Indicator = 1` UTF-8 validation.
  - **Topic Alias** resolution and **Message Expiry Interval** (live, retained, and offline queued messages).
- **Persistent Sessions & Expiry**: Preserves subscriptions and bounded offline QoS 1/2 queues across disconnects (`clean_session=0` / `clean_start=0` + `session_expiry_interval`), with automatic expiration sweeping.
- **Declarative TOML Config & Topic ACL**: Zero-config out of the box, or configure `--config mqtt-in-rust.toml` (generated via `init-config`) with per-user `publish`/`subscribe` Topic ACLs and basic auth.
- **`$SYS/broker/*` Monitoring Topics**: Periodic retained broker metrics (`version`, `uptime`, `clients/*`, `subscriptions/count`, `messages/*`, `bytes/*`).
- **All-in-One Dev Tooling**: `serve`, `pub`, `sub`, `serve --record` + `replay`, `bench`, and `init-config` — with client-side TLS support (`--tls` / `--ca-cert` / `--insecure`).

## Architecture

```mermaid
flowchart LR
    C1[MQTT 3.1.1 / 5.0 Client] <-->|TCP / TLS| RW1[Read / Write Tasks\nbounded mpsc + Topic Alias]
    C2[Browser / MQTT.js Client] <-->|WS / WSS| RW2[WsByteStream Adapter\nRead / Write Tasks]

    subgraph "crates/mqtt-codec (Pure Sans-IO)"
        CODEC[Unified Packet IR\nMQTT 3.1.1 + 5.0 Properties & ReasonCodes]
    end

    RW1 -.-> CODEC
    RW2 -.-> CODEC

    RW1 -->|RouterCommand| ROUTER
    RW2 -->|RouterCommand| ROUTER
    ROUTER -->|try_send| RW1
    ROUTER -->|try_send| RW2

    subgraph "crates/broker (mqtt-in-rust)"
        ROUTER[Single Router Actor\nTopicTrie + ACL + QoS 2 + Sessions + $SYS]
        BUS[EventBus\nnon-blocking broadcast]
        LOG[Structured Traffic Logger]
        TUI[Interactive TUI Inspector]
        REC[JSONL Traffic Recorder]
        ROUTER --> BUS
        BUS --> LOG
        BUS --> TUI
        BUS --> REC
    end
```

### Workspace Layout

- **`crates/mqtt-codec`**: Pure Sans-IO MQTT 3.1.1 & 5.0 codec depending only on `bytes` and `thiserror` (zero `tokio`). Implements all 15 control packets (`CONNECT`..`AUTH`), full MQTT 5.0 Properties, Reason Codes, Subscription Options, strict `max_packet_size`, 4-byte variable integer bounds, UTF-8 / NUL checks, and topic/filter/shared-subscription validation.
- **`crates/broker`** (package & binary: `mqtt-in-rust`, lib: `mqtt_broker`): Async `tokio` TCP/TLS/WebSocket broker built around a lock-free single Router Actor owning `TopicTrie`, independent per-connection read/write tasks, bounded per-client outbound queues (`mpsc`), Topic ACL, `$SYS` publisher, decoupled `EventBus`, `ratatui` TUI, JSONL record/replay, `bench`, and built-in `pub`/`sub` clients.

## Protocol Support Matrix

| Feature | MQTT 3.1.1 | MQTT 5.0 |
|---|:---:|:---:|
| All control packets (14 / 15 incl. `AUTH` codec) | ✅ | ✅ |
| QoS 0, QoS 1 (`PUBACK`), QoS 2 (`PUBREC`/`PUBREL`/`PUBCOMP` + dedup) | ✅ | ✅ |
| Wildcard routing (`+`, `#`) & `$SYS` isolation | ✅ | ✅ |
| Retained messages & empty-payload clear | ✅ | ✅ |
| Last Will & Testament (LWT) & graceful `DISCONNECT` suppression | ✅ | ✅ |
| Duplicate ClientID takeover & 1.5× KeepAlive timeout | ✅ | ✅ |
| Persistent sessions (`session_present`) & bounded offline QoS 1/2 queues | ✅ | ✅ |
| TCP, TLS (MQTTS), and WebSocket (WS / WSS) transports | ✅ | ✅ |
| Basic Auth (`--user`) & per-user Topic ACL (`[auth.acl]`) | ✅ | ✅ |
| `$SYS/broker/*` retained monitoring topics | ✅ | ✅ |
| Properties, Reason Codes & Server-initiated `DISCONNECT` | — | ✅ |
| Session Expiry Interval & Will Delay Interval | — | ✅ |
| Shared Subscriptions (`$share/{group}/{filter}` round-robin) | — | ✅ |
| Topic Alias resolution & `Topic Alias Maximum` | — | ✅ |
| Message Expiry Interval (live, retained & offline) | — | ✅ |
| Client `Receive Maximum` flow control & `Maximum Packet Size` | — | ✅ |
| `Payload Format Indicator = 1` UTF-8 validation | — | ✅ |
| Subscription Options (`no_local`, `retain_as_published`, `retain_handling`) | — | ✅ |

## Quick Start

### 1. Start the local broker

```bash
# Zero-config TCP broker on 127.0.0.1:1883 with structured traffic logs
mqtt-in-rust

# Launch with the real-time TUI dashboard and WebSocket listener (ws://127.0.0.1:8083/mqtt)
mqtt-in-rust serve --ws-port 8083 --tui

# Generate a starter TOML config (with users, ACLs, TLS, WS, $SYS) and run with it
mqtt-in-rust init-config -o mqtt-in-rust.toml
mqtt-in-rust serve --config mqtt-in-rust.toml --tui
```

### 2. Subscribe & Publish with the built-in CLI

```bash
# Subscribe with MQTT 5.0 and QoS 2 (supports '+', '#', '$share/{group}/{filter}', and --tls)
mqtt-in-rust sub --protocol 5 -t "sensors/+/temp" -q 2

# Publish with MQTT 5.0 properties, QoS 2, and RETAIN
mqtt-in-rust pub --protocol 5 \
  -t "sensors/room1/temp" \
  -m '{"temp":23.5}' \
  -q 2 --retain \
  --content-type application/json \
  --message-expiry 300 \
  --user-prop unit=celsius

# Connect over TLS (use --ca-cert ca.pem, or --insecure for local self-signed dev certs)
mqtt-in-rust pub -p 8883 --insecure -u alice -P secret -t "secure/ping" -m "hello" -q 1
```

### 3. Record & Replay Traffic

```bash
# Record live broker traffic to JSONL (preserves both UTF-8 and binary payloads)
mqtt-in-rust serve --record session.jsonl

# Replay captured traffic at 2x speed (or --no-delay / --loop)
mqtt-in-rust replay session.jsonl --protocol 5 --speed 2.0
```

## TUI Keyboard Shortcuts

| Key | Action |
|---|---|
| `1` / `2` / `3` or `Tab` / `Shift+Tab` | Switch Messages / Clients / Topic Tree views |
| `↑` / `↓` or `k` / `j` (`g` / `G`) | Navigate list items (jump to top / bottom) |
| `/` (`Enter` apply, `Esc` clear) | Filter messages by topic or client ID |
| `Space` | Pause / resume live message capture |
| `x` | Toggle Auto (JSON/UTF-8/Hex) vs. forced Hexdump |
| `s` | Toggle hiding `$SYS/` system topics |
| `c` | Clear captured message list |
| `?` | Toggle keyboard shortcuts help overlay |
| `q` or `Ctrl-C` | Gracefully exit TUI and shut down broker |

## CLI Reference

| Command | Key Flags |
|---|---|
| `mqtt-in-rust` / `serve` | `-c/--config`, `-H/--host`, `-p/--port`, `--ws-port`, `--max-packet-size`, `--client-queue-size`, `--sys-interval`, `--user <user:pass>` (repeatable), `--tls-cert`, `--tls-key`, `--tui`, `--record <file.jsonl>` |
| `mqtt-in-rust pub` | `-H/--host`, `-p/--port`, `--protocol <3.1.1\|5>`, `-t/--topic`, `-m/--message`, `-q/--qos <0\|1\|2>`, `-r/--retain`, `--message-expiry`, `--content-type`, `--user-prop <k=v>`, `--client-id`, `-u/--username`, `-P/--password`, `--tls`, `--ca-cert`, `--insecure` |
| `mqtt-in-rust sub` | `-H/--host`, `-p/--port`, `--protocol <3.1.1\|5>`, `-t/--topic`, `-q/--qos <0\|1\|2>`, `-n/--count`, `--keep-alive`, `--client-id`, `-u/--username`, `-P/--password`, `--tls`, `--ca-cert`, `--insecure` |
| `mqtt-in-rust replay <file>` | `-H/--host`, `-p/--port`, `--protocol <3.1.1\|5>`, `--speed`, `--no-delay`, `--loop`, `--client-id`, `-u/--username`, `-P/--password`, `--tls`, `--ca-cert`, `--insecure` |
| `mqtt-in-rust bench` | `-H/--host`, `-p/--port`, `--protocol <3.1.1\|5>`, `-c/--clients`, `-n/--messages`, `-s/--payload-size`, `-q/--qos <0\|1\|2>`, `-t/--topic-prefix`, `-u/--username`, `-P/--password`, `--tls`, `--ca-cert`, `--insecure` |
| `mqtt-in-rust init-config` | `-o/--output <path>` |

## Sister Projects (Rust Protocol Dev Tools)

Part of a family of zero-config, single-binary Rust protocol tools with real-time TUI inspection:

- **[`mqtt-in-rust`](https://github.com/liukun-msft/mqtt-in-rust)** *(this repo)* — Lightweight MQTT 3.1.1 & 5.0 local dev broker (TCP / TLS / WebSocket) with real-time TUI inspector, JSONL record/replay, and built-in benchmark.
- **[`amqp-in-rust`](https://github.com/liukun-msft/amqp-in-rust)** — Lightweight AMQP 1.0 local dev broker built from scratch in Rust with flow-control & frame inspection TUI.
- **[`pg-tap`](https://github.com/liukun-msft/pg-tap)** — PostgreSQL wire-protocol debugging proxy with real-time slow SQL, N+1 detection, and bind-parameter reconstruction TUI.

## Development & Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo test --workspace
cargo build --release --workspace
```

See [CHANGELOG.md](CHANGELOG.md) for the full release history (`v0.1.0` → `v1.0.1`).

## License

MIT — see [LICENSE](LICENSE).
