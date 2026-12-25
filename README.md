# mqtt-in-rust

A clean, lightweight **MQTT 3.1.1 & 5.0** dev broker built from scratch in Rust — with **TCP / TLS / WebSocket** transports, a real-time interactive **TUI traffic inspector**, **JSONL traffic recording/replay**, and a built-in **benchmark** tool.

Designed as a **zero-config, single-binary** local MQTT broker for development, debugging, IoT prototyping, and CI/integration testing — zero Docker, zero external dependencies.

## Highlights (`v1.0.0`)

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
- **Real-Time TUI Inspector (`serve --tui`)**: Interactive `ratatui` dashboard with a 60s throughput sparkline, Clients / Topic Tree / Live Messages views, MQTT 5.0 property display, automatic JSON / UTF-8 / Hex payload preview, `$SYS` toggle, and help overlay.
- **Dev Tooling Built In**: `pub`, `sub`, `serve --record` + `replay`, `bench`, and `init-config` — all inside one binary, with client-side TLS support (`--tls` / `--ca-cert` / `--insecure`).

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

    subgraph "crates/broker"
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

- **`crates/mqtt-codec`**: Pure Sans-IO MQTT 3.1.1 & 5.0 codec depending only on `bytes` and `thiserror` (no `tokio`). Implements all 15 control packets (`CONNECT`..`AUTH`), full MQTT 5.0 Properties, Reason Codes, Subscription Options, strict `max_packet_size`, 4-byte variable integer bounds, UTF-8 / NUL checks, and topic/filter/shared-subscription validation.
- **`crates/broker`** (binary: `mqtt-in-rust`): Async `tokio` TCP/TLS/WebSocket broker built around a lock-free single Router Actor owning `TopicTrie`, independent per-connection read/write tasks, bounded per-client outbound queues (`mpsc`), Topic ACL, `$SYS` publisher, decoupled `EventBus`, `ratatui` TUI, JSONL record/replay, `bench`, and built-in `pub`/`sub` clients.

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

### 3. Record, Replay & Benchmark

```bash
# Record live broker traffic to JSONL (preserves both UTF-8 and binary payloads)
mqtt-in-rust serve --record session.jsonl

# Replay captured traffic at 2x speed (or --no-delay / --loop)
mqtt-in-rust replay session.jsonl --protocol 5 --speed 2.0

# Run built-in concurrent publish throughput & latency benchmark
mqtt-in-rust bench --clients 8 --messages 1000 --qos 1 --payload-size 128
```

## TUI Dashboard (`serve --tui`)

The interactive TUI consumes `EventBus` non-blockingly so it never slows down routing, and restores terminal state safely on normal exit or panic.

- **Overview Bar**: TCP/TLS & WebSocket URLs, uptime, online & persisted-offline client counts, subscriptions, total messages/bytes, LIVE/PAUSED badge, and a 60-second `msg/s` sparkline.
- **View 1 — Live Messages**: Filterable live stream paired with a **Payload Inspector** showing MQTT 5.0 properties and auto-formatted `[JSON]`, `[UTF-8]`, or `[HEX]` payload views.
- **View 2 — Clients**: Online and persisted-offline sessions showing protocol version, peer address, KeepAlive, and active subscription list.
- **View 3 — Topic Tree**: Dynamic hierarchical topic tree with cumulative counts, `RETAINED` badges, and latest payload preview.

### Keyboard Shortcuts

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

## Development & Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo test --workspace
cargo build --release --workspace
```

See [CHANGELOG.md](CHANGELOG.md) for the full release history (`v0.1.0` → `v1.0.0`).

## License

MIT — see [LICENSE](LICENSE).
