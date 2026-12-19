# mqtt-in-rust

A clean, lightweight **MQTT 3.1.1 & 5.0** dev broker built from scratch in Rust — with a real-time interactive **TUI traffic inspector** and **JSONL traffic recording/replay**.

Designed as a **zero-config, single-binary** local MQTT broker for development, debugging, and integration testing — with built-in `pub`, `sub`, and `replay` CLI commands so you can test workflows immediately without Docker or external tools.

## Highlights

- **Dual-protocol auto-negotiation on a single port**: Seamlessly serves MQTT 3.1.1 and MQTT 5.0 clients simultaneously with automatic cross-version message routing.
- **Full QoS 0 / 1 / 2**: Complete QoS 2 four-step handshake (`PUBLISH → PUBREC → PUBREL → PUBCOMP`) with inbound Packet ID deduplication and outbound in-flight tracking.
- **Persistent Sessions & Expiry**: Preserves subscriptions and bounded offline QoS 1/2 queues across disconnects (`clean_session=0` / `clean_start=0` + `session_expiry_interval`), with automatic expiration sweeping.
- **MQTT 5.0 Features**: Properties, Reason Codes, Shared Subscriptions (`$share/{group}/{filter}` round-robin), Topic Aliases, Message Expiry Interval (including retained & offline messages), and Subscription Options (`no_local`, `retain_as_published`, `retain_handling`, `subscription_identifiers`).
- **Optional Security**: Repeatable `--user user:pass` basic authentication and optional TLS (`--tls-cert` / `--tls-key` via `tokio-rustls`).
- **Real-Time TUI Inspector (`serve --tui`)**: Interactive `ratatui` dashboard with live throughput sparkline, client session inspector, hierarchical topic tree, and automatic JSON / UTF-8 / Hex payload preview.
- **Traffic Recording & Replay**: Capture live traffic with `serve --record traffic.jsonl` and reproduce scenarios deterministically with `mqtt-in-rust replay traffic.jsonl`.

## Architecture

```mermaid
flowchart LR
    C1[MQTT 3.1.1 Client] <-->|TCP / TLS| RW1[Read / Write Tasks\nbounded mpsc + Topic Alias]
    C2[MQTT 5.0 Client] <-->|TCP / TLS| RWN[Read / Write Tasks\nbounded mpsc + Topic Alias]

    subgraph "crates/mqtt-codec (Pure Sans-IO)"
        CODEC[Unified Packet IR\nMQTT 3.1.1 + 5.0 Properties & ReasonCodes]
    end

    RW1 -.-> CODEC
    RWN -.-> CODEC

    RW1 -->|RouterCommand| ROUTER
    RWN -->|RouterCommand| ROUTER
    ROUTER -->|try_send| RW1
    ROUTER -->|try_send| RWN

    subgraph "crates/broker"
        ROUTER[Single Router Actor\nTopicTrie + QoS 2 + Sessions + Retained]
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

- **`crates/mqtt-codec`**: Pure Sans-IO MQTT 3.1.1 & 5.0 codec depending only on `bytes` and `thiserror` (zero `tokio` dependency). Covers all 15 control packets (`CONNECT`..`AUTH`), MQTT 5.0 Properties, Reason Codes, Subscription Options, strict `max_packet_size`, 4-byte variable integer bounds, UTF-8 / NUL checks, and topic/filter/shared-subscription validation.
- **`crates/broker`** (binary: `mqtt-in-rust`): Async `tokio` TCP/TLS broker built around a lock-free single Router Actor owning the `TopicTrie`, independent per-connection read/write tasks, bounded per-client outbound queues (`mpsc`) to prevent slow-consumer OOM, a decoupled `EventBus`, an interactive `ratatui` TUI, JSONL recording/replay, and built-in `pub`/`sub` clients.

## Protocol Support Matrix

| Feature | MQTT 3.1.1 | MQTT 5.0 |
|---|:---:|:---:|
| All control packets (14 / 15 incl. `AUTH` codec) | ✅ | ✅ |
| QoS 0, QoS 1 (`PUBACK`), QoS 2 (`PUBREC`/`PUBREL`/`PUBCOMP`) | ✅ | ✅ |
| Wildcard routing (`+`, `#`) & `$SYS` isolation | ✅ | ✅ |
| Retained messages & empty-payload clear | ✅ | ✅ |
| Last Will & Testament (LWT) & graceful `DISCONNECT` suppression | ✅ | ✅ |
| Duplicate ClientID takeover & 1.5× KeepAlive timeout | ✅ | ✅ |
| Persistent sessions (`session_present`) & offline QoS 1/2 queues | ✅ | ✅ |
| Session Expiry Interval & automatic expiration sweep | — | ✅ |
| Properties & Reason Codes | — | ✅ |
| Shared Subscriptions (`$share/{group}/{filter}` round-robin) | — | ✅ |
| Topic Alias resolution & `Topic Alias Maximum` | — | ✅ |
| Message Expiry Interval (live, retained & offline) | — | ✅ |
| Subscription Options (`no_local`, `retain_as_published`, `retain_handling`) | — | ✅ |
| Basic Auth (`--user`) & TLS (`--tls-cert` / `--tls-key`) | ✅ | ✅ |

## Quick Start

### 1. Start the local broker

```bash
# Zero-config TCP broker on 127.0.0.1:1883 with structured traffic logs
cargo run --bin mqtt-in-rust

# Launch with the real-time interactive TUI dashboard
cargo run --bin mqtt-in-rust -- serve --tui

# Enable basic auth, TLS, and JSONL traffic recording
cargo run --bin mqtt-in-rust -- serve \
  --host 127.0.0.1 --port 8883 \
  --user alice:secret --user bob:pass \
  --tls-cert cert.pem --tls-key key.pem \
  --record capture.jsonl \
  --tui
```

### 2. Subscribe & Publish with the built-in CLI

```bash
# Subscribe with MQTT 5.0 and QoS 2 (supports '+', '#', and '$share/{group}/{filter}')
cargo run --bin mqtt-in-rust -- sub --protocol 5 -t "sensors/+/temp" -q 2

# Publish with MQTT 5.0, QoS 2, and RETAIN
cargo run --bin mqtt-in-rust -- pub --protocol 5 -t "sensors/room1/temp" -m '{"temp":23.5}' -q 2 --retain

# With authentication
cargo run --bin mqtt-in-rust -- pub -u alice -P secret -t "secure/ping" -m "hello" -q 1
```

### 3. Record & Replay Traffic

```bash
# Record live broker traffic to JSONL (preserves both UTF-8 and binary payloads)
cargo run --bin mqtt-in-rust -- serve --record session.jsonl

# Replay captured traffic at 2x speed (or use --no-delay / --loop)
cargo run --bin mqtt-in-rust -- replay session.jsonl --protocol 5 --speed 2.0
```

## TUI Dashboard (`serve --tui`)

The interactive TUI consumes `EventBus` non-blockingly so it never adds latency to message routing, and cleanly restores terminal state on exit or panic.

- **Overview Bar**: Listen address (TCP/TLS), uptime, online & persisted-offline client counts, active subscriptions, total messages/bytes, LIVE/PAUSED indicator, and a 60-second `msg/s` throughput sparkline.
- **View 1 — Live Messages**: Real-time table with substring filtering by topic or client ID, paired with a **Payload Inspector** that auto-formats pretty-printed `[JSON]`, `[UTF-8]`, or classic `[HEX]` hexdump.
- **View 2 — Clients**: Active and persisted-offline sessions showing protocol version (`MQTT 3.1.1` / `MQTT 5.0`), peer address, KeepAlive, and per-client subscription list.
- **View 3 — Topic Tree**: Dynamic hierarchical topic tree with cumulative message counts, `RETAINED` badges, and latest payload preview.

### Keyboard Shortcuts

| Key | Action |
|---|---|
| `1` / `2` / `3` or `Tab` / `Shift+Tab` | Switch between Messages, Clients, and Topic Tree views |
| `↑` / `↓` or `k` / `j` (`g` / `G`) | Navigate list items (jump to top / bottom) |
| `/` (`Enter` apply, `Esc` clear) | Filter messages by topic or client ID |
| `Space` | Pause / resume live message capture |
| `x` | Toggle Auto (JSON/UTF-8/Hex) vs. forced Hexdump payload view |
| `c` | Clear captured message list |
| `q` or `Ctrl-C` | Gracefully exit TUI and shut down broker |

## CLI Reference

| Command | Key Flags |
|---|---|
| `mqtt-in-rust` / `serve` | `-H/--host`, `-p/--port`, `--max-packet-size`, `--client-queue-size`, `--user <user:pass>` (repeatable), `--tls-cert`, `--tls-key`, `--tui`, `--record <file.jsonl>` |
| `mqtt-in-rust pub` | `-H/--host`, `-p/--port`, `--protocol <3.1.1\|5>`, `-t/--topic`, `-m/--message`, `-q/--qos <0\|1\|2>`, `-r/--retain`, `--client-id`, `-u/--username`, `-P/--password` |
| `mqtt-in-rust sub` | `-H/--host`, `-p/--port`, `--protocol <3.1.1\|5>`, `-t/--topic`, `-q/--qos <0\|1\|2>`, `-n/--count`, `--keep-alive`, `--client-id`, `-u/--username`, `-P/--password` |
| `mqtt-in-rust replay <file>` | `-H/--host`, `-p/--port`, `--protocol <3.1.1\|5>`, `--speed <float>`, `--no-delay`, `--loop`, `--client-id`, `-u/--username`, `-P/--password` |

## Development & Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --workspace
```

## Roadmap

- [x] **Phase 1 (v0.1 — MVP)**: Pure Sans-IO MQTT 3.1.1 codec (all 14 packets + `proptest`), lock-free single Router Actor with `TopicTrie`, QoS 0/1, Retained Messages, LWT, duplicate ClientID takeover, 1.5× KeepAlive, `EventBus`, built-in `serve`/`pub`/`sub` CLI, and `rumqttc` E2E tests.
- [x] **Phase 2 (v0.2 — MQTT 5.0 & Protocol Completeness)**: Full MQTT 5.0 codec (Properties, Reason Codes, `AUTH`, Subscription Options) with single-port 3.1.1/5.0 auto-negotiation & interop, QoS 2 4-step handshake & deduplication, persistent sessions with offline queues & expiry, Shared Subscriptions, Topic Aliases, Message Expiry, basic auth (`--user`), optional TLS (`tokio-rustls`), and `rumqttc::v5` E2E tests.
- [x] **Phase 3 (v0.3 — Real-Time TUI & Dev Tooling)**: Interactive `ratatui` + `crossterm` TUI (`serve --tui`) with throughput sparkline, Clients / Topic Tree / Live Messages views, JSON/UTF-8/Hex payload inspector, JSONL traffic recording & replay (`--record` / `replay`), and GitHub Actions CI.

## License

MIT — see [LICENSE](LICENSE).

