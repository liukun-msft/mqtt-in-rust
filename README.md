# mqtt-in-rust

A clean, lightweight MQTT (3.1.1 & 5.0) dev broker built from scratch in Rust — with real-time traffic inspection and an upcoming TUI.

Designed as a **zero-config, single-binary** local MQTT broker for development, debugging, and integration testing — with built-in `pub`/`sub` CLI commands so you can test workflows immediately without Docker or external tools.

## Architecture

```mermaid
flowchart LR
    C1[MQTT Client 1] <-->|TCP| RW1[Read / Write Tasks\nbounded mpsc]
    C2[MQTT Client N] <-->|TCP| RWN[Read / Write Tasks\nbounded mpsc]

    subgraph "crates/mqtt-codec (Pure Sans-IO)"
        CODEC[Packet IR + ProtocolVersion\n+ Properties mount point]
    end

    RW1 -.-> CODEC
    RWN -.-> CODEC

    RW1 -->|RouterCommand| ROUTER
    RWN -->|RouterCommand| ROUTER
    ROUTER -->|try_send| RW1
    ROUTER -->|try_send| RWN

    subgraph "crates/broker"
        ROUTER[Single Router Actor\nTopicTrie + Retained + Sessions]
        BUS[EventBus\nbroadcast channel]
        LOG[Structured Traffic Logger\nPhase 1]
        TUI[Real-Time TUI Inspector\nPhase 3]
        ROUTER --> BUS
        BUS --> LOG
        BUS -.-> TUI
    end
```

### Workspace Layout

- **`crates/mqtt-codec`**: Pure Sans-IO MQTT codec depending only on `bytes` and `thiserror` (no `tokio`). Implements all 14 MQTT 3.1.1 control packets using a normalized Packet IR with `ProtocolVersion` and `Properties` mount points reserved for MQTT 5.0. Enforces strict `max_packet_size`, 4-byte Remaining Length bounds, UTF-8 / NUL checks, and topic/filter syntax validation.
- **`crates/broker`** (binary: `mqtt-in-rust`): Async `tokio` TCP server with a lock-free single Router Actor owning the `TopicTrie` prefix tree, independent per-connection read/write tasks, bounded per-client outbound queues (`mpsc`) to protect against slow consumers, a decoupled `EventBus`, and built-in `serve` / `pub` / `sub` CLI commands.

## Quick Start

### 1. Start the local broker (zero-config, defaults to `127.0.0.1:1883`)

```bash
cargo run --bin mqtt-in-rust
# or explicitly:
cargo run --bin mqtt-in-rust -- serve --host 127.0.0.1 --port 1883
```

### 2. Subscribe with the built-in client

```bash
cargo run --bin mqtt-in-rust -- sub -t "sensors/+/temp" -q 1
```

### 3. Publish with the built-in client

```bash
cargo run --bin mqtt-in-rust -- pub -t "sensors/room1/temp" -m "23.5" -q 1 --retain
```

### 4. Run tests & lint checks

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## Roadmap

- **Phase 1 (v0.1 MVP — Complete)**
  - Pure Sans-IO `mqtt-codec` covering all 14 MQTT 3.1.1 packet types, strict protocol validation, `proptest` roundtrip & fuzz testing.
  - Lock-free single Router Actor with `TopicTrie` (`+` / `#` wildcards, `$SYS` isolation, overlapping subscription QoS deduplication).
  - TCP listener, CONNECT/CONNACK, duplicate ClientID takeover, PINGREQ/PINGRESP & 1.5x KeepAlive timeout, QoS 0 & QoS 1 (`PUBACK`), Retained Messages, Last Will & Testament (with graceful `DISCONNECT` suppression), bounded per-client queues.
  - `clap` CLI (`serve`, `pub`, `sub`) with structured real-time traffic logs via `EventBus`.
  - Zero-Docker E2E test suite verified against third-party `rumqttc` client.
- **Phase 2 (v0.2 — MQTT 5.0 & Session Features)**
  - MQTT 5.0 Properties, Reason Codes, Topic Aliases, Session Expiry, Shared Subscriptions, QoS 2, and optional auth/TLS.
- **Phase 3 (v0.3 — Real-Time TUI Traffic Inspector)**
  - Interactive `ratatui` dashboard consuming `EventBus` for live client sessions, topic tree inspection, message payload viewer, and traffic filtering.

## License

MIT — see [LICENSE](LICENSE).

