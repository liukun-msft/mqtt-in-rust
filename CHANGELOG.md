# Changelog

All notable changes to `mqtt-in-rust` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.1] - 2026-12-28

### Fixed
- **Broker Writer Task (`crates/broker/src/connection.rs`)**: Prevented `biased` `select!` from exiting early when `kick_tx` is dropped during a self-initiated disconnect (e.g. KeepAlive timeout), guaranteeing queued MQTT 5.0 `DISCONNECT` packets are flushed before socket shutdown.

### Changed
- **Packaging & `crates.io` Readiness**: Renamed workspace packages to `mqtt-in-rust` and `mqtt-in-rust-codec` (avoiding crates.io name collision while preserving `mqtt_broker` / `mqtt_codec` library names and the `mqtt-in-rust` binary), added `rust-version = "1.88"`, `readme`, `keywords`, `categories`, and explicit versioned dependency metadata; removed redundant `homepage` warnings.
- **Documentation**: Enhanced `README.md` with badges, pre-built release & Cargo installation instructions, real reproducible local benchmark numbers, terminal TUI preview, reproducible VHS script (`docs/demo.tape`), and Sister Projects links.

## [1.0.0] - 2026-12-25

### Added
- **MQTT 5.0 Protocol Completion**:
  - **Will Delay Interval** (§3.1.3.2.2): Delayed LWT firing on ungraceful disconnect, automatically cancelled if the client reconnects before the delay elapses or fired immediately when the session expires.
  - **Server-initiated `DISCONNECT`**: Sends MQTT 5.0 `DISCONNECT` with accurate `ReasonCode` before closing on duplicate ClientID takeover (`0x8E SessionTakenOver`), KeepAlive timeout (`0x8D KeepAliveTimeout`), protocol/malformed errors (`0x82`/`0x81`/`0x95`), invalid Topic Alias (`0x94 TopicAliasInvalid`), and graceful broker shutdown (`0x8B ServerShuttingDown`).
  - **Client Flow Control & Limits**: Enforces client-advertised `Receive Maximum` for outbound QoS 1/2 in-flight windows (holding overflow in bounded queues and draining upon `PUBACK`/`PUBCOMP`) and respects client `Maximum Packet Size`.
  - **Payload Format Indicator Validation**: Rejects MQTT 5.0 publishes with `payload_format_indicator = 1` containing invalid UTF-8 (`0x99 PayloadFormatInvalid`).
- **MQTT over WebSocket (`--ws-port`)**: Accept browser and MQTT.js connections at `ws://<host>:<ws_port>/mqtt` (and `wss://` when TLS is enabled) with `mqtt` / `mqttv3.1` subprotocol negotiation, seamlessly sharing the Router Actor with TCP clients.
- **Declarative TOML Configuration & Topic ACL**:
  - `--config <mqtt-in-rust.toml>` support with CLI flag overrides and zero-config fallback.
  - `mqtt-in-rust init-config` subcommand to generate a documented starter config.
  - Per-user fine-grained Topic ACL (`[auth.acl.<user>]` + `"*"` fallback) enforced on both `PUBLISH` and `SUBSCRIBE` (including `$share/` unwrapping).
- **`$SYS/broker/*` System Monitoring Topics**: Periodic retained metrics (`version`, `uptime`, `clients/connected`, `clients/total`, `subscriptions/count`, `messages/received`, `messages/sent`, `messages/retained/count`, `bytes/received`, `bytes/sent`), configurable via `--sys-interval` (`0` to disable).
- **Built-in Benchmark & CLI TLS**:
  - `mqtt-in-rust bench` concurrent load generator reporting throughput (`msg/s`, `MiB/s`) and average / P95 ACK latency.
  - `--tls`, `--ca-cert`, and `--insecure` flags across `pub`, `sub`, `replay`, and `bench`.
  - MQTT 5.0 publish flags on `pub`: `--message-expiry`, `--content-type`, and repeatable `--user-prop key=value`.
- **TUI Inspector Enhancements**: Displays WebSocket listen address, MQTT 5.0 message properties in Payload Inspector, `$SYS/` visibility toggle (`s`), and centered keyboard help overlay (`?`).
- **Release Automation**: Added `.github/workflows/release.yml` for multi-platform single-binary release builds (Linux, Windows, macOS).

## [0.3.0] - 2026-12-20

### Added
- Interactive real-time TUI traffic inspector (`mqtt-in-rust serve --tui`) built with `ratatui` + `crossterm`, featuring a 60-second throughput sparkline, Messages / Clients / Topic Tree views, automatic JSON / UTF-8 / Hex payload inspector, filtering, pause/resume, and panic-safe terminal restoration.
- Decoupled JSONL traffic recorder (`serve --record <path.jsonl>`) and playback subcommand (`mqtt-in-rust replay <path.jsonl>`).
- GitHub Actions CI workflow (`.github/workflows/ci.yml`) running `fmt`, `clippy`, `test`, and release build checks on Linux and Windows.

## [0.2.0] - 2026-12-20

### Added
- Complete MQTT 5.0 support in `mqtt-codec` (all 15 control packets including `AUTH`, full `Properties`, `ReasonCode`, subscription options, and single-port 3.1.1 / 5.0 auto-negotiation).
- Full QoS 2 four-step handshake (`PUBLISH → PUBREC → PUBREL → PUBCOMP`) with inbound deduplication and outbound tracking.
- Persistent sessions (`clean_session=0` / `clean_start=0` + `session_expiry_interval`) with bounded offline QoS 1/2 queues and automatic expiration sweeping.
- MQTT 5.0 Shared Subscriptions (`$share/{group}/{filter}` round-robin), Topic Aliases, and Message Expiry Interval.
- Optional basic authentication (`--user user:pass`) and TLS (`--tls-cert` / `--tls-key` via `tokio-rustls`).
- `rumqttc::v5` end-to-end integration tests.

## [0.1.0] - 2026-12-19

### Added
- Initial pure Sans-IO `mqtt-codec` crate covering all 14 MQTT 3.1.1 control packets with strict validation and `proptest` roundtrip/fuzz tests.
- Lock-free single Router Actor owning `TopicTrie` (`+`/`#` wildcards, `$SYS` isolation, QoS deduplication), independent per-connection read/write tasks with bounded `mpsc` queues, and decoupled `EventBus`.
- Core MQTT 3.1.1 features: TCP listener, CONNECT/CONNACK, duplicate ClientID takeover, 1.5× KeepAlive timeout, QoS 0/1, Retained Messages, and Last Will & Testament.
- Zero-config CLI (`serve`, `pub`, `sub`) and `rumqttc` E2E test suite.
