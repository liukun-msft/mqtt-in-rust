use crate::tls::ClientTlsOptions;
use clap::{Args, Parser, Subcommand};
use mqtt_codec::{ProtocolVersion, QoS};
use std::net::IpAddr;
use std::path::PathBuf;

/// A clean, lightweight MQTT (3.1.1 & 5.0) dev broker built from scratch in Rust.
#[derive(Debug, Parser)]
#[command(name = "mqtt-in-rust", version, about)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start the local MQTT broker (default when no subcommand is provided).
    Serve(ServeArgs),
    /// Publish a single message to a topic.
    Pub(PubArgs),
    /// Subscribe to a topic filter and print incoming messages.
    Sub(SubArgs),
    /// Replay a recorded JSONL traffic capture against an MQTT broker.
    Replay(ReplayArgs),
    /// Run a built-in concurrent publish throughput & latency benchmark.
    Bench(BenchArgs),
    /// Generate a starter `mqtt-in-rust.toml` configuration file.
    InitConfig(InitConfigArgs),
}

#[derive(Debug, Args, Default)]
pub struct ServeArgs {
    /// Path to a TOML configuration file (CLI flags override file values).
    #[arg(short = 'c', long)]
    pub config: Option<PathBuf>,

    /// IP address to bind the TCP (and optional WS) listener to [default: 127.0.0.1].
    #[arg(short = 'H', long)]
    pub host: Option<IpAddr>,

    /// TCP port to listen on [default: 1883].
    #[arg(short, long)]
    pub port: Option<u16>,

    /// Optional WebSocket listener port (e.g. 8083) for `ws://<host>:<ws_port>/mqtt`.
    #[arg(long)]
    pub ws_port: Option<u16>,

    /// Maximum MQTT packet size in bytes [default: 1048576].
    #[arg(long)]
    pub max_packet_size: Option<usize>,

    /// Per-client bounded outbound queue capacity [default: 256].
    #[arg(long)]
    pub client_queue_size: Option<usize>,

    /// Interval in seconds to publish `$SYS/broker/*` metrics (0 disables `$SYS`) [default: 10].
    #[arg(long)]
    pub sys_interval: Option<u64>,

    /// Basic auth credentials in `user:pass` format (repeatable). Enables auth when provided.
    #[arg(long = "user", value_parser = parse_user_credential)]
    pub users: Vec<(String, String)>,

    /// Path to PEM-encoded TLS server certificate chain (requires --tls-key).
    #[arg(long, requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,

    /// Path to PEM-encoded TLS server private key (requires --tls-cert).
    #[arg(long, requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,

    /// Launch interactive real-time TUI traffic inspector instead of stdout logs.
    #[arg(long)]
    pub tui: bool,

    /// Record all published MQTT messages to a JSONL file for later replay.
    #[arg(long)]
    pub record: Option<PathBuf>,
}

#[derive(Debug, Args, Default, Clone)]
pub struct ClientTlsArgs {
    /// Connect using TLS (MQTTS).
    #[arg(long)]
    pub tls: bool,

    /// Path to a custom PEM CA certificate file to trust (implies --tls).
    #[arg(long)]
    pub ca_cert: Option<PathBuf>,

    /// Skip TLS server certificate verification for local self-signed dev certs (implies --tls).
    #[arg(long)]
    pub insecure: bool,
}

impl From<ClientTlsArgs> for ClientTlsOptions {
    fn from(value: ClientTlsArgs) -> Self {
        Self {
            enabled: value.tls,
            ca_cert: value.ca_cert,
            insecure: value.insecure,
        }
    }
}

#[derive(Debug, Args)]
pub struct PubArgs {
    /// Broker hostname or IP.
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    pub host: String,

    /// Broker TCP port.
    #[arg(short, long, default_value_t = 1883)]
    pub port: u16,

    /// MQTT protocol version (`3.1.1` or `5`).
    #[arg(long, default_value = "3.1.1", value_parser = parse_protocol)]
    pub protocol: ProtocolVersion,

    /// Topic name to publish to.
    #[arg(short, long)]
    pub topic: String,

    /// Payload message to send.
    #[arg(short, long, default_value = "")]
    pub message: String,

    /// QoS level (0, 1, or 2).
    #[arg(short, long, default_value = "0", value_parser = parse_qos)]
    pub qos: QoS,

    /// Set the MQTT RETAIN flag.
    #[arg(short, long)]
    pub retain: bool,

    /// Optional custom MQTT client ID.
    #[arg(long)]
    pub client_id: Option<String>,

    /// Optional username for authentication.
    #[arg(short = 'u', long)]
    pub username: Option<String>,

    /// Optional password for authentication.
    #[arg(short = 'P', long)]
    pub password: Option<String>,

    /// MQTT 5.0 Message Expiry Interval in seconds.
    #[arg(long)]
    pub message_expiry: Option<u32>,

    /// MQTT 5.0 Content Type property (e.g. `application/json`).
    #[arg(long)]
    pub content_type: Option<String>,

    /// MQTT 5.0 User Property in `key=value` format (repeatable).
    #[arg(long = "user-prop", value_parser = parse_user_prop)]
    pub user_properties: Vec<(String, String)>,

    #[command(flatten)]
    pub tls: ClientTlsArgs,
}

#[derive(Debug, Args)]
pub struct SubArgs {
    /// Broker hostname or IP.
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    pub host: String,

    /// Broker TCP port.
    #[arg(short, long, default_value_t = 1883)]
    pub port: u16,

    /// MQTT protocol version (`3.1.1` or `5`).
    #[arg(long, default_value = "3.1.1", value_parser = parse_protocol)]
    pub protocol: ProtocolVersion,

    /// Topic filter to subscribe to (supports '+', '#', and '$share/{group}/{filter}').
    #[arg(short, long)]
    pub topic: String,

    /// Requested QoS level (0, 1, or 2).
    #[arg(short, long, default_value = "0", value_parser = parse_qos)]
    pub qos: QoS,

    /// Optional custom MQTT client ID.
    #[arg(long)]
    pub client_id: Option<String>,

    /// Optional username for authentication.
    #[arg(short = 'u', long)]
    pub username: Option<String>,

    /// Optional password for authentication.
    #[arg(short = 'P', long)]
    pub password: Option<String>,

    /// KeepAlive interval in seconds.
    #[arg(long, default_value_t = 30)]
    pub keep_alive: u16,

    /// Exit automatically after receiving N messages.
    #[arg(short = 'n', long)]
    pub count: Option<usize>,

    #[command(flatten)]
    pub tls: ClientTlsArgs,
}

#[derive(Debug, Args)]
pub struct ReplayArgs {
    /// Path to a recorded `.jsonl` capture file created by `serve --record`.
    pub file: PathBuf,

    /// Target broker hostname or IP.
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    pub host: String,

    /// Target broker TCP port.
    #[arg(short, long, default_value_t = 1883)]
    pub port: u16,

    /// MQTT protocol version (`3.1.1` or `5`).
    #[arg(long, default_value = "3.1.1", value_parser = parse_protocol)]
    pub protocol: ProtocolVersion,

    /// Playback speed multiplier (e.g. `2.0` replays twice as fast).
    #[arg(long, default_value_t = 1.0)]
    pub speed: f64,

    /// Ignore recorded inter-message delays and publish immediately.
    #[arg(long)]
    pub no_delay: bool,

    /// Loop playback continuously until Ctrl-C.
    #[arg(long = "loop")]
    pub repeat: bool,

    /// Optional custom MQTT client ID.
    #[arg(long)]
    pub client_id: Option<String>,

    /// Optional username for authentication.
    #[arg(short = 'u', long)]
    pub username: Option<String>,

    /// Optional password for authentication.
    #[arg(short = 'P', long)]
    pub password: Option<String>,

    #[command(flatten)]
    pub tls: ClientTlsArgs,
}

#[derive(Debug, Args)]
pub struct BenchArgs {
    /// Target broker hostname or IP.
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    pub host: String,

    /// Target broker TCP port.
    #[arg(short, long, default_value_t = 1883)]
    pub port: u16,

    /// MQTT protocol version (`3.1.1` or `5`).
    #[arg(long, default_value = "5", value_parser = parse_protocol)]
    pub protocol: ProtocolVersion,

    /// Number of concurrent publishing clients.
    #[arg(short = 'c', long, default_value_t = 8)]
    pub clients: usize,

    /// Number of messages each client publishes.
    #[arg(short = 'n', long, default_value_t = 500)]
    pub messages: usize,

    /// Payload size in bytes.
    #[arg(short = 's', long, default_value_t = 64)]
    pub payload_size: usize,

    /// QoS level (0, 1, or 2).
    #[arg(short, long, default_value = "1", value_parser = parse_qos)]
    pub qos: QoS,

    /// Topic prefix (`<prefix>/<client_idx>`).
    #[arg(short, long, default_value = "bench/client")]
    pub topic_prefix: String,

    /// Optional username for authentication.
    #[arg(short = 'u', long)]
    pub username: Option<String>,

    /// Optional password for authentication.
    #[arg(short = 'P', long)]
    pub password: Option<String>,

    #[command(flatten)]
    pub tls: ClientTlsArgs,
}

#[derive(Debug, Args)]
pub struct InitConfigArgs {
    /// Optional output file path (prints to stdout when omitted).
    #[arg(short, long)]
    pub output: Option<PathBuf>,
}

fn parse_qos(s: &str) -> Result<QoS, String> {
    match s {
        "0" => Ok(QoS::AtMostOnce),
        "1" => Ok(QoS::AtLeastOnce),
        "2" => Ok(QoS::ExactlyOnce),
        _ => Err("QoS must be 0, 1, or 2".to_owned()),
    }
}

fn parse_protocol(s: &str) -> Result<ProtocolVersion, String> {
    match s {
        "3.1.1" | "3" | "4" => Ok(ProtocolVersion::V311),
        "5" | "5.0" => Ok(ProtocolVersion::V50),
        _ => Err("protocol must be '3.1.1' or '5'".to_owned()),
    }
}

fn parse_user_credential(s: &str) -> Result<(String, String), String> {
    let Some((user, pass)) = s.split_once(':') else {
        return Err("credential must be in 'user:pass' format".to_owned());
    };
    if user.is_empty() {
        return Err("username cannot be empty".to_owned());
    }
    Ok((user.to_owned(), pass.to_owned()))
}

fn parse_user_prop(s: &str) -> Result<(String, String), String> {
    let Some((k, v)) = s.split_once('=') else {
        return Err("user property must be in 'key=value' format".to_owned());
    };
    if k.is_empty() {
        return Err("user property key cannot be empty".to_owned());
    }
    Ok((k.to_owned(), v.to_owned()))
}
