use clap::{Args, Parser, Subcommand};
use mqtt_codec::{DEFAULT_MAX_PACKET_SIZE, ProtocolVersion, QoS};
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
}

#[derive(Debug, Args)]
pub struct ServeArgs {
    /// IP address to bind the TCP listener to.
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    pub host: IpAddr,

    /// TCP port to listen on.
    #[arg(short, long, default_value_t = 1883)]
    pub port: u16,

    /// Maximum MQTT packet size in bytes.
    #[arg(long, default_value_t = DEFAULT_MAX_PACKET_SIZE)]
    pub max_packet_size: usize,

    /// Per-client bounded outbound queue capacity.
    #[arg(long, default_value_t = 256)]
    pub client_queue_size: usize,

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

impl Default for ServeArgs {
    fn default() -> Self {
        Self {
            host: IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            port: 1883,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            client_queue_size: 256,
            users: Vec::new(),
            tls_cert: None,
            tls_key: None,
            tui: false,
            record: None,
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
