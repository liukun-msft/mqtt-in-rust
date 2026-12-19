use clap::{Args, Parser, Subcommand};
use mqtt_codec::{DEFAULT_MAX_PACKET_SIZE, QoS};
use std::net::IpAddr;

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
}

impl Default for ServeArgs {
    fn default() -> Self {
        Self {
            host: IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            port: 1883,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            client_queue_size: 256,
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

    /// Topic name to publish to.
    #[arg(short, long)]
    pub topic: String,

    /// Payload message to send.
    #[arg(short, long, default_value = "")]
    pub message: String,

    /// QoS level (0 or 1).
    #[arg(short, long, default_value = "0", value_parser = parse_qos)]
    pub qos: QoS,

    /// Set the MQTT RETAIN flag.
    #[arg(short, long)]
    pub retain: bool,

    /// Optional custom MQTT client ID.
    #[arg(long)]
    pub client_id: Option<String>,
}

#[derive(Debug, Args)]
pub struct SubArgs {
    /// Broker hostname or IP.
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    pub host: String,

    /// Broker TCP port.
    #[arg(short, long, default_value_t = 1883)]
    pub port: u16,

    /// Topic filter to subscribe to (supports '+' and '#').
    #[arg(short, long)]
    pub topic: String,

    /// Requested QoS level (0 or 1).
    #[arg(short, long, default_value = "0", value_parser = parse_qos)]
    pub qos: QoS,

    /// Optional custom MQTT client ID.
    #[arg(long)]
    pub client_id: Option<String>,

    /// KeepAlive interval in seconds.
    #[arg(long, default_value_t = 30)]
    pub keep_alive: u16,

    /// Exit automatically after receiving N messages.
    #[arg(short = 'n', long)]
    pub count: Option<usize>,
}

fn parse_qos(s: &str) -> Result<QoS, String> {
    match s {
        "0" => Ok(QoS::AtMostOnce),
        "1" => Ok(QoS::AtLeastOnce),
        _ => Err("QoS must be 0 or 1 in Phase 1".to_owned()),
    }
}
