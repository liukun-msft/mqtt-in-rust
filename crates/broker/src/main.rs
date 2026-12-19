use anyhow::Result;
use clap::Parser;
use mqtt_broker::cli::{Cli, Command, ServeArgs};
use mqtt_broker::client::{PubOptions, SubOptions, run_pub, run_sub};
use mqtt_broker::{Broker, BrokerConfig, TlsConfig, spawn_traffic_logger};
use std::net::SocketAddr;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        None => run_serve(ServeArgs::default()).await,
        Some(Command::Serve(args)) => run_serve(args).await,
        Some(Command::Pub(args)) => {
            run_pub(PubOptions {
                host: args.host,
                port: args.port,
                protocol: args.protocol,
                topic: args.topic,
                message: args.message,
                qos: args.qos,
                retain: args.retain,
                client_id: args.client_id,
                username: args.username,
                password: args.password,
            })
            .await
        }
        Some(Command::Sub(args)) => {
            run_sub(SubOptions {
                host: args.host,
                port: args.port,
                protocol: args.protocol,
                topic: args.topic,
                qos: args.qos,
                client_id: args.client_id,
                username: args.username,
                password: args.password,
                keep_alive: args.keep_alive,
                count: args.count,
            })
            .await
        }
    }
}

async fn run_serve(args: ServeArgs) -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();

    let tls = match (&args.tls_cert, &args.tls_key) {
        (Some(cert), Some(key)) => Some(TlsConfig::from_pem_files(cert, key)?),
        _ => None,
    };

    let config = BrokerConfig {
        bind_addr: SocketAddr::new(args.host, args.port),
        max_packet_size: args.max_packet_size,
        client_channel_capacity: args.client_queue_size,
        users: args.users.into_iter().collect(),
        tls,
        ..BrokerConfig::default()
    };

    let broker = Broker::bind(config).await?;
    let logger_handle = spawn_traffic_logger(&broker.event_bus());

    broker
        .run(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("received Ctrl-C, shutting down broker");
        })
        .await?;

    logger_handle.abort();
    Ok(())
}
