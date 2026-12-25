use anyhow::Result;
use clap::Parser;
use mqtt_broker::cli::{Cli, Command, ServeArgs};
use mqtt_broker::client::{PubOptions, SubOptions, run_pub, run_sub};
use mqtt_broker::{
    BenchOptions, Broker, BrokerConfig, FileConfig, ReplayOptions, TlsConfig,
    default_config_template, run_bench, run_replay, run_tui, spawn_recorder, spawn_traffic_logger,
};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::oneshot;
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
                tls: args.tls.into(),
                message_expiry: args.message_expiry,
                content_type: args.content_type,
                user_properties: args.user_properties,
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
                tls: args.tls.into(),
                keep_alive: args.keep_alive,
                count: args.count,
            })
            .await
        }
        Some(Command::Replay(args)) => {
            let sent = run_replay(ReplayOptions {
                file: args.file,
                host: args.host,
                port: args.port,
                protocol: args.protocol,
                speed: args.speed,
                no_delay: args.no_delay,
                repeat: args.repeat,
                client_id: args.client_id,
                username: args.username,
                password: args.password,
                tls: args.tls.into(),
            })
            .await?;
            println!("Replayed {sent} message(s).");
            Ok(())
        }
        Some(Command::Bench(args)) => {
            let report = run_bench(BenchOptions {
                host: args.host,
                port: args.port,
                protocol: args.protocol,
                clients: args.clients,
                messages_per_client: args.messages,
                payload_size: args.payload_size,
                qos: args.qos,
                topic_prefix: args.topic_prefix,
                username: args.username,
                password: args.password,
                tls: args.tls.into(),
            })
            .await?;
            println!("Benchmark complete:");
            println!("  Messages : {}", report.total_messages);
            println!("  Bytes    : {} B", report.total_bytes);
            println!("  Elapsed  : {:.3}s", report.elapsed.as_secs_f64());
            println!(
                "  Rate     : {:.1} msg/s ({:.2} MiB/s)",
                report.msgs_per_sec, report.mib_per_sec
            );
            if let (Some(avg), Some(p95)) = (report.avg_latency_ms, report.p95_latency_ms) {
                println!("  Latency  : avg {avg:.2} ms | p95 {p95:.2} ms");
            }
            Ok(())
        }
        Some(Command::InitConfig(args)) => {
            let template = default_config_template();
            if let Some(path) = args.output {
                std::fs::write(&path, template)?;
                println!("Wrote starter configuration to {}", path.display());
            } else {
                print!("{template}");
            }
            Ok(())
        }
    }
}

async fn run_serve(args: ServeArgs) -> Result<()> {
    if !args.tui {
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .compact()
            .init();
    }

    let mut config = match &args.config {
        Some(path) => FileConfig::from_file(path)?.into_broker_config()?,
        None => BrokerConfig::default(),
    };

    // CLI flags override config file settings when explicitly supplied.
    let host = args.host.unwrap_or_else(|| config.bind_addr.ip());
    let port = args.port.unwrap_or_else(|| config.bind_addr.port());
    config.bind_addr = SocketAddr::new(host, port);

    if let Some(ws_port) = args.ws_port {
        config.ws_bind_addr = Some(SocketAddr::new(host, ws_port));
    } else if let Some(ws_addr) = config.ws_bind_addr
        && args.host.is_some()
    {
        config.ws_bind_addr = Some(SocketAddr::new(host, ws_addr.port()));
    }

    if let Some(max_pkt) = args.max_packet_size {
        config.max_packet_size = max_pkt;
    }
    if let Some(queue_size) = args.client_queue_size {
        config.client_channel_capacity = queue_size;
    }
    if let Some(sys_secs) = args.sys_interval {
        config.sys_interval = if sys_secs == 0 {
            None
        } else {
            Some(Duration::from_secs(sys_secs))
        };
    }
    for (u, p) in args.users {
        config.users.insert(u, p);
    }
    if let (Some(cert), Some(key)) = (&args.tls_cert, &args.tls_key) {
        config.tls = Some(TlsConfig::from_pem_files(cert, key)?);
    }

    let broker = Broker::bind(config).await?;
    let local_addr = broker.local_addr();
    let ws_addr = broker.ws_local_addr();
    let is_tls = broker.is_tls();
    let event_bus = broker.event_bus();

    let recorder_handle = match args.record {
        Some(path) => Some(spawn_recorder(&event_bus, path)?),
        None => None,
    };

    if args.tui {
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let broker_task = tokio::spawn(async move {
            let _ = broker
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        let tui_res = run_tui(local_addr, ws_addr, is_tls, event_bus).await;
        let _ = shutdown_tx.send(());
        let _ = broker_task.await;
        if let Some(h) = recorder_handle {
            h.abort();
        }
        return tui_res;
    }

    let logger_handle = spawn_traffic_logger(&event_bus);
    broker
        .run(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("received Ctrl-C, shutting down broker");
        })
        .await?;

    logger_handle.abort();
    if let Some(h) = recorder_handle {
        h.abort();
    }
    Ok(())
}
