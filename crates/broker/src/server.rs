use crate::connection::{ConnectionConfig, handle_connection};
use crate::events::{BrokerEvent, EventBus};
use crate::router::Router;
use mqtt_codec::{CodecConfig, DEFAULT_MAX_PACKET_SIZE};
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tracing::warn;

/// Default broker bind address (`127.0.0.1:1883`).
pub const DEFAULT_BIND_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1883);

/// Default bounded per-connection outbound packet queue capacity.
pub const DEFAULT_CLIENT_CHANNEL_CAPACITY: usize = 256;

/// Default timeout waiting for the initial CONNECT packet.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Configuration for the MQTT broker.
#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub bind_addr: SocketAddr,
    pub max_packet_size: usize,
    pub client_channel_capacity: usize,
    pub connect_timeout: Duration,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            bind_addr: DEFAULT_BIND_ADDR,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            client_channel_capacity: DEFAULT_CLIENT_CHANNEL_CAPACITY,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
        }
    }
}

/// Lightweight MQTT 3.1.1 broker backed by a single Router Actor and per-connection tasks.
pub struct Broker {
    listener: TcpListener,
    local_addr: SocketAddr,
    config: BrokerConfig,
    event_bus: EventBus,
}

impl Broker {
    /// Binds the TCP listener according to `config`.
    pub async fn bind(config: BrokerConfig) -> std::io::Result<Self> {
        let listener = TcpListener::bind(config.bind_addr).await?;
        let local_addr = listener.local_addr()?;
        let event_bus = EventBus::default();
        Ok(Self {
            listener,
            local_addr,
            config,
            event_bus,
        })
    }

    /// Returns the actual bound socket address (useful when binding to port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns a clonable handle to the broker's `EventBus`.
    #[must_use]
    pub fn event_bus(&self) -> EventBus {
        self.event_bus.clone()
    }

    /// Runs the accept loop until `shutdown` resolves, then gracefully stops tasks.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> std::io::Result<()> {
        let (router, router_handle) = Router::spawn(self.event_bus.clone());
        let conn_config = ConnectionConfig {
            codec: CodecConfig::with_max_packet_size(self.config.max_packet_size),
            channel_capacity: self.config.client_channel_capacity,
            connect_timeout: self.config.connect_timeout,
        };

        self.event_bus.emit(BrokerEvent::BrokerStarted {
            addr: self.local_addr,
        });

        let next_conn_id = AtomicU64::new(1);
        let mut connections = JoinSet::new();
        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                () = &mut shutdown => {
                    break;
                }
                accept_res = self.listener.accept() => {
                    match accept_res {
                        Ok((stream, peer_addr)) => {
                            let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                            let router_clone = router.clone();
                            connections.spawn(async move {
                                handle_connection(
                                    conn_id,
                                    stream,
                                    peer_addr,
                                    router_clone,
                                    conn_config,
                                )
                                .await;
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "failed to accept TCP connection");
                        }
                    }
                }
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
            }
        }

        connections.abort_all();
        while connections.join_next().await.is_some() {}
        drop(router);
        let _ = router_handle.await;
        Ok(())
    }
}
