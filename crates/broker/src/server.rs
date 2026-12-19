use crate::connection::{ConnectionConfig, handle_connection};
use crate::events::{BrokerEvent, EventBus};
use crate::router::Router;
use crate::tls::TlsConfig;
use mqtt_codec::{CodecConfig, DEFAULT_MAX_PACKET_SIZE};
use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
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
    /// Optional username -> password credentials; empty disables authentication.
    pub users: HashMap<String, String>,
    /// Optional TLS configuration for MQTTS listening.
    pub tls: Option<TlsConfig>,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            bind_addr: DEFAULT_BIND_ADDR,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            client_channel_capacity: DEFAULT_CLIENT_CHANNEL_CAPACITY,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            users: HashMap::new(),
            tls: None,
        }
    }
}

/// Lightweight MQTT 3.1.1 & 5.0 broker backed by a single Router Actor and per-connection tasks.
pub struct Broker {
    listener: TcpListener,
    local_addr: SocketAddr,
    config: BrokerConfig,
    tls_acceptor: Option<TlsAcceptor>,
    event_bus: EventBus,
}

impl Broker {
    /// Binds the TCP listener (and builds the TLS acceptor if configured).
    pub async fn bind(config: BrokerConfig) -> anyhow::Result<Self> {
        let tls_acceptor = match &config.tls {
            Some(tls_cfg) => Some(tls_cfg.build_acceptor()?),
            None => None,
        };
        let listener = TcpListener::bind(config.bind_addr).await?;
        let local_addr = listener.local_addr()?;
        let event_bus = EventBus::default();
        Ok(Self {
            listener,
            local_addr,
            config,
            tls_acceptor,
            event_bus,
        })
    }

    /// Returns the actual bound socket address (useful when binding to port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns true if TLS is enabled on this broker.
    #[must_use]
    pub fn is_tls(&self) -> bool {
        self.tls_acceptor.is_some()
    }

    /// Returns a clonable handle to the broker's `EventBus`.
    #[must_use]
    pub fn event_bus(&self) -> EventBus {
        self.event_bus.clone()
    }

    /// Runs the accept loop until `shutdown` resolves, then gracefully stops tasks.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> std::io::Result<()> {
        let (router, router_handle) =
            Router::spawn(self.event_bus.clone(), self.config.max_packet_size);
        let conn_config = ConnectionConfig {
            codec: CodecConfig::with_max_packet_size(self.config.max_packet_size),
            channel_capacity: self.config.client_channel_capacity,
            connect_timeout: self.config.connect_timeout,
            users: Arc::new(self.config.users),
        };

        self.event_bus.emit(BrokerEvent::BrokerStarted {
            addr: self.local_addr,
            tls: self.tls_acceptor.is_some(),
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
                            let _ = stream.set_nodelay(true);
                            let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                            let router_clone = router.clone();
                            let cfg_clone = conn_config.clone();
                            let tls_clone = self.tls_acceptor.clone();
                            connections.spawn(async move {
                                if let Some(acceptor) = tls_clone {
                                    match acceptor.accept(stream).await {
                                        Ok(tls_stream) => {
                                            handle_connection(
                                                conn_id,
                                                tls_stream,
                                                peer_addr,
                                                router_clone,
                                                cfg_clone,
                                            )
                                            .await;
                                        }
                                        Err(err) => {
                                            warn!(peer = %peer_addr, error = %err, "TLS handshake failed");
                                        }
                                    }
                                } else {
                                    handle_connection(
                                        conn_id,
                                        stream,
                                        peer_addr,
                                        router_clone,
                                        cfg_clone,
                                    )
                                    .await;
                                }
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
