use crate::acl::Acl;
use crate::config::DEFAULT_SYS_INTERVAL_SECS;
use crate::connection::{ConnectionConfig, handle_connection};
use crate::events::{BrokerEvent, EventBus};
use crate::router::{Router, RouterCommand, RouterConfig};
use crate::tls::TlsConfig;
use crate::ws::accept_mqtt_websocket;
use mqtt_codec::{CodecConfig, DEFAULT_MAX_PACKET_SIZE};
use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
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
    /// Optional WebSocket bind address (e.g. `127.0.0.1:8083`). `None` disables WebSocket.
    pub ws_bind_addr: Option<SocketAddr>,
    pub max_packet_size: usize,
    pub client_channel_capacity: usize,
    pub connect_timeout: Duration,
    /// Optional username -> password credentials; empty disables authentication.
    pub users: HashMap<String, String>,
    /// Optional topic-level ACL rules; empty permits all topics.
    pub acl: Acl,
    /// Optional TLS configuration for MQTTS / WSS listening.
    pub tls: Option<TlsConfig>,
    /// Optional `$SYS/broker/*` publish interval (`None` disables `$SYS`).
    pub sys_interval: Option<Duration>,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            bind_addr: DEFAULT_BIND_ADDR,
            ws_bind_addr: None,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            client_channel_capacity: DEFAULT_CLIENT_CHANNEL_CAPACITY,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            users: HashMap::new(),
            acl: Acl::default(),
            tls: None,
            sys_interval: Some(Duration::from_secs(DEFAULT_SYS_INTERVAL_SECS)),
        }
    }
}

/// Lightweight MQTT 3.1.1 & 5.0 broker backed by a single Router Actor and per-connection tasks.
pub struct Broker {
    listener: TcpListener,
    local_addr: SocketAddr,
    ws_listener: Option<TcpListener>,
    ws_local_addr: Option<SocketAddr>,
    config: BrokerConfig,
    tls_acceptor: Option<TlsAcceptor>,
    event_bus: EventBus,
}

impl Broker {
    /// Binds the TCP listener (and optional WebSocket & TLS listeners).
    pub async fn bind(config: BrokerConfig) -> anyhow::Result<Self> {
        let tls_acceptor = match &config.tls {
            Some(tls_cfg) => Some(tls_cfg.build_acceptor()?),
            None => None,
        };
        let listener = TcpListener::bind(config.bind_addr).await?;
        let local_addr = listener.local_addr()?;

        let (ws_listener, ws_local_addr) = match config.ws_bind_addr {
            Some(ws_addr) => {
                let l = TcpListener::bind(ws_addr).await?;
                let bound = l.local_addr()?;
                (Some(l), Some(bound))
            }
            None => (None, None),
        };

        let event_bus = EventBus::default();
        Ok(Self {
            listener,
            local_addr,
            ws_listener,
            ws_local_addr,
            config,
            tls_acceptor,
            event_bus,
        })
    }

    /// Returns the actual bound TCP socket address (useful when binding to port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the actual bound WebSocket socket address if enabled.
    #[must_use]
    pub const fn ws_local_addr(&self) -> Option<SocketAddr> {
        self.ws_local_addr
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

    /// Runs the accept loop(s) until `shutdown` resolves, then gracefully stops tasks.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> std::io::Result<()> {
        let router_cfg = RouterConfig {
            max_packet_size: self.config.max_packet_size,
            acl: self.config.acl,
            sys_interval: self.config.sys_interval,
        };
        let (router, router_handle) = Router::spawn(self.event_bus.clone(), router_cfg);
        let conn_config = ConnectionConfig {
            codec: CodecConfig::with_max_packet_size(self.config.max_packet_size),
            channel_capacity: self.config.client_channel_capacity,
            connect_timeout: self.config.connect_timeout,
            users: Arc::new(self.config.users),
        };

        self.event_bus.emit(BrokerEvent::BrokerStarted {
            addr: self.local_addr,
            ws_addr: self.ws_local_addr,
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
                ws_accept = async {
                    if let Some(ws_listener) = &self.ws_listener {
                        ws_listener.accept().await
                    } else {
                        std::future::pending().await
                    }
                } => {
                    match ws_accept {
                        Ok((stream, peer_addr)) => {
                            let _ = stream.set_nodelay(true);
                            let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                            let router_clone = router.clone();
                            let cfg_clone = conn_config.clone();
                            let tls_clone = self.tls_acceptor.clone();
                            connections.spawn(async move {
                                if let Some(acceptor) = tls_clone {
                                    match acceptor.accept(stream).await {
                                        Ok(tls_stream) => match accept_mqtt_websocket(tls_stream).await {
                                            Ok(ws_stream) => {
                                                handle_connection(
                                                    conn_id,
                                                    ws_stream,
                                                    peer_addr,
                                                    router_clone,
                                                    cfg_clone,
                                                )
                                                .await;
                                            }
                                            Err(err) => {
                                                warn!(peer = %peer_addr, error = %err, "WSS handshake failed");
                                            }
                                        },
                                        Err(err) => {
                                            warn!(peer = %peer_addr, error = %err, "TLS handshake failed on WS port");
                                        }
                                    }
                                } else {
                                    match accept_mqtt_websocket(stream).await {
                                        Ok(ws_stream) => {
                                            handle_connection(
                                                conn_id,
                                                ws_stream,
                                                peer_addr,
                                                router_clone,
                                                cfg_clone,
                                            )
                                            .await;
                                        }
                                        Err(err) => {
                                            warn!(peer = %peer_addr, error = %err, "WebSocket handshake failed");
                                        }
                                    }
                                }
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "failed to accept WebSocket connection");
                        }
                    }
                }
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
            }
        }

        // Notify online MQTT 5.0 clients with DISCONNECT(ServerShuttingDown) and drain briefly.
        let (done_tx, done_rx) = oneshot::channel();
        if router
            .send(RouterCommand::Shutdown { done: done_tx })
            .await
            .is_ok()
        {
            let _ = tokio::time::timeout(Duration::from_millis(500), done_rx).await;
        }

        let _ = tokio::time::timeout(Duration::from_millis(500), async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        connections.abort_all();
        while connections.join_next().await.is_some() {}
        drop(router);
        let _ = router_handle.await;
        Ok(())
    }
}
