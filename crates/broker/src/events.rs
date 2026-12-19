use mqtt_codec::QoS;
use std::fmt;
use std::net::SocketAddr;
use tokio::sync::broadcast;
use tracing::{info, warn};

const DEFAULT_EVENT_BUS_CAPACITY: usize = 1024;

/// Reason a client session ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisconnectReason {
    Graceful,
    DuplicateClientId,
    KeepAliveTimeout,
    SlowConsumer,
    ProtocolError(String),
    IoError(String),
}

impl fmt::Display for DisconnectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Graceful => write!(f, "graceful"),
            Self::DuplicateClientId => write!(f, "taken over by duplicate client_id"),
            Self::KeepAliveTimeout => write!(f, "keep-alive timeout"),
            Self::SlowConsumer => write!(f, "slow consumer queue full"),
            Self::ProtocolError(msg) => write!(f, "protocol error: {msg}"),
            Self::IoError(msg) => write!(f, "io error: {msg}"),
        }
    }
}

/// Observable broker lifecycle and traffic events.
///
/// Decouples the core Router from console logging (Phase 1) and the TUI (Phase 3).
#[derive(Debug, Clone)]
pub enum BrokerEvent {
    BrokerStarted {
        addr: SocketAddr,
    },
    ClientConnected {
        client_id: String,
        peer_addr: SocketAddr,
        clean_session: bool,
        keep_alive: u16,
    },
    ClientDisconnected {
        client_id: String,
        peer_addr: SocketAddr,
        reason: DisconnectReason,
    },
    ClientSubscribed {
        client_id: String,
        filters: Vec<(String, QoS)>,
    },
    ClientUnsubscribed {
        client_id: String,
        filters: Vec<String>,
    },
    MessagePublished {
        client_id: String,
        topic: String,
        qos: QoS,
        retain: bool,
        payload_len: usize,
        matched_subscribers: usize,
    },
    WillTriggered {
        client_id: String,
        topic: String,
        qos: QoS,
        retain: bool,
        payload_len: usize,
    },
}

/// Lightweight non-blocking broadcast bus for broker events.
#[derive(Debug, Clone)]
pub struct EventBus {
    tx: broadcast::Sender<BrokerEvent>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(DEFAULT_EVENT_BUS_CAPACITY)
    }
}

impl EventBus {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self { tx }
    }

    /// Emits an event without blocking the caller.
    pub fn emit(&self, event: BrokerEvent) {
        let _ = self.tx.send(event);
    }

    /// Subscribes to future broker events.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<BrokerEvent> {
        self.tx.subscribe()
    }
}

/// Spawns a background task that renders real-time structured traffic logs from `EventBus`.
pub fn spawn_traffic_logger(event_bus: &EventBus) -> tokio::task::JoinHandle<()> {
    let mut rx = event_bus.subscribe();
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(event) => log_event(&event),
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    warn!(skipped, "traffic logger lagged behind event bus");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

fn log_event(event: &BrokerEvent) {
    match event {
        BrokerEvent::BrokerStarted { addr } => {
            info!(%addr, "MQTT 3.1.1 broker listening");
        }
        BrokerEvent::ClientConnected {
            client_id,
            peer_addr,
            clean_session,
            keep_alive,
        } => {
            info!(
                event = "CONNECT",
                client_id,
                peer = %peer_addr,
                clean_session,
                keep_alive_s = keep_alive,
                "client connected"
            );
        }
        BrokerEvent::ClientDisconnected {
            client_id,
            peer_addr,
            reason,
        } => {
            info!(
                event = "DISCONNECT",
                client_id,
                peer = %peer_addr,
                reason = %reason,
                "client disconnected"
            );
        }
        BrokerEvent::ClientSubscribed { client_id, filters } => {
            let formatted: Vec<String> = filters
                .iter()
                .map(|(f, q)| format!("{f}(qos={})", q.as_u8()))
                .collect();
            info!(
                event = "SUBSCRIBE",
                client_id,
                filters = %formatted.join(", "),
                "client subscribed"
            );
        }
        BrokerEvent::ClientUnsubscribed { client_id, filters } => {
            info!(
                event = "UNSUBSCRIBE",
                client_id,
                filters = %filters.join(", "),
                "client unsubscribed"
            );
        }
        BrokerEvent::MessagePublished {
            client_id,
            topic,
            qos,
            retain,
            payload_len,
            matched_subscribers,
        } => {
            info!(
                event = "PUBLISH",
                client_id,
                topic,
                qos = qos.as_u8(),
                retain,
                bytes = payload_len,
                matched = matched_subscribers,
                "message routed"
            );
        }
        BrokerEvent::WillTriggered {
            client_id,
            topic,
            qos,
            retain,
            payload_len,
        } => {
            info!(
                event = "WILL",
                client_id,
                topic,
                qos = qos.as_u8(),
                retain,
                bytes = payload_len,
                "last will triggered"
            );
        }
    }
}
