use crate::acl::Acl;
use crate::events::{BrokerEvent, DisconnectReason, EventBus};
use crate::trie::{MatchedSub, SubscriptionEntry, TopicTrie};
use bytes::{Bytes, BytesMut};
use mqtt_codec::{
    CodecConfig, ConnAckPacket, LastWill, Packet, Properties, ProtocolVersion, PubAckPacket,
    PubCompPacket, PubRecPacket, PubRelPacket, PublishPacket, QoS, ReasonCode, RetainHandling,
    SubAckCode, SubAckPacket, SubscribePacket, UnsubAckPacket, UnsubscribePacket, encode_packet_v,
    parse_shared_filter, topic_matches,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const DEFAULT_ROUTER_QUEUE_CAPACITY: usize = 4096;
const MAX_OFFLINE_QUEUE_PER_CLIENT: usize = 512;
pub const DEFAULT_TOPIC_ALIAS_MAXIMUM: u16 = 64;
pub const DEFAULT_SERVER_RECEIVE_MAXIMUM: u16 = 256;

/// Error returned when the Router Actor has shut down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouterClosed;

/// Configuration passed to the single Router Actor.
#[derive(Debug, Clone)]
pub struct RouterConfig {
    pub max_packet_size: usize,
    pub acl: Acl,
    /// Optional `$SYS/broker/*` periodic publish interval. `None` disables `$SYS`.
    pub sys_interval: Option<Duration>,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            max_packet_size: mqtt_codec::DEFAULT_MAX_PACKET_SIZE,
            acl: Acl::default(),
            sys_interval: Some(Duration::from_secs(10)),
        }
    }
}

/// Shared message payload & metadata stored for retained or queued deliveries.
#[derive(Debug, Clone)]
struct StoredMessage {
    topic: String,
    payload: Bytes,
    qos: QoS,
    retain: bool,
    properties: Properties,
    expires_at: Option<Instant>,
}

impl StoredMessage {
    fn from_publish(packet: &PublishPacket, now: Instant) -> Self {
        let expires_at = packet
            .properties
            .message_expiry_interval
            .map(|secs| now + Duration::from_secs(u64::from(secs)));
        let mut properties = packet.properties.clone();
        // Topic Alias is strictly connection-local and must never be forwarded as-is.
        properties.topic_alias = None;
        properties.subscription_identifiers.clear();
        Self {
            topic: packet.topic.clone(),
            payload: packet.payload.clone(),
            qos: packet.qos,
            retain: packet.retain,
            properties,
            expires_at,
        }
    }

    fn from_will(will: &LastWill, now: Instant) -> Self {
        let expires_at = will
            .properties
            .message_expiry_interval
            .map(|secs| now + Duration::from_secs(u64::from(secs)));
        let mut properties = will.properties.clone();
        properties.will_delay_interval = None;
        properties.topic_alias = None;
        Self {
            topic: will.topic.clone(),
            payload: will.message.clone(),
            qos: will.qos,
            retain: will.retain,
            properties,
            expires_at,
        }
    }

    fn sys_metric(topic: &str, value: String) -> Self {
        Self {
            topic: topic.to_owned(),
            payload: Bytes::from(value.into_bytes()),
            qos: QoS::AtMostOnce,
            retain: true,
            properties: Properties::default(),
            expires_at: None,
        }
    }

    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at.is_some_and(|exp| now >= exp)
    }

    fn build_delivery_properties(
        &self,
        target_version: ProtocolVersion,
        subscription_ids: &[u32],
        now: Instant,
    ) -> Option<Properties> {
        if self.is_expired(now) {
            return None;
        }
        if target_version == ProtocolVersion::V311 {
            return Some(Properties::default());
        }
        let mut props = self.properties.clone();
        if let Some(exp) = self.expires_at {
            let remaining = exp.saturating_duration_since(now).as_secs();
            props.message_expiry_interval = Some(remaining.min(u64::from(u32::MAX)) as u32);
        }
        props.subscription_identifiers = subscription_ids.to_vec();
        Some(props)
    }
}

#[derive(Debug, Clone)]
struct QueuedDelivery {
    msg: StoredMessage,
    qos: QoS,
    retain: bool,
    subscription_ids: Vec<u32>,
}

struct PendingWill {
    will: LastWill,
    fire_at: Instant,
}

struct ActiveConnection {
    conn_id: u64,
    peer_addr: SocketAddr,
    protocol_version: ProtocolVersion,
    username: Option<String>,
    receive_maximum: u16,
    max_packet_size: Option<u32>,
    tx: mpsc::Sender<Packet>,
    kick_tx: Option<oneshot::Sender<Option<ReasonCode>>>,
    last_will: Option<LastWill>,
}

impl ActiveConnection {
    fn kick(&mut self, reason: Option<ReasonCode>) {
        if let Some(kick_tx) = self.kick_tx.take() {
            let _ = kick_tx.send(reason);
        }
    }
}

struct ClientSession {
    active: Option<ActiveConnection>,
    /// Session expiry interval in seconds:
    /// - 0 = discard immediately on disconnect
    /// - u32::MAX = never expire (also used for MQTT 3.1.1 clean_session=0)
    session_expiry_interval: u32,
    /// Set when offline with finite non-zero `session_expiry_interval`.
    expires_at: Option<Instant>,
    /// Delayed MQTT 5.0 Last Will pending publication.
    pending_will: Option<PendingWill>,
    subscriptions: HashMap<String, SubscriptionEntry>,
    next_packet_id: u16,
    /// Inbound QoS 2 packet IDs awaiting PUBREL (for Exactly-Once deduplication).
    inbound_qos2_pids: HashSet<u16>,
    /// Outbound QoS 1 in-flight messages awaiting PUBACK.
    outbound_qos1_inflight: HashMap<u16, QueuedDelivery>,
    /// Outbound QoS 2 in-flight messages awaiting PUBREC.
    outbound_qos2_await_pubrec: HashMap<u16, QueuedDelivery>,
    /// Outbound QoS 2 packet IDs where PUBREL was sent and PUBCOMP is awaited.
    outbound_qos2_await_pubcomp: HashSet<u16>,
    /// Bounded queue of QoS 1/2 messages accumulated while offline or flow-controlled.
    pending_queue: VecDeque<QueuedDelivery>,
}

impl ClientSession {
    fn new(session_expiry_interval: u32) -> Self {
        Self {
            active: None,
            session_expiry_interval,
            expires_at: None,
            pending_will: None,
            subscriptions: HashMap::new(),
            next_packet_id: 1,
            inbound_qos2_pids: HashSet::new(),
            outbound_qos1_inflight: HashMap::new(),
            outbound_qos2_await_pubrec: HashMap::new(),
            outbound_qos2_await_pubcomp: HashSet::new(),
            pending_queue: VecDeque::new(),
        }
    }

    fn is_online(&self) -> bool {
        self.active.is_some()
    }

    fn is_current(&self, conn_id: u64) -> bool {
        self.active.as_ref().is_some_and(|c| c.conn_id == conn_id)
    }

    fn outbound_inflight_count(&self) -> usize {
        self.outbound_qos1_inflight.len()
            + self.outbound_qos2_await_pubrec.len()
            + self.outbound_qos2_await_pubcomp.len()
    }

    fn is_pid_in_use(&self, pid: u16) -> bool {
        self.outbound_qos1_inflight.contains_key(&pid)
            || self.outbound_qos2_await_pubrec.contains_key(&pid)
            || self.outbound_qos2_await_pubcomp.contains(&pid)
    }

    fn allocate_packet_id(&mut self) -> u16 {
        for _ in 0..u16::MAX {
            let id = self.next_packet_id;
            self.next_packet_id = if id == u16::MAX { 1 } else { id + 1 };
            if id != 0 && !self.is_pid_in_use(id) {
                return id;
            }
        }
        1
    }

    fn enqueue_pending(&mut self, item: QueuedDelivery) {
        if self.pending_queue.len() >= MAX_OFFLINE_QUEUE_PER_CLIENT {
            self.pending_queue.pop_front();
        }
        self.pending_queue.push_back(item);
    }
}

struct BrokerStats {
    started_at: Instant,
    messages_received: u64,
    messages_sent: u64,
    bytes_received: u64,
    bytes_sent: u64,
}

impl BrokerStats {
    fn new() -> Self {
        Self {
            started_at: Instant::now(),
            messages_received: 0,
            messages_sent: 0,
            bytes_received: 0,
            bytes_sent: 0,
        }
    }
}

/// Commands processed exclusively by the single Router Actor.
pub enum RouterCommand {
    Connect {
        conn_id: u64,
        client_id: String,
        assigned_client_id: bool,
        username: Option<String>,
        peer_addr: SocketAddr,
        protocol_version: ProtocolVersion,
        clean_session: bool,
        keep_alive: u16,
        session_expiry_interval: u32,
        receive_maximum: u16,
        client_max_packet_size: Option<u32>,
        last_will: Option<LastWill>,
        tx: mpsc::Sender<Packet>,
        kick_tx: oneshot::Sender<Option<ReasonCode>>,
        reply: oneshot::Sender<ConnAckPacket>,
    },
    /// Sent by connection task after CONNACK has been written so queued session packets follow it.
    ConnectionReady { conn_id: u64, client_id: String },
    Publish {
        conn_id: u64,
        client_id: String,
        packet: PublishPacket,
    },
    PubAck {
        conn_id: u64,
        client_id: String,
        packet_id: u16,
    },
    PubRec {
        conn_id: u64,
        client_id: String,
        packet_id: u16,
    },
    PubRel {
        conn_id: u64,
        client_id: String,
        packet_id: u16,
    },
    PubComp {
        conn_id: u64,
        client_id: String,
        packet_id: u16,
    },
    Subscribe {
        conn_id: u64,
        client_id: String,
        packet: SubscribePacket,
    },
    Unsubscribe {
        conn_id: u64,
        client_id: String,
        packet: UnsubscribePacket,
    },
    Disconnect {
        conn_id: u64,
        client_id: String,
        graceful: bool,
        trigger_will: bool,
        session_expiry_override: Option<u32>,
        reason: DisconnectReason,
    },
    /// Gracefully notifies all online MQTT 5.0 clients with `ServerShuttingDown` (`0x8B`).
    Shutdown { done: oneshot::Sender<()> },
}

/// Clonable handle used by connection tasks to talk to the Router Actor.
#[derive(Debug, Clone)]
pub struct RouterHandle {
    tx: mpsc::Sender<RouterCommand>,
}

impl RouterHandle {
    pub async fn send(&self, cmd: RouterCommand) -> Result<(), RouterClosed> {
        self.tx.send(cmd).await.map_err(|_| RouterClosed)
    }
}

/// Single-threaded (actor) MQTT message router owning the `TopicTrie`,
/// retained message store, persistent sessions, ACL, `$SYS` metrics, and shared RR state.
pub struct Router {
    rx: mpsc::Receiver<RouterCommand>,
    trie: TopicTrie,
    retained: HashMap<String, StoredMessage>,
    sessions: HashMap<String, ClientSession>,
    shared_rr: HashMap<String, usize>,
    config: RouterConfig,
    stats: BrokerStats,
    event_bus: EventBus,
}

impl Router {
    #[must_use]
    pub fn spawn(
        event_bus: EventBus,
        config: RouterConfig,
    ) -> (RouterHandle, tokio::task::JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(DEFAULT_ROUTER_QUEUE_CAPACITY);
        let router = Self {
            rx,
            trie: TopicTrie::new(),
            retained: HashMap::new(),
            sessions: HashMap::new(),
            shared_rr: HashMap::new(),
            config,
            stats: BrokerStats::new(),
            event_bus,
        };
        let join = tokio::spawn(router.run());
        (RouterHandle { tx }, join)
    }

    async fn run(mut self) {
        let mut sweep = tokio::time::interval(Duration::from_millis(250));
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut sys_timer = self.config.sys_interval.map(|dur| {
            let mut iv = tokio::time::interval(dur);
            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            iv
        });

        // Seed initial retained `$SYS/broker/*` metrics immediately if enabled.
        if sys_timer.is_some() {
            self.publish_sys_metrics();
            if let Some(iv) = sys_timer.as_mut() {
                iv.tick().await; // consume immediate tick
            }
        }

        loop {
            tokio::select! {
                maybe_cmd = self.rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        break;
                    };
                    if self.handle_command(cmd) {
                        break;
                    }
                }
                _ = sweep.tick() => {
                    self.sweep_expired();
                }
                _ = async {
                    if let Some(iv) = sys_timer.as_mut() {
                        iv.tick().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    self.publish_sys_metrics();
                }
            }
        }
    }

    /// Returns `true` when the router should terminate its event loop.
    fn handle_command(&mut self, cmd: RouterCommand) -> bool {
        match cmd {
            RouterCommand::Connect {
                conn_id,
                client_id,
                assigned_client_id,
                username,
                peer_addr,
                protocol_version,
                clean_session,
                keep_alive,
                session_expiry_interval,
                receive_maximum,
                client_max_packet_size,
                last_will,
                tx,
                kick_tx,
                reply,
            } => self.handle_connect(
                conn_id,
                client_id,
                assigned_client_id,
                username,
                peer_addr,
                protocol_version,
                clean_session,
                keep_alive,
                session_expiry_interval,
                receive_maximum,
                client_max_packet_size,
                last_will,
                tx,
                kick_tx,
                reply,
            ),
            RouterCommand::ConnectionReady { conn_id, client_id } => {
                self.handle_connection_ready(conn_id, &client_id);
            }
            RouterCommand::Publish {
                conn_id,
                client_id,
                packet,
            } => self.handle_publish(conn_id, &client_id, packet),
            RouterCommand::PubAck {
                conn_id,
                client_id,
                packet_id,
            } => self.handle_puback(conn_id, &client_id, packet_id),
            RouterCommand::PubRec {
                conn_id,
                client_id,
                packet_id,
            } => self.handle_pubrec(conn_id, &client_id, packet_id),
            RouterCommand::PubRel {
                conn_id,
                client_id,
                packet_id,
            } => self.handle_pubrel(conn_id, &client_id, packet_id),
            RouterCommand::PubComp {
                conn_id,
                client_id,
                packet_id,
            } => self.handle_pubcomp(conn_id, &client_id, packet_id),
            RouterCommand::Subscribe {
                conn_id,
                client_id,
                packet,
            } => self.handle_subscribe(conn_id, &client_id, packet),
            RouterCommand::Unsubscribe {
                conn_id,
                client_id,
                packet,
            } => self.handle_unsubscribe(conn_id, &client_id, packet),
            RouterCommand::Disconnect {
                conn_id,
                client_id,
                graceful,
                trigger_will,
                session_expiry_override,
                reason,
            } => self.handle_disconnect(
                conn_id,
                &client_id,
                graceful,
                trigger_will,
                session_expiry_override,
                reason,
            ),
            RouterCommand::Shutdown { done } => {
                self.handle_shutdown();
                let _ = done.send(());
                return true;
            }
        }
        false
    }

    fn handle_shutdown(&mut self) {
        let client_ids: Vec<String> = self.sessions.keys().cloned().collect();
        for client_id in client_ids {
            if let Some(session) = self.sessions.get_mut(&client_id)
                && let Some(mut active) = session.active.take()
            {
                active.kick(Some(ReasonCode::ServerShuttingDown));
                self.event_bus.emit(BrokerEvent::ClientDisconnected {
                    client_id: client_id.clone(),
                    peer_addr: active.peer_addr,
                    reason: DisconnectReason::ServerShuttingDown,
                    session_persisted: false,
                });
            }
        }
    }

    fn publish_sys_metrics(&mut self) {
        let now = Instant::now();
        let online_clients = self.sessions.values().filter(|s| s.is_online()).count();
        let total_sessions = self.sessions.len();
        let total_subs: usize = self.sessions.values().map(|s| s.subscriptions.len()).sum();
        let retained_count = self
            .retained
            .values()
            .filter(|m| !m.topic.starts_with("$SYS/") && !m.is_expired(now))
            .count();

        let metrics = [
            (
                "$SYS/broker/version",
                format!("mqtt-in-rust {}", env!("CARGO_PKG_VERSION")),
            ),
            (
                "$SYS/broker/uptime",
                format!("{} seconds", self.stats.started_at.elapsed().as_secs()),
            ),
            ("$SYS/broker/clients/connected", online_clients.to_string()),
            ("$SYS/broker/clients/total", total_sessions.to_string()),
            ("$SYS/broker/subscriptions/count", total_subs.to_string()),
            (
                "$SYS/broker/messages/received",
                self.stats.messages_received.to_string(),
            ),
            (
                "$SYS/broker/messages/sent",
                self.stats.messages_sent.to_string(),
            ),
            (
                "$SYS/broker/messages/retained/count",
                retained_count.to_string(),
            ),
            (
                "$SYS/broker/bytes/received",
                self.stats.bytes_received.to_string(),
            ),
            ("$SYS/broker/bytes/sent", self.stats.bytes_sent.to_string()),
        ];

        for (topic, value) in metrics {
            let stored = StoredMessage::sys_metric(topic, value);
            self.store_retained_if_needed(&stored);
            let _ = self.route_message_internal(None, &stored, now, true);
        }
    }

    fn sweep_expired(&mut self) {
        let now = Instant::now();

        // 1. Purge expired retained messages.
        self.retained.retain(|_, msg| !msg.is_expired(now));

        // 2. Fire due delayed Last Wills (MQTT 5.0 Will Delay Interval).
        let mut due_wills: Vec<(String, LastWill)> = Vec::new();
        for (client_id, session) in &mut self.sessions {
            if !session.is_online()
                && session
                    .pending_will
                    .as_ref()
                    .is_some_and(|pw| now >= pw.fire_at)
                && let Some(pw) = session.pending_will.take()
            {
                due_wills.push((client_id.clone(), pw.will));
            }
        }
        for (client_id, will) in due_wills {
            self.publish_will(&client_id, will);
        }

        // 3. Purge expired offline persistent sessions (and fire any remaining pending will).
        let expired_ids: Vec<String> = self
            .sessions
            .iter()
            .filter_map(|(id, s)| {
                if !s.is_online() && s.expires_at.is_some_and(|exp| now >= exp) {
                    Some(id.clone())
                } else {
                    None
                }
            })
            .collect();

        for client_id in expired_ids {
            if let Some(mut session) = self.sessions.remove(&client_id) {
                for filter in session.subscriptions.keys() {
                    self.trie.unsubscribe(filter, &client_id);
                }
                if let Some(pw) = session.pending_will.take() {
                    self.publish_will(&client_id, pw.will);
                }
                self.event_bus
                    .emit(BrokerEvent::SessionExpired { client_id });
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_connect(
        &mut self,
        conn_id: u64,
        client_id: String,
        assigned_client_id: bool,
        username: Option<String>,
        peer_addr: SocketAddr,
        protocol_version: ProtocolVersion,
        clean_session: bool,
        keep_alive: u16,
        session_expiry_interval: u32,
        receive_maximum: u16,
        client_max_packet_size: Option<u32>,
        last_will: Option<LastWill>,
        tx: mpsc::Sender<Packet>,
        kick_tx: oneshot::Sender<Option<ReasonCode>>,
        reply: oneshot::Sender<ConnAckPacket>,
    ) {
        let now = Instant::now();
        let mut will_to_publish: Option<LastWill> = None;

        // If an offline session is already expired, clean it up before processing CONNECT.
        if let Some(existing) = self.sessions.get(&client_id)
            && !existing.is_online()
            && existing.expires_at.is_some_and(|exp| now >= exp)
            && let Some(mut expired) = self.sessions.remove(&client_id)
        {
            for filter in expired.subscriptions.keys() {
                self.trie.unsubscribe(filter, &client_id);
            }
            if let Some(pw) = expired.pending_will.take() {
                will_to_publish = Some(pw.will);
            }
            self.event_bus.emit(BrokerEvent::SessionExpired {
                client_id: client_id.clone(),
            });
        }

        // Duplicate ClientID takeover: send v5 DISCONNECT(SessionTakenOver) to old connection.
        if let Some(existing) = self.sessions.get_mut(&client_id) {
            // Reconnecting before Will Delay elapses cancels any pending delayed will!
            existing.pending_will = None;

            if let Some(mut old_active) = existing.active.take() {
                old_active.kick(Some(ReasonCode::SessionTakenOver));
                self.event_bus.emit(BrokerEvent::ClientDisconnected {
                    client_id: client_id.clone(),
                    peer_addr: old_active.peer_addr,
                    reason: DisconnectReason::DuplicateClientId,
                    session_persisted: !clean_session,
                });
                if let Some(w) = old_active.last_will.take() {
                    will_to_publish = Some(w);
                }
            }
        }

        let session_present = if clean_session {
            if let Some(old_session) = self.sessions.remove(&client_id) {
                for filter in old_session.subscriptions.keys() {
                    self.trie.unsubscribe(filter, &client_id);
                }
            }
            false
        } else {
            self.sessions.contains_key(&client_id)
        };

        let session = self
            .sessions
            .entry(client_id.clone())
            .or_insert_with(|| ClientSession::new(session_expiry_interval));

        session.session_expiry_interval = session_expiry_interval;
        session.expires_at = None;
        session.pending_will = None;
        session.active = Some(ActiveConnection {
            conn_id,
            peer_addr,
            protocol_version,
            username,
            receive_maximum: receive_maximum.max(1),
            max_packet_size: client_max_packet_size,
            tx,
            kick_tx: Some(kick_tx),
            last_will,
        });

        let mut connack = ConnAckPacket::accepted(session_present);
        if protocol_version == ProtocolVersion::V50 {
            connack.properties = Properties {
                receive_maximum: Some(DEFAULT_SERVER_RECEIVE_MAXIMUM),
                topic_alias_maximum: Some(DEFAULT_TOPIC_ALIAS_MAXIMUM),
                maximum_packet_size: Some(self.config.max_packet_size.min(u32::MAX as usize) as u32),
                retain_available: Some(1),
                wildcard_subscription_available: Some(1),
                subscription_identifier_available: Some(1),
                shared_subscription_available: Some(1),
                assigned_client_identifier: assigned_client_id.then(|| client_id.clone()),
                ..Properties::default()
            };
        }

        self.event_bus.emit(BrokerEvent::ClientConnected {
            client_id: client_id.clone(),
            peer_addr,
            protocol_version,
            clean_session,
            session_present,
            keep_alive,
        });

        let _ = reply.send(connack);

        if let Some(will) = will_to_publish {
            self.publish_will(&client_id, will);
        }
    }

    fn handle_connection_ready(&mut self, conn_id: u64, client_id: &str) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        let now = Instant::now();

        let mut packets_to_send = Vec::new();
        {
            let Some(session) = self.sessions.get_mut(client_id) else {
                return;
            };
            let Some(active) = session.active.as_ref() else {
                return;
            };
            let version = active.protocol_version;
            let max_pkt = active.max_packet_size;

            // 1. Re-send unacknowledged QoS 1 in-flight messages (dup = true).
            let mut expired_q1 = Vec::new();
            for (&pid, item) in &session.outbound_qos1_inflight {
                if let Some(props) =
                    item.msg
                        .build_delivery_properties(version, &item.subscription_ids, now)
                {
                    let pkt = Packet::Publish(PublishPacket {
                        dup: true,
                        qos: QoS::AtLeastOnce,
                        retain: item.retain,
                        topic: item.msg.topic.clone(),
                        packet_id: Some(pid),
                        payload: item.msg.payload.clone(),
                        properties: props,
                    });
                    if fits_client_max_packet(&pkt, version, max_pkt) {
                        packets_to_send.push(pkt);
                    } else {
                        expired_q1.push(pid);
                    }
                } else {
                    expired_q1.push(pid);
                }
            }
            for pid in expired_q1 {
                session.outbound_qos1_inflight.remove(&pid);
            }

            // 2. Re-send unacknowledged QoS 2 awaiting PUBREC (dup = true).
            let mut expired_q2 = Vec::new();
            for (&pid, item) in &session.outbound_qos2_await_pubrec {
                if let Some(props) =
                    item.msg
                        .build_delivery_properties(version, &item.subscription_ids, now)
                {
                    let pkt = Packet::Publish(PublishPacket {
                        dup: true,
                        qos: QoS::ExactlyOnce,
                        retain: item.retain,
                        topic: item.msg.topic.clone(),
                        packet_id: Some(pid),
                        payload: item.msg.payload.clone(),
                        properties: props,
                    });
                    if fits_client_max_packet(&pkt, version, max_pkt) {
                        packets_to_send.push(pkt);
                    } else {
                        expired_q2.push(pid);
                    }
                } else {
                    expired_q2.push(pid);
                }
            }
            for pid in expired_q2 {
                session.outbound_qos2_await_pubrec.remove(&pid);
            }

            // 3. Re-send PUBREL for QoS 2 awaiting PUBCOMP.
            for &pid in &session.outbound_qos2_await_pubcomp {
                packets_to_send.push(Packet::PubRel(PubRelPacket::new(pid)));
            }
        }

        for pkt in packets_to_send {
            if !self.try_send_or_kick(client_id, pkt) {
                return;
            }
        }

        // 4. Drain offline / flow-controlled queue up to client's Receive Maximum.
        self.drain_pending_queue(client_id, now);
    }

    fn drain_pending_queue(&mut self, client_id: &str, now: Instant) {
        loop {
            let next_pkt = {
                let Some(session) = self.sessions.get_mut(client_id) else {
                    return;
                };
                let Some(active) = session.active.as_ref() else {
                    return;
                };
                let version = active.protocol_version;
                let max_pkt = active.max_packet_size;
                let recv_max = usize::from(active.receive_maximum);

                if session.outbound_inflight_count() >= recv_max {
                    return;
                }

                let Some(item) = session.pending_queue.pop_front() else {
                    return;
                };

                let Some(props) =
                    item.msg
                        .build_delivery_properties(version, &item.subscription_ids, now)
                else {
                    continue;
                };

                let pid = if item.qos == QoS::AtMostOnce {
                    None
                } else {
                    Some(session.allocate_packet_id())
                };

                let pkt = Packet::Publish(PublishPacket {
                    dup: false,
                    qos: item.qos,
                    retain: item.retain,
                    topic: item.msg.topic.clone(),
                    packet_id: pid,
                    payload: item.msg.payload.clone(),
                    properties: props,
                });

                if !fits_client_max_packet(&pkt, version, max_pkt) {
                    continue;
                }

                if let Some(allocated) = pid {
                    match item.qos {
                        QoS::AtLeastOnce => {
                            session.outbound_qos1_inflight.insert(allocated, item);
                        }
                        QoS::ExactlyOnce => {
                            session.outbound_qos2_await_pubrec.insert(allocated, item);
                        }
                        QoS::AtMostOnce => {}
                    }
                }

                pkt
            };

            let payload_len = match &next_pkt {
                Packet::Publish(p) => p.payload.len() as u64,
                _ => 0,
            };
            if !self.try_send_or_kick(client_id, next_pkt) {
                return;
            }
            self.stats.messages_sent += 1;
            self.stats.bytes_sent += payload_len;
        }
    }

    fn is_current_session(&self, client_id: &str, conn_id: u64) -> bool {
        self.sessions
            .get(client_id)
            .is_some_and(|session| session.is_current(conn_id))
    }

    fn handle_publish(&mut self, conn_id: u64, client_id: &str, packet: PublishPacket) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        let now = Instant::now();

        let (username, version) = match self.sessions.get(client_id).and_then(|s| s.active.as_ref())
        {
            Some(active) => (active.username.clone(), active.protocol_version),
            None => return,
        };

        // 1. Topic ACL publish authorization check.
        if !self
            .config
            .acl
            .can_publish(username.as_deref(), &packet.topic)
        {
            match (packet.qos, packet.packet_id) {
                (QoS::AtLeastOnce, Some(pid)) => {
                    let mut ack = PubAckPacket::new(pid);
                    ack.reason_code = ReasonCode::NotAuthorized;
                    self.try_send_or_kick(client_id, Packet::PubAck(ack));
                }
                (QoS::ExactlyOnce, Some(pid)) => {
                    let mut rec = PubRecPacket::new(pid);
                    rec.reason_code = ReasonCode::NotAuthorized;
                    self.try_send_or_kick(client_id, Packet::PubRec(rec));
                }
                _ => {}
            }
            return;
        }

        // 2. MQTT 5.0 Payload Format Indicator = 1 MUST be valid UTF-8 (§3.3.2.3.2).
        if version == ProtocolVersion::V50
            && packet.properties.payload_format_indicator == Some(1)
            && std::str::from_utf8(&packet.payload).is_err()
        {
            match (packet.qos, packet.packet_id) {
                (QoS::AtLeastOnce, Some(pid)) => {
                    let mut ack = PubAckPacket::new(pid);
                    ack.reason_code = ReasonCode::PayloadFormatInvalid;
                    self.try_send_or_kick(client_id, Packet::PubAck(ack));
                }
                (QoS::ExactlyOnce, Some(pid)) => {
                    let mut rec = PubRecPacket::new(pid);
                    rec.reason_code = ReasonCode::PayloadFormatInvalid;
                    self.try_send_or_kick(client_id, Packet::PubRec(rec));
                }
                _ => {
                    self.evict_active_connection(
                        client_id,
                        DisconnectReason::ProtocolError(
                            "payload_format_indicator=1 with non-UTF-8 payload".into(),
                        ),
                        Some(ReasonCode::PayloadFormatInvalid),
                    );
                }
            }
            return;
        }

        // 3. QoS 2 inbound deduplication (MQTT §4.3.3).
        if packet.qos == QoS::ExactlyOnce
            && let Some(pid) = packet.packet_id
        {
            let already_received = self
                .sessions
                .get_mut(client_id)
                .is_some_and(|s| !s.inbound_qos2_pids.insert(pid));
            if already_received {
                self.try_send_or_kick(client_id, Packet::PubRec(PubRecPacket::new(pid)));
                return;
            }
        }

        self.stats.messages_received += 1;
        self.stats.bytes_received += packet.payload.len() as u64;

        let stored = StoredMessage::from_publish(&packet, now);
        self.store_retained_if_needed(&stored);

        let matched = self.route_message_internal(Some(client_id), &stored, now, false);

        // Acknowledge publisher after routing.
        match (packet.qos, packet.packet_id) {
            (QoS::AtLeastOnce, Some(packet_id)) => {
                let mut ack = PubAckPacket::new(packet_id);
                if matched == 0 {
                    ack.reason_code = ReasonCode::NoMatchingSubscribers;
                }
                self.try_send_or_kick(client_id, Packet::PubAck(ack));
            }
            (QoS::ExactlyOnce, Some(packet_id)) => {
                let mut rec = PubRecPacket::new(packet_id);
                if matched == 0 {
                    rec.reason_code = ReasonCode::NoMatchingSubscribers;
                }
                self.try_send_or_kick(client_id, Packet::PubRec(rec));
            }
            _ => {}
        }

        self.event_bus.emit(BrokerEvent::MessagePublished {
            client_id: client_id.to_owned(),
            topic: packet.topic,
            qos: packet.qos,
            retain: packet.retain,
            payload: packet.payload,
            properties: Box::new(packet.properties),
            matched_subscribers: matched,
        });
    }

    fn handle_puback(&mut self, conn_id: u64, client_id: &str, packet_id: u16) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        if let Some(session) = self.sessions.get_mut(client_id) {
            session.outbound_qos1_inflight.remove(&packet_id);
        }
        self.drain_pending_queue(client_id, Instant::now());
    }

    fn handle_pubrec(&mut self, conn_id: u64, client_id: &str, packet_id: u16) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        let existed = if let Some(session) = self.sessions.get_mut(client_id) {
            if session
                .outbound_qos2_await_pubrec
                .remove(&packet_id)
                .is_some()
            {
                session.outbound_qos2_await_pubcomp.insert(packet_id);
                true
            } else {
                session.outbound_qos2_await_pubcomp.contains(&packet_id)
            }
        } else {
            false
        };

        let mut pubrel = PubRelPacket::new(packet_id);
        if !existed {
            pubrel.reason_code = ReasonCode::PacketIdentifierNotFound;
        }
        self.try_send_or_kick(client_id, Packet::PubRel(pubrel));
    }

    fn handle_pubrel(&mut self, conn_id: u64, client_id: &str, packet_id: u16) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        let existed = self
            .sessions
            .get_mut(client_id)
            .is_some_and(|s| s.inbound_qos2_pids.remove(&packet_id));

        let mut pubcomp = PubCompPacket::new(packet_id);
        if !existed {
            pubcomp.reason_code = ReasonCode::PacketIdentifierNotFound;
        }
        self.try_send_or_kick(client_id, Packet::PubComp(pubcomp));
    }

    fn handle_pubcomp(&mut self, conn_id: u64, client_id: &str, packet_id: u16) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        if let Some(session) = self.sessions.get_mut(client_id) {
            session.outbound_qos2_await_pubcomp.remove(&packet_id);
        }
        self.drain_pending_queue(client_id, Instant::now());
    }

    fn handle_subscribe(&mut self, conn_id: u64, client_id: &str, packet: SubscribePacket) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        let now = Instant::now();
        let sub_id = packet.properties.subscription_identifiers.first().copied();
        let username = self
            .sessions
            .get(client_id)
            .and_then(|s| s.active.as_ref())
            .and_then(|a| a.username.clone());

        let mut return_codes = Vec::with_capacity(packet.filters.len());
        let mut granted_filters = Vec::with_capacity(packet.filters.len());
        let mut retained_filters = Vec::new();

        for sf in packet.filters {
            if !self
                .config
                .acl
                .can_subscribe(username.as_deref(), &sf.filter)
            {
                return_codes.push(SubAckCode::NotAuthorized);
                continue;
            }

            let is_shared = parse_shared_filter(&sf.filter).is_some();
            if is_shared && sf.no_local {
                return_codes.push(SubAckCode::TopicFilterInvalid);
                continue;
            }

            let granted = sf.qos;
            let entry = SubscriptionEntry {
                qos: granted,
                no_local: sf.no_local,
                retain_as_published: sf.retain_as_published,
                subscription_id: sub_id,
            };

            let was_existing = self
                .sessions
                .get_mut(client_id)
                .map(|s| s.subscriptions.insert(sf.filter.clone(), entry).is_some())
                .unwrap_or(false);

            self.trie.subscribe_with_entry(&sf.filter, client_id, entry);
            return_codes.push(SubAckCode::from_qos(granted));
            granted_filters.push((sf.filter.clone(), granted));

            let send_retained = !is_shared
                && match sf.retain_handling {
                    RetainHandling::SendAtSubscribe => true,
                    RetainHandling::SendAtSubscribeIfNew => !was_existing,
                    RetainHandling::DoNotSend => false,
                };
            if send_retained {
                retained_filters.push((sf.filter, granted, sub_id));
            }
        }

        let sent_suback = self.try_send_or_kick(
            client_id,
            Packet::SubAck(SubAckPacket {
                packet_id: packet.packet_id,
                return_codes,
                properties: Properties::default(),
            }),
        );

        if !granted_filters.is_empty() {
            self.event_bus.emit(BrokerEvent::ClientSubscribed {
                client_id: client_id.to_owned(),
                filters: granted_filters,
            });
        }

        if !sent_suback || retained_filters.is_empty() {
            return;
        }

        let mut to_deliver: HashMap<String, (StoredMessage, QoS, Vec<u32>)> = HashMap::new();
        for (filter, granted_qos, maybe_sub_id) in &retained_filters {
            for retained in self.retained.values() {
                if retained.is_expired(now) {
                    continue;
                }
                if topic_matches(filter, &retained.topic) {
                    let effective_qos = retained.qos.min(*granted_qos);
                    to_deliver
                        .entry(retained.topic.clone())
                        .and_modify(|(_, q, ids)| {
                            *q = (*q).max(effective_qos);
                            if let Some(id) = maybe_sub_id
                                && !ids.contains(id)
                            {
                                ids.push(*id);
                            }
                        })
                        .or_insert_with(|| {
                            let mut ids = Vec::new();
                            if let Some(id) = maybe_sub_id {
                                ids.push(*id);
                            }
                            (retained.clone(), effective_qos, ids)
                        });
                }
            }
        }

        for (_, (retained, effective_qos, sub_ids)) in to_deliver {
            let is_sys = retained.topic.starts_with("$SYS/");
            let delivery = QueuedDelivery {
                msg: retained,
                qos: effective_qos,
                retain: true,
                subscription_ids: sub_ids,
            };
            if !self.deliver_to_client(client_id, delivery, now, is_sys) {
                break;
            }
        }
    }

    fn handle_unsubscribe(&mut self, conn_id: u64, client_id: &str, packet: UnsubscribePacket) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }

        let mut reason_codes = Vec::with_capacity(packet.filters.len());
        for filter in &packet.filters {
            let removed = self.trie.unsubscribe(filter, client_id);
            if let Some(session) = self.sessions.get_mut(client_id) {
                session.subscriptions.remove(filter);
            }
            reason_codes.push(if removed {
                ReasonCode::Success
            } else {
                ReasonCode::NoSubscriptionExisted
            });
        }

        self.try_send_or_kick(
            client_id,
            Packet::UnsubAck(UnsubAckPacket {
                packet_id: packet.packet_id,
                reason_codes,
                properties: Properties::default(),
            }),
        );

        self.event_bus.emit(BrokerEvent::ClientUnsubscribed {
            client_id: client_id.to_owned(),
            filters: packet.filters,
        });
    }

    fn handle_disconnect(
        &mut self,
        conn_id: u64,
        client_id: &str,
        graceful: bool,
        trigger_will: bool,
        session_expiry_override: Option<u32>,
        reason: DisconnectReason,
    ) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }

        let now = Instant::now();
        let mut immediate_will = None;
        let mut persist = false;
        let mut peer_addr = None;

        if let Some(session) = self.sessions.get_mut(client_id) {
            if let Some(override_secs) = session_expiry_override
                && session.session_expiry_interval > 0
            {
                session.session_expiry_interval = override_secs;
            }

            let candidate_will = if let Some(mut active) = session.active.take() {
                peer_addr = Some(active.peer_addr);
                if !graceful || trigger_will {
                    active.last_will.take()
                } else {
                    None
                }
            } else {
                None
            };

            if session.session_expiry_interval > 0 {
                persist = true;
                session.expires_at = if session.session_expiry_interval == u32::MAX {
                    None
                } else {
                    Some(now + Duration::from_secs(u64::from(session.session_expiry_interval)))
                };
            }

            // MQTT 5.0 §3.1.3.2.2 Will Delay Interval handling.
            if let Some(will) = candidate_will {
                let will_delay = will.properties.will_delay_interval.unwrap_or(0);
                if will_delay > 0 && persist {
                    let effective_delay = will_delay.min(session.session_expiry_interval);
                    session.pending_will = Some(PendingWill {
                        will,
                        fire_at: now + Duration::from_secs(u64::from(effective_delay)),
                    });
                } else {
                    immediate_will = Some(will);
                }
            }
        }

        if !persist && let Some(session) = self.sessions.remove(client_id) {
            for filter in session.subscriptions.keys() {
                self.trie.unsubscribe(filter, client_id);
            }
        }

        if let Some(addr) = peer_addr {
            self.event_bus.emit(BrokerEvent::ClientDisconnected {
                client_id: client_id.to_owned(),
                peer_addr: addr,
                reason,
                session_persisted: persist,
            });
        }

        if let Some(will) = immediate_will {
            self.publish_will(client_id, will);
        }
    }

    fn store_retained_if_needed(&mut self, msg: &StoredMessage) {
        if !msg.retain {
            return;
        }
        if msg.payload.is_empty() {
            self.retained.remove(&msg.topic);
        } else {
            self.retained.insert(msg.topic.clone(), msg.clone());
        }
    }

    fn publish_will(&mut self, client_id: &str, will: LastWill) {
        let now = Instant::now();
        let payload_len = will.message.len();
        self.event_bus.emit(BrokerEvent::WillTriggered {
            client_id: client_id.to_owned(),
            topic: will.topic.clone(),
            qos: will.qos,
            retain: will.retain,
            payload_len,
        });

        let stored = StoredMessage::from_will(&will, now);
        self.store_retained_if_needed(&stored);
        let matched = self.route_message_internal(Some(client_id), &stored, now, false);

        self.event_bus.emit(BrokerEvent::MessagePublished {
            client_id: client_id.to_owned(),
            topic: will.topic,
            qos: will.qos,
            retain: will.retain,
            payload: will.message,
            properties: Box::new(will.properties),
            matched_subscribers: matched,
        });
    }

    fn route_message_internal(
        &mut self,
        publisher_id: Option<&str>,
        msg: &StoredMessage,
        now: Instant,
        is_sys_internal: bool,
    ) -> usize {
        if msg.is_expired(now) {
            return 0;
        }

        let match_res = self.trie.match_all(&msg.topic);
        let mut deliveries: Vec<(String, MatchedSub)> = Vec::new();

        for (target_id, sub) in match_res.direct {
            if sub.no_local && publisher_id == Some(target_id.as_str()) {
                continue;
            }
            deliveries.push((target_id, sub));
        }

        for (group, members) in match_res.shared {
            if members.is_empty() {
                continue;
            }
            let mut online_candidates: Vec<String> = members
                .keys()
                .filter(|id| self.sessions.get(*id).is_some_and(ClientSession::is_online))
                .cloned()
                .collect();
            let candidates = if !online_candidates.is_empty() {
                online_candidates.sort();
                online_candidates
            } else {
                let mut all: Vec<String> = members.keys().cloned().collect();
                all.sort();
                all
            };

            let counter = self.shared_rr.entry(group).or_insert(0);
            let idx = *counter % candidates.len();
            *counter = counter.wrapping_add(1);
            let chosen_id = &candidates[idx];
            if let Some(sub) = members.get(chosen_id) {
                deliveries.push((chosen_id.clone(), sub.clone()));
            }
        }

        let matched_count = deliveries.len();
        for (target_id, sub) in deliveries {
            let effective_qos = msg.qos.min(sub.qos);
            let effective_retain = if sub.retain_as_published {
                msg.retain
            } else {
                false
            };
            let delivery = QueuedDelivery {
                msg: msg.clone(),
                qos: effective_qos,
                retain: effective_retain,
                subscription_ids: sub.subscription_ids,
            };
            let _ = self.deliver_to_client(&target_id, delivery, now, is_sys_internal);
        }

        matched_count
    }

    fn deliver_to_client(
        &mut self,
        target_id: &str,
        delivery: QueuedDelivery,
        now: Instant,
        is_sys_internal: bool,
    ) -> bool {
        let Some(session) = self.sessions.get_mut(target_id) else {
            return false;
        };

        let Some(active) = session.active.as_ref() else {
            if delivery.qos != QoS::AtMostOnce {
                session.enqueue_pending(delivery);
            }
            return true;
        };

        let version = active.protocol_version;
        let max_pkt = active.max_packet_size;
        let recv_max = usize::from(active.receive_maximum);

        // Enforce client Receive Maximum flow control for QoS 1/2 messages.
        if delivery.qos != QoS::AtMostOnce && session.outbound_inflight_count() >= recv_max {
            session.enqueue_pending(delivery);
            return true;
        }

        let Some(props) =
            delivery
                .msg
                .build_delivery_properties(version, &delivery.subscription_ids, now)
        else {
            return true;
        };

        let packet_id = if delivery.qos == QoS::AtMostOnce {
            None
        } else {
            Some(session.allocate_packet_id())
        };

        let payload_len = delivery.msg.payload.len() as u64;
        let pkt = Packet::Publish(PublishPacket {
            dup: false,
            qos: delivery.qos,
            retain: delivery.retain,
            topic: delivery.msg.topic.clone(),
            packet_id,
            payload: delivery.msg.payload.clone(),
            properties: props,
        });

        // MQTT 5.0 §3.1.2.11.4: Do not send packets exceeding client's Maximum Packet Size.
        if !fits_client_max_packet(&pkt, version, max_pkt) {
            return true;
        }

        if let Some(pid) = packet_id {
            match delivery.qos {
                QoS::AtLeastOnce => {
                    session.outbound_qos1_inflight.insert(pid, delivery);
                }
                QoS::ExactlyOnce => {
                    session.outbound_qos2_await_pubrec.insert(pid, delivery);
                }
                QoS::AtMostOnce => {}
            }
        }

        let ok = self.try_send_or_kick(target_id, pkt);
        if ok && !is_sys_internal {
            self.stats.messages_sent += 1;
            self.stats.bytes_sent += payload_len;
        }
        ok
    }

    fn try_send_or_kick(&mut self, client_id: &str, packet: Packet) -> bool {
        let send_res = {
            let Some(session) = self.sessions.get(client_id) else {
                return false;
            };
            let Some(active) = session.active.as_ref() else {
                return false;
            };
            active.tx.try_send(packet)
        };

        match send_res {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.evict_active_connection(
                    client_id,
                    DisconnectReason::SlowConsumer,
                    Some(ReasonCode::QuotaExceeded),
                );
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.evict_active_connection(
                    client_id,
                    DisconnectReason::IoError("writer closed".into()),
                    None,
                );
                false
            }
        }
    }

    fn evict_active_connection(
        &mut self,
        client_id: &str,
        reason: DisconnectReason,
        v5_reason_code: Option<ReasonCode>,
    ) {
        let now = Instant::now();
        let mut immediate_will = None;
        let mut persist = false;
        let mut peer_addr = None;

        if let Some(session) = self.sessions.get_mut(client_id) {
            let candidate_will = if let Some(mut active) = session.active.take() {
                peer_addr = Some(active.peer_addr);
                active.kick(v5_reason_code);
                active.last_will.take()
            } else {
                None
            };

            if session.session_expiry_interval > 0 {
                persist = true;
                session.expires_at = if session.session_expiry_interval == u32::MAX {
                    None
                } else {
                    Some(now + Duration::from_secs(u64::from(session.session_expiry_interval)))
                };
            }

            if let Some(will) = candidate_will {
                let will_delay = will.properties.will_delay_interval.unwrap_or(0);
                if will_delay > 0 && persist {
                    let effective_delay = will_delay.min(session.session_expiry_interval);
                    session.pending_will = Some(PendingWill {
                        will,
                        fire_at: now + Duration::from_secs(u64::from(effective_delay)),
                    });
                } else {
                    immediate_will = Some(will);
                }
            }
        }

        if !persist && let Some(session) = self.sessions.remove(client_id) {
            for filter in session.subscriptions.keys() {
                self.trie.unsubscribe(filter, client_id);
            }
        }

        if let Some(addr) = peer_addr {
            self.event_bus.emit(BrokerEvent::ClientDisconnected {
                client_id: client_id.to_owned(),
                peer_addr: addr,
                reason,
                session_persisted: persist,
            });
        }

        if let Some(will) = immediate_will {
            self.publish_will(client_id, will);
        }
    }
}

fn fits_client_max_packet(
    packet: &Packet,
    version: ProtocolVersion,
    client_max: Option<u32>,
) -> bool {
    let Some(limit) = client_max else {
        return true;
    };
    let mut scratch = BytesMut::new();
    encode_packet_v(
        packet,
        version,
        &mut scratch,
        &CodecConfig::with_max_packet_size(limit as usize),
    )
    .is_ok()
}
