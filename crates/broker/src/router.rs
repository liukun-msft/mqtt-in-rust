use crate::events::{BrokerEvent, DisconnectReason, EventBus};
use crate::trie::{MatchedSub, SubscriptionEntry, TopicTrie};
use bytes::Bytes;
use mqtt_codec::{
    ConnAckPacket, LastWill, Packet, Properties, ProtocolVersion, PubAckPacket, PubCompPacket,
    PubRecPacket, PubRelPacket, PublishPacket, QoS, ReasonCode, RetainHandling, SubAckCode,
    SubAckPacket, SubscribePacket, UnsubAckPacket, UnsubscribePacket, parse_shared_filter,
    topic_matches,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const DEFAULT_ROUTER_QUEUE_CAPACITY: usize = 2048;
const MAX_OFFLINE_QUEUE_PER_CLIENT: usize = 256;
pub const DEFAULT_TOPIC_ALIAS_MAXIMUM: u16 = 64;

/// Error returned when the Router Actor has shut down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouterClosed;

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

struct ActiveConnection {
    conn_id: u64,
    peer_addr: SocketAddr,
    protocol_version: ProtocolVersion,
    tx: mpsc::Sender<Packet>,
    kick_tx: Option<oneshot::Sender<()>>,
    last_will: Option<LastWill>,
}

impl ActiveConnection {
    fn kick(&mut self) {
        if let Some(kick_tx) = self.kick_tx.take() {
            let _ = kick_tx.send(());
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
    /// Bounded queue of QoS 1/2 messages accumulated while offline.
    offline_queue: VecDeque<QueuedDelivery>,
}

impl ClientSession {
    fn new(session_expiry_interval: u32) -> Self {
        Self {
            active: None,
            session_expiry_interval,
            expires_at: None,
            subscriptions: HashMap::new(),
            next_packet_id: 1,
            inbound_qos2_pids: HashSet::new(),
            outbound_qos1_inflight: HashMap::new(),
            outbound_qos2_await_pubrec: HashMap::new(),
            outbound_qos2_await_pubcomp: HashSet::new(),
            offline_queue: VecDeque::new(),
        }
    }

    fn is_online(&self) -> bool {
        self.active.is_some()
    }

    fn is_current(&self, conn_id: u64) -> bool {
        self.active.as_ref().is_some_and(|c| c.conn_id == conn_id)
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

    fn enqueue_offline(&mut self, item: QueuedDelivery) {
        if self.offline_queue.len() >= MAX_OFFLINE_QUEUE_PER_CLIENT {
            self.offline_queue.pop_front();
        }
        self.offline_queue.push_back(item);
    }
}

/// Commands processed exclusively by the single Router Actor.
pub enum RouterCommand {
    Connect {
        conn_id: u64,
        client_id: String,
        assigned_client_id: bool,
        peer_addr: SocketAddr,
        protocol_version: ProtocolVersion,
        clean_session: bool,
        keep_alive: u16,
        session_expiry_interval: u32,
        last_will: Option<LastWill>,
        tx: mpsc::Sender<Packet>,
        kick_tx: oneshot::Sender<()>,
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
/// retained message store, persistent sessions, and shared subscription RR state.
pub struct Router {
    rx: mpsc::Receiver<RouterCommand>,
    trie: TopicTrie,
    retained: HashMap<String, StoredMessage>,
    sessions: HashMap<String, ClientSession>,
    shared_rr: HashMap<String, usize>,
    max_packet_size: usize,
    event_bus: EventBus,
}

impl Router {
    #[must_use]
    pub fn spawn(
        event_bus: EventBus,
        max_packet_size: usize,
    ) -> (RouterHandle, tokio::task::JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(DEFAULT_ROUTER_QUEUE_CAPACITY);
        let router = Self {
            rx,
            trie: TopicTrie::new(),
            retained: HashMap::new(),
            sessions: HashMap::new(),
            shared_rr: HashMap::new(),
            max_packet_size,
            event_bus,
        };
        let join = tokio::spawn(router.run());
        (RouterHandle { tx }, join)
    }

    async fn run(mut self) {
        let mut sweep = tokio::time::interval(Duration::from_secs(1));
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                maybe_cmd = self.rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        break;
                    };
                    self.handle_command(cmd);
                }
                _ = sweep.tick() => {
                    self.sweep_expired();
                }
            }
        }
    }

    fn handle_command(&mut self, cmd: RouterCommand) {
        match cmd {
            RouterCommand::Connect {
                conn_id,
                client_id,
                assigned_client_id,
                peer_addr,
                protocol_version,
                clean_session,
                keep_alive,
                session_expiry_interval,
                last_will,
                tx,
                kick_tx,
                reply,
            } => self.handle_connect(
                conn_id,
                client_id,
                assigned_client_id,
                peer_addr,
                protocol_version,
                clean_session,
                keep_alive,
                session_expiry_interval,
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
        }
    }

    fn sweep_expired(&mut self) {
        let now = Instant::now();

        // Purge expired retained messages.
        self.retained.retain(|_, msg| !msg.is_expired(now));

        // Purge expired offline persistent sessions.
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
            if let Some(session) = self.sessions.remove(&client_id) {
                for filter in session.subscriptions.keys() {
                    self.trie.unsubscribe(filter, &client_id);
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
        peer_addr: SocketAddr,
        protocol_version: ProtocolVersion,
        clean_session: bool,
        keep_alive: u16,
        session_expiry_interval: u32,
        last_will: Option<LastWill>,
        tx: mpsc::Sender<Packet>,
        kick_tx: oneshot::Sender<()>,
        reply: oneshot::Sender<ConnAckPacket>,
    ) {
        let now = Instant::now();
        let mut will_to_publish: Option<LastWill> = None;

        // First, check whether an existing session is expired; if so, remove it cleanly.
        if let Some(existing) = self.sessions.get(&client_id)
            && !existing.is_online()
            && existing.expires_at.is_some_and(|exp| now >= exp)
            && let Some(expired) = self.sessions.remove(&client_id)
        {
            for filter in expired.subscriptions.keys() {
                self.trie.unsubscribe(filter, &client_id);
            }
            self.event_bus.emit(BrokerEvent::SessionExpired {
                client_id: client_id.clone(),
            });
        }

        // If an active connection already exists for this ClientID, kick it (takeover).
        if let Some(existing) = self.sessions.get_mut(&client_id)
            && let Some(mut old_active) = existing.active.take()
        {
            old_active.kick();
            self.event_bus.emit(BrokerEvent::ClientDisconnected {
                client_id: client_id.clone(),
                peer_addr: old_active.peer_addr,
                reason: DisconnectReason::DuplicateClientId,
                session_persisted: !clean_session,
            });
            will_to_publish = old_active.last_will.take();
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
        session.active = Some(ActiveConnection {
            conn_id,
            peer_addr,
            protocol_version,
            tx,
            kick_tx: Some(kick_tx),
            last_will,
        });

        let mut connack = ConnAckPacket::accepted(session_present);
        if protocol_version == ProtocolVersion::V50 {
            connack.properties = Properties {
                topic_alias_maximum: Some(DEFAULT_TOPIC_ALIAS_MAXIMUM),
                maximum_packet_size: Some(self.max_packet_size.min(u32::MAX as usize) as u32),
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

        // Publish kicked connection's LWT if any.
        if let Some(will) = will_to_publish {
            self.publish_will(&client_id, will);
        }
    }

    fn handle_connection_ready(&mut self, conn_id: u64, client_id: &str) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        let now = Instant::now();

        // Collect packets to resend/flush without holding mutable borrow across send.
        let mut packets_to_send = Vec::new();
        {
            let Some(session) = self.sessions.get_mut(client_id) else {
                return;
            };
            let Some(active) = session.active.as_ref() else {
                return;
            };
            let version = active.protocol_version;

            // 1. Re-send unacknowledged QoS 1 in-flight messages (dup = true).
            let mut expired_q1 = Vec::new();
            for (&pid, item) in &session.outbound_qos1_inflight {
                if let Some(props) =
                    item.msg
                        .build_delivery_properties(version, &item.subscription_ids, now)
                {
                    packets_to_send.push(Packet::Publish(PublishPacket {
                        dup: true,
                        qos: QoS::AtLeastOnce,
                        retain: item.retain,
                        topic: item.msg.topic.clone(),
                        packet_id: Some(pid),
                        payload: item.msg.payload.clone(),
                        properties: props,
                    }));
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
                    packets_to_send.push(Packet::Publish(PublishPacket {
                        dup: true,
                        qos: QoS::ExactlyOnce,
                        retain: item.retain,
                        topic: item.msg.topic.clone(),
                        packet_id: Some(pid),
                        payload: item.msg.payload.clone(),
                        properties: props,
                    }));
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

            // 4. Drain offline queued QoS 1/2 messages.
            while let Some(item) = session.offline_queue.pop_front() {
                let Some(props) =
                    item.msg
                        .build_delivery_properties(version, &item.subscription_ids, now)
                else {
                    continue;
                };
                let pid = if item.qos == QoS::AtMostOnce {
                    None
                } else {
                    let allocated = session.allocate_packet_id();
                    match item.qos {
                        QoS::AtLeastOnce => {
                            session
                                .outbound_qos1_inflight
                                .insert(allocated, item.clone());
                        }
                        QoS::ExactlyOnce => {
                            session
                                .outbound_qos2_await_pubrec
                                .insert(allocated, item.clone());
                        }
                        QoS::AtMostOnce => {}
                    }
                    Some(allocated)
                };
                packets_to_send.push(Packet::Publish(PublishPacket {
                    dup: false,
                    qos: item.qos,
                    retain: item.retain,
                    topic: item.msg.topic,
                    packet_id: pid,
                    payload: item.msg.payload,
                    properties: props,
                }));
            }
        }

        for pkt in packets_to_send {
            if !self.try_send_or_kick(client_id, pkt) {
                break;
            }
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

        // QoS 2 inbound deduplication (MQTT §4.3.3).
        if packet.qos == QoS::ExactlyOnce
            && let Some(pid) = packet.packet_id
        {
            let already_received = self
                .sessions
                .get_mut(client_id)
                .is_some_and(|s| !s.inbound_qos2_pids.insert(pid));
            if already_received {
                // Duplicate QoS 2 retransmission: re-send PUBREC without re-routing.
                self.try_send_or_kick(client_id, Packet::PubRec(PubRecPacket::new(pid)));
                return;
            }
        }

        let stored = StoredMessage::from_publish(&packet, now);
        self.store_retained_if_needed(&stored);

        let matched = self.route_message(Some(client_id), &stored, now);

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
    }

    fn handle_subscribe(&mut self, conn_id: u64, client_id: &str, packet: SubscribePacket) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }
        let now = Instant::now();
        let sub_id = packet.properties.subscription_identifiers.first().copied();

        let mut return_codes = Vec::with_capacity(packet.filters.len());
        let mut granted_filters = Vec::with_capacity(packet.filters.len());
        let mut retained_filters = Vec::new();

        for sf in packet.filters {
            let is_shared = parse_shared_filter(&sf.filter).is_some();
            // MQTT 5.0 §3.8.3.1: No Local on a Shared Subscription is a protocol error,
            // reject that filter with TopicFilterInvalid if set.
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

            // Shared subscriptions never receive retained messages on subscribe (MQTT 5.0 §4.8.2).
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

        self.event_bus.emit(BrokerEvent::ClientSubscribed {
            client_id: client_id.to_owned(),
            filters: granted_filters,
        });

        if !sent_suback || retained_filters.is_empty() {
            return;
        }

        // Collect matching non-expired retained messages (deduplicated per topic).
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
            let delivery = QueuedDelivery {
                msg: retained,
                qos: effective_qos,
                retain: true, // MQTT [MQTT-3.3.1-8]: MUST be 1 on retained delivery during SUBSCRIBE.
                subscription_ids: sub_ids,
            };
            if !self.deliver_to_client(client_id, delivery, now) {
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

        let mut will_to_publish = None;
        let mut persist = false;
        let mut peer_addr = None;

        if let Some(session) = self.sessions.get_mut(client_id) {
            // MQTT 5.0 §3.14.2.2.2: DISCONNECT may update Session Expiry Interval
            // (unless CONNECT set it to 0, in which case non-zero override is ignored).
            if let Some(override_secs) = session_expiry_override
                && session.session_expiry_interval > 0
            {
                session.session_expiry_interval = override_secs;
            }

            if let Some(mut active) = session.active.take() {
                peer_addr = Some(active.peer_addr);
                if !graceful || trigger_will {
                    will_to_publish = active.last_will.take();
                }
            }

            if session.session_expiry_interval > 0 {
                persist = true;
                session.expires_at = if session.session_expiry_interval == u32::MAX {
                    None
                } else {
                    Some(
                        Instant::now()
                            + Duration::from_secs(u64::from(session.session_expiry_interval)),
                    )
                };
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

        if let Some(will) = will_to_publish {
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
        let matched = self.route_message(Some(client_id), &stored, now);

        self.event_bus.emit(BrokerEvent::MessagePublished {
            client_id: client_id.to_owned(),
            topic: will.topic,
            qos: will.qos,
            retain: will.retain,
            payload: will.message,
            matched_subscribers: matched,
        });
    }

    fn route_message(
        &mut self,
        publisher_id: Option<&str>,
        msg: &StoredMessage,
        now: Instant,
    ) -> usize {
        if msg.is_expired(now) {
            return 0;
        }

        let match_res = self.trie.match_all(&msg.topic);
        let mut deliveries: Vec<(String, MatchedSub)> = Vec::new();

        // 1. Direct subscriptions.
        for (target_id, sub) in match_res.direct {
            if sub.no_local && publisher_id == Some(target_id.as_str()) {
                continue;
            }
            deliveries.push((target_id, sub));
        }

        // 2. Shared subscription groups (round-robin across group members).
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
            let _ = self.deliver_to_client(&target_id, delivery, now);
        }

        matched_count
    }

    /// Delivers a message to an online client, or queues it if the client has an offline persistent session.
    fn deliver_to_client(
        &mut self,
        target_id: &str,
        delivery: QueuedDelivery,
        now: Instant,
    ) -> bool {
        let Some(session) = self.sessions.get_mut(target_id) else {
            return false;
        };

        let Some(active) = session.active.as_ref() else {
            // Offline persistent session: queue QoS 1 & QoS 2 messages only.
            if delivery.qos != QoS::AtMostOnce {
                session.enqueue_offline(delivery);
            }
            return true;
        };

        let Some(props) = delivery.msg.build_delivery_properties(
            active.protocol_version,
            &delivery.subscription_ids,
            now,
        ) else {
            return true;
        };

        let packet_id = if delivery.qos == QoS::AtMostOnce {
            None
        } else {
            let pid = session.allocate_packet_id();
            match delivery.qos {
                QoS::AtLeastOnce => {
                    session.outbound_qos1_inflight.insert(pid, delivery.clone());
                }
                QoS::ExactlyOnce => {
                    session
                        .outbound_qos2_await_pubrec
                        .insert(pid, delivery.clone());
                }
                QoS::AtMostOnce => {}
            }
            Some(pid)
        };

        let pkt = Packet::Publish(PublishPacket {
            dup: false,
            qos: delivery.qos,
            retain: delivery.retain,
            topic: delivery.msg.topic,
            packet_id,
            payload: delivery.msg.payload,
            properties: props,
        });

        self.try_send_or_kick(target_id, pkt)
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
                self.evict_active_connection(client_id, DisconnectReason::SlowConsumer);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.evict_active_connection(
                    client_id,
                    DisconnectReason::IoError("writer closed".into()),
                );
                false
            }
        }
    }

    fn evict_active_connection(&mut self, client_id: &str, reason: DisconnectReason) {
        let mut will_to_publish = None;
        let mut persist = false;
        let mut peer_addr = None;

        if let Some(session) = self.sessions.get_mut(client_id) {
            if let Some(mut active) = session.active.take() {
                peer_addr = Some(active.peer_addr);
                active.kick();
                will_to_publish = active.last_will.take();
            }
            if session.session_expiry_interval > 0 {
                persist = true;
                session.expires_at = if session.session_expiry_interval == u32::MAX {
                    None
                } else {
                    Some(
                        Instant::now()
                            + Duration::from_secs(u64::from(session.session_expiry_interval)),
                    )
                };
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

        if let Some(will) = will_to_publish {
            self.publish_will(client_id, will);
        }
    }
}
