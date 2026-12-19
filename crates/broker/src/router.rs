use crate::events::{BrokerEvent, DisconnectReason, EventBus};
use crate::trie::TopicTrie;
use bytes::Bytes;
use mqtt_codec::{
    ConnAckPacket, ConnectReturnCode, LastWill, Packet, Properties, PubAckPacket, PubRecPacket,
    PublishPacket, QoS, SubAckCode, SubAckPacket, SubscribePacket, UnsubAckPacket,
    UnsubscribePacket, topic_matches,
};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use tokio::sync::{mpsc, oneshot};

const DEFAULT_ROUTER_QUEUE_CAPACITY: usize = 2048;

#[derive(Debug, Clone)]
struct RetainedMessage {
    topic: String,
    payload: Bytes,
    qos: QoS,
}

struct ClientSession {
    conn_id: u64,
    peer_addr: SocketAddr,
    tx: mpsc::Sender<Packet>,
    kick_tx: Option<oneshot::Sender<()>>,
    subscriptions: HashSet<String>,
    last_will: Option<LastWill>,
    next_packet_id: u16,
}

impl ClientSession {
    fn allocate_packet_id(&mut self) -> u16 {
        let id = self.next_packet_id;
        self.next_packet_id = if id == u16::MAX { 1 } else { id + 1 };
        id
    }

    fn kick(&mut self) {
        if let Some(kick_tx) = self.kick_tx.take() {
            let _ = kick_tx.send(());
        }
    }
}

/// Commands processed exclusively by the single Router Actor.
pub enum RouterCommand {
    Connect {
        conn_id: u64,
        client_id: String,
        peer_addr: SocketAddr,
        clean_session: bool,
        keep_alive: u16,
        last_will: Option<LastWill>,
        tx: mpsc::Sender<Packet>,
        kick_tx: oneshot::Sender<()>,
        reply: oneshot::Sender<ConnAckPacket>,
    },
    Publish {
        conn_id: u64,
        client_id: String,
        packet: PublishPacket,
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
        reason: DisconnectReason,
    },
}

/// Error returned when the Router Actor has shut down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouterClosed;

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
/// retained message store, and active client registry without lock contention.
pub struct Router {
    rx: mpsc::Receiver<RouterCommand>,
    trie: TopicTrie,
    retained: HashMap<String, RetainedMessage>,
    clients: HashMap<String, ClientSession>,
    event_bus: EventBus,
}

impl Router {
    #[must_use]
    pub fn spawn(event_bus: EventBus) -> (RouterHandle, tokio::task::JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(DEFAULT_ROUTER_QUEUE_CAPACITY);
        let router = Self {
            rx,
            trie: TopicTrie::new(),
            retained: HashMap::new(),
            clients: HashMap::new(),
            event_bus,
        };
        let join = tokio::spawn(router.run());
        (RouterHandle { tx }, join)
    }

    async fn run(mut self) {
        while let Some(cmd) = self.rx.recv().await {
            match cmd {
                RouterCommand::Connect {
                    conn_id,
                    client_id,
                    peer_addr,
                    clean_session,
                    keep_alive,
                    last_will,
                    tx,
                    kick_tx,
                    reply,
                } => {
                    self.handle_connect(
                        conn_id,
                        client_id,
                        peer_addr,
                        clean_session,
                        keep_alive,
                        last_will,
                        tx,
                        kick_tx,
                        reply,
                    );
                }
                RouterCommand::Publish {
                    conn_id,
                    client_id,
                    packet,
                } => self.handle_publish(conn_id, &client_id, packet),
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
                    reason,
                } => self.handle_disconnect(conn_id, &client_id, graceful, reason),
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_connect(
        &mut self,
        conn_id: u64,
        client_id: String,
        peer_addr: SocketAddr,
        clean_session: bool,
        keep_alive: u16,
        last_will: Option<LastWill>,
        tx: mpsc::Sender<Packet>,
        kick_tx: oneshot::Sender<()>,
        reply: oneshot::Sender<ConnAckPacket>,
    ) {
        // MQTT 3.1.1 §3.1.4 [MQTT-3.1.4-2]: Take over duplicate ClientID by kicking old session.
        if let Some(mut old) = self.clients.remove(&client_id) {
            for filter in &old.subscriptions {
                self.trie.unsubscribe(filter, &client_id);
            }
            old.kick();
            self.event_bus.emit(BrokerEvent::ClientDisconnected {
                client_id: client_id.clone(),
                peer_addr: old.peer_addr,
                reason: DisconnectReason::DuplicateClientId,
            });
            if let Some(will) = old.last_will.take() {
                self.publish_will(&client_id, will);
            }
        }

        self.clients.insert(
            client_id.clone(),
            ClientSession {
                conn_id,
                peer_addr,
                tx,
                kick_tx: Some(kick_tx),
                subscriptions: HashSet::new(),
                last_will,
                next_packet_id: 1,
            },
        );

        self.event_bus.emit(BrokerEvent::ClientConnected {
            client_id,
            peer_addr,
            clean_session,
            keep_alive,
        });

        let _ = reply.send(ConnAckPacket {
            session_present: false,
            return_code: ConnectReturnCode::Accepted,
            properties: Properties,
        });
    }

    fn is_current_session(&self, client_id: &str, conn_id: u64) -> bool {
        self.clients
            .get(client_id)
            .is_some_and(|session| session.conn_id == conn_id)
    }

    fn handle_publish(&mut self, conn_id: u64, client_id: &str, packet: PublishPacket) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }

        self.store_retained_if_needed(&packet.topic, &packet.payload, packet.qos, packet.retain);

        let payload_len = packet.payload.len();
        let matched = self.route_to_subscribers(&packet.topic, &packet.payload, packet.qos);

        // Send publisher acknowledgment after routing so subscribers already have the message queued.
        match (packet.qos, packet.packet_id) {
            (QoS::AtLeastOnce, Some(packet_id)) => {
                self.try_send_or_kick(
                    client_id,
                    Packet::PubAck(PubAckPacket {
                        packet_id,
                        properties: Properties,
                    }),
                );
            }
            (QoS::ExactlyOnce, Some(packet_id)) => {
                self.try_send_or_kick(
                    client_id,
                    Packet::PubRec(PubRecPacket {
                        packet_id,
                        properties: Properties,
                    }),
                );
            }
            _ => {}
        }

        self.event_bus.emit(BrokerEvent::MessagePublished {
            client_id: client_id.to_owned(),
            topic: packet.topic,
            qos: packet.qos,
            retain: packet.retain,
            payload_len,
            matched_subscribers: matched,
        });
    }

    fn handle_subscribe(&mut self, conn_id: u64, client_id: &str, packet: SubscribePacket) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }

        let mut return_codes = Vec::with_capacity(packet.filters.len());
        let mut granted_filters = Vec::with_capacity(packet.filters.len());

        for sf in packet.filters {
            // Phase 1 grants up to QoS 1 (spec-compliant downgrade per MQTT 3.1.1 §3.8.4).
            let granted = sf.qos.min(QoS::AtLeastOnce);
            self.trie.subscribe(&sf.filter, client_id, granted);
            if let Some(session) = self.clients.get_mut(client_id) {
                session.subscriptions.insert(sf.filter.clone());
            }
            return_codes.push(SubAckCode::from_qos(granted));
            granted_filters.push((sf.filter, granted));
        }

        // Send SUBACK first so the client observes subscription confirmation before retained delivery.
        let sent_suback = self.try_send_or_kick(
            client_id,
            Packet::SubAck(SubAckPacket {
                packet_id: packet.packet_id,
                return_codes,
                properties: Properties,
            }),
        );

        self.event_bus.emit(BrokerEvent::ClientSubscribed {
            client_id: client_id.to_owned(),
            filters: granted_filters.clone(),
        });

        if !sent_suback {
            return;
        }

        // Collect matching retained messages (deduplicated per topic at max matching QoS).
        let mut to_deliver: HashMap<String, (RetainedMessage, QoS)> = HashMap::new();
        for (filter, granted_qos) in &granted_filters {
            for retained in self.retained.values() {
                if topic_matches(filter, &retained.topic) {
                    let effective_qos = retained.qos.min(*granted_qos);
                    to_deliver
                        .entry(retained.topic.clone())
                        .and_modify(|(_, q)| *q = (*q).max(effective_qos))
                        .or_insert_with(|| (retained.clone(), effective_qos));
                }
            }
        }

        for (_, (retained, effective_qos)) in to_deliver {
            let packet_id = if effective_qos == QoS::AtMostOnce {
                None
            } else {
                let Some(session) = self.clients.get_mut(client_id) else {
                    break;
                };
                Some(session.allocate_packet_id())
            };

            let pkt = Packet::Publish(PublishPacket {
                dup: false,
                qos: effective_qos,
                retain: true, // MQTT 3.1.1 [MQTT-3.3.1-8]: MUST be 1 for retained delivery on SUBSCRIBE.
                topic: retained.topic,
                packet_id,
                payload: retained.payload,
                properties: Properties,
            });
            if !self.try_send_or_kick(client_id, pkt) {
                break;
            }
        }
    }

    fn handle_unsubscribe(&mut self, conn_id: u64, client_id: &str, packet: UnsubscribePacket) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }

        for filter in &packet.filters {
            self.trie.unsubscribe(filter, client_id);
            if let Some(session) = self.clients.get_mut(client_id) {
                session.subscriptions.remove(filter);
            }
        }

        self.try_send_or_kick(
            client_id,
            Packet::UnsubAck(UnsubAckPacket {
                packet_id: packet.packet_id,
                properties: Properties,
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
        reason: DisconnectReason,
    ) {
        if !self.is_current_session(client_id, conn_id) {
            return;
        }

        if let Some(mut session) = self.clients.remove(client_id) {
            for filter in &session.subscriptions {
                self.trie.unsubscribe(filter, client_id);
            }
            self.event_bus.emit(BrokerEvent::ClientDisconnected {
                client_id: client_id.to_owned(),
                peer_addr: session.peer_addr,
                reason,
            });

            // MQTT 3.1.1 §3.1.2.5: Graceful DISCONNECT suppresses LWT; ungraceful triggers it.
            if !graceful && let Some(will) = session.last_will.take() {
                self.publish_will(client_id, will);
            }
        }
    }

    fn store_retained_if_needed(&mut self, topic: &str, payload: &Bytes, qos: QoS, retain: bool) {
        if !retain {
            return;
        }
        // MQTT 3.1.1 §3.3.1.3: empty retained payload clears existing retained message.
        if payload.is_empty() {
            self.retained.remove(topic);
        } else {
            self.retained.insert(
                topic.to_owned(),
                RetainedMessage {
                    topic: topic.to_owned(),
                    payload: payload.clone(),
                    qos,
                },
            );
        }
    }

    fn publish_will(&mut self, client_id: &str, will: LastWill) {
        let payload_len = will.message.len();
        self.event_bus.emit(BrokerEvent::WillTriggered {
            client_id: client_id.to_owned(),
            topic: will.topic.clone(),
            qos: will.qos,
            retain: will.retain,
            payload_len,
        });

        self.store_retained_if_needed(&will.topic, &will.message, will.qos, will.retain);
        let matched = self.route_to_subscribers(&will.topic, &will.message, will.qos);

        self.event_bus.emit(BrokerEvent::MessagePublished {
            client_id: client_id.to_owned(),
            topic: will.topic,
            qos: will.qos,
            retain: will.retain,
            payload_len,
            matched_subscribers: matched,
        });
    }

    fn route_to_subscribers(&mut self, topic: &str, payload: &Bytes, pub_qos: QoS) -> usize {
        let matches = self.trie.matches(topic);
        let matched_count = matches.len();
        let mut slow_clients = Vec::new();

        for (target_id, sub_qos) in matches {
            let effective_qos = pub_qos.min(sub_qos).min(QoS::AtLeastOnce);
            let Some(session) = self.clients.get_mut(&target_id) else {
                continue;
            };

            let packet_id = if effective_qos == QoS::AtMostOnce {
                None
            } else {
                Some(session.allocate_packet_id())
            };

            let pkt = Packet::Publish(PublishPacket {
                dup: false,
                qos: effective_qos,
                retain: false, // MQTT 3.1.1 [MQTT-3.3.1-9]: MUST be 0 on live delivery.
                topic: topic.to_owned(),
                packet_id,
                payload: payload.clone(),
                properties: Properties,
            });

            match session.tx.try_send(pkt) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    slow_clients.push((target_id, DisconnectReason::SlowConsumer));
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    slow_clients
                        .push((target_id, DisconnectReason::IoError("writer closed".into())));
                }
            }
        }

        for (slow_id, reason) in slow_clients {
            self.evict_client(&slow_id, reason);
        }

        matched_count
    }

    fn try_send_or_kick(&mut self, client_id: &str, packet: Packet) -> bool {
        let Some(session) = self.clients.get(client_id) else {
            return false;
        };
        match session.tx.try_send(packet) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.evict_client(client_id, DisconnectReason::SlowConsumer);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.evict_client(client_id, DisconnectReason::IoError("writer closed".into()));
                false
            }
        }
    }

    fn evict_client(&mut self, client_id: &str, reason: DisconnectReason) {
        if let Some(mut session) = self.clients.remove(client_id) {
            for filter in &session.subscriptions {
                self.trie.unsubscribe(filter, client_id);
            }
            session.kick();
            self.event_bus.emit(BrokerEvent::ClientDisconnected {
                client_id: client_id.to_owned(),
                peer_addr: session.peer_addr,
                reason,
            });
            if let Some(will) = session.last_will.take() {
                self.publish_will(client_id, will);
            }
        }
    }
}
