use bytes::{Bytes, BytesMut};
use mqtt_broker::client::{PubOptions, SubOptions, run_pub, run_sub};
use mqtt_broker::{Broker, BrokerConfig, BrokerEvent, DisconnectReason, EventBus};
use mqtt_codec::{
    CodecConfig, ConnectPacket, LastWill, Packet, Properties, ProtocolVersion, QoS as CodecQoS,
    decode_packet, encode_packet,
};
use rumqttc::{AsyncClient, Event, Incoming, LastWill as RumqttLastWill, MqttOptions, QoS};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;

struct TestBroker {
    addr: SocketAddr,
    event_bus: EventBus,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<()>,
}

impl TestBroker {
    async fn start() -> Self {
        let config = BrokerConfig {
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            ..BrokerConfig::default()
        };
        let broker = Broker::bind(config).await.expect("bind test broker");
        let addr = broker.local_addr();
        let event_bus = broker.event_bus();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let join = tokio::spawn(async move {
            let _ = broker
                .run(async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });
        Self {
            addr,
            event_bus,
            shutdown_tx: Some(shutdown_tx),
            join,
        }
    }

    fn mqtt_options(&self, client_id: &str) -> MqttOptions {
        let mut opts = MqttOptions::new(client_id, "127.0.0.1", self.addr.port());
        opts.set_keep_alive(Duration::from_secs(30));
        opts
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.join.await;
    }
}

async fn wait_for_incoming<F, T>(
    eventloop: &mut rumqttc::EventLoop,
    timeout: Duration,
    mut pred: F,
) -> T
where
    F: FnMut(Incoming) -> Option<T>,
{
    tokio::time::timeout(timeout, async {
        loop {
            match eventloop.poll().await.expect("eventloop poll error") {
                Event::Incoming(inc) => {
                    if let Some(val) = pred(inc) {
                        return val;
                    }
                }
                Event::Outgoing(_) => {}
            }
        }
    })
    .await
    .expect("timed out waiting for expected MQTT incoming packet")
}

#[tokio::test]
async fn connect_and_qos0_pubsub() {
    let broker = TestBroker::start().await;

    let (sub_client, mut sub_el) = AsyncClient::new(broker.mqtt_options("sub-qos0"), 16);
    let (pub_client, mut pub_el) = AsyncClient::new(broker.mqtt_options("pub-qos0"), 16);

    wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    wait_for_incoming(&mut pub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;

    sub_client
        .subscribe("sensors/temp", QoS::AtMostOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    pub_client
        .publish("sensors/temp", QoS::AtMostOnce, false, "23.5")
        .await
        .unwrap();

    // Drive publisher outgoing queue once so the packet hits the wire.
    let _ = tokio::time::timeout(Duration::from_millis(500), pub_el.poll()).await;

    let received = wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| match inc {
        Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;

    assert_eq!(received.topic, "sensors/temp");
    assert_eq!(received.payload.as_ref(), b"23.5");
    assert_eq!(received.qos, QoS::AtMostOnce);
    assert!(!received.retain);

    broker.stop().await;
}

#[tokio::test]
async fn qos1_pubsub_and_puback() {
    let broker = TestBroker::start().await;

    let (sub_client, mut sub_el) = AsyncClient::new(broker.mqtt_options("sub-qos1"), 16);
    let (pub_client, mut pub_el) = AsyncClient::new(broker.mqtt_options("pub-qos1"), 16);

    wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    wait_for_incoming(&mut pub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;

    sub_client
        .subscribe("orders/new", QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    pub_client
        .publish("orders/new", QoS::AtLeastOnce, false, "order-42")
        .await
        .unwrap();

    // Publisher must receive PUBACK.
    wait_for_incoming(&mut pub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::PubAck(_)).then_some(())
    })
    .await;

    let received = wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| match inc {
        Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;

    assert_eq!(received.topic, "orders/new");
    assert_eq!(received.payload.as_ref(), b"order-42");
    assert_eq!(received.qos, QoS::AtLeastOnce);

    broker.stop().await;
}

#[tokio::test]
async fn wildcard_routing_dedup_and_sys_isolation() {
    let broker = TestBroker::start().await;

    let (sub_a, mut el_a) = AsyncClient::new(broker.mqtt_options("sub-a"), 16);
    let (sub_b, mut el_b) = AsyncClient::new(broker.mqtt_options("sub-b"), 16);
    let (pub_c, mut el_pub) = AsyncClient::new(broker.mqtt_options("pub-wild"), 16);

    for el in [&mut el_a, &mut el_b, &mut el_pub] {
        wait_for_incoming(el, Duration::from_secs(3), |inc| {
            matches!(inc, Incoming::ConnAck(_)).then_some(())
        })
        .await;
    }

    // Sub A subscribes to overlapping wildcards: '+' at QoS 1 and '#' at QoS 0.
    sub_a
        .subscribe("home/+/temp", QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut el_a, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;
    sub_a.subscribe("#", QoS::AtMostOnce).await.unwrap();
    wait_for_incoming(&mut el_a, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    // Sub B explicitly subscribes to $SYS/#
    sub_b.subscribe("$SYS/#", QoS::AtLeastOnce).await.unwrap();
    wait_for_incoming(&mut el_b, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    // Publish $SYS topic first: only Sub B should receive it, NOT Sub A (subscribed to '#').
    pub_c
        .publish("$SYS/broker/version", QoS::AtLeastOnce, false, "0.1.0")
        .await
        .unwrap();
    wait_for_incoming(&mut el_pub, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::PubAck(_)).then_some(())
    })
    .await;

    let sys_msg = wait_for_incoming(&mut el_b, Duration::from_secs(3), |inc| match inc {
        Incoming::Publish(p) if !p.retain && p.topic == "$SYS/broker/version" => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(sys_msg.topic, "$SYS/broker/version");
    assert_eq!(sys_msg.payload.as_ref(), b"0.1.0");

    // Now publish home/kitchen/temp at QoS 1: Sub A should get it ONCE with QoS 1,
    // and never have received $SYS/broker/version.
    pub_c
        .publish("home/kitchen/temp", QoS::AtLeastOnce, false, "21.0")
        .await
        .unwrap();
    wait_for_incoming(&mut el_pub, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::PubAck(_)).then_some(())
    })
    .await;

    let msg_a = wait_for_incoming(&mut el_a, Duration::from_secs(3), |inc| match inc {
        Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(msg_a.topic, "home/kitchen/temp");
    assert_eq!(msg_a.qos, QoS::AtLeastOnce);
    assert_eq!(msg_a.payload.as_ref(), b"21.0");

    // Ensure no duplicate delivery arrived for Sub A.
    let extra = tokio::time::timeout(Duration::from_millis(150), async {
        loop {
            if let Ok(Event::Incoming(Incoming::Publish(p))) = el_a.poll().await {
                return p;
            }
        }
    })
    .await;
    assert!(
        extra.is_err(),
        "overlapping subscriptions must deliver only once"
    );

    broker.stop().await;
}

#[tokio::test]
async fn retained_message_delivery_and_clear() {
    let broker = TestBroker::start().await;

    let (pub_client, mut pub_el) = AsyncClient::new(broker.mqtt_options("pub-ret"), 16);
    wait_for_incoming(&mut pub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;

    // Publish retained message before any subscriber exists.
    pub_client
        .publish("device/1/state", QoS::AtLeastOnce, true, "online")
        .await
        .unwrap();
    wait_for_incoming(&mut pub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::PubAck(_)).then_some(())
    })
    .await;

    // Late subscriber connects and subscribes via wildcard.
    let (sub1, mut el1) = AsyncClient::new(broker.mqtt_options("sub-ret-1"), 16);
    wait_for_incoming(&mut el1, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    sub1.subscribe("device/+/state", QoS::AtLeastOnce)
        .await
        .unwrap();

    let retained = wait_for_incoming(&mut el1, Duration::from_secs(3), |inc| match inc {
        Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(retained.topic, "device/1/state");
    assert_eq!(retained.payload.as_ref(), b"online");
    assert!(retained.retain, "retained delivery must have retain=true");

    // Clear retained message with empty payload.
    pub_client
        .publish("device/1/state", QoS::AtLeastOnce, true, "")
        .await
        .unwrap();
    wait_for_incoming(&mut pub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::PubAck(_)).then_some(())
    })
    .await;

    // New subscriber should NOT receive any retained message.
    let (sub2, mut el2) = AsyncClient::new(broker.mqtt_options("sub-ret-2"), 16);
    wait_for_incoming(&mut el2, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    sub2.subscribe("device/+/state", QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut el2, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    let unexpected = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            if let Ok(Event::Incoming(Incoming::Publish(p))) = el2.poll().await {
                return p;
            }
        }
    })
    .await;
    assert!(
        unexpected.is_err(),
        "cleared retained message must not be delivered"
    );

    broker.stop().await;
}

#[tokio::test]
async fn last_will_triggers_on_ungraceful_and_suppressed_on_graceful() {
    let broker = TestBroker::start().await;

    let (observer, mut obs_el) = AsyncClient::new(broker.mqtt_options("observer"), 16);
    wait_for_incoming(&mut obs_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    observer
        .subscribe("clients/+/status", QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut obs_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    // Client 1: connects with LWT, then disconnects gracefully -> LWT must be suppressed.
    let mut opts_graceful = broker.mqtt_options("c-graceful");
    opts_graceful.set_last_will(RumqttLastWill::new(
        "clients/c-graceful/status",
        "unexpected-offline",
        QoS::AtLeastOnce,
        false,
    ));
    let (c_graceful, mut el_graceful) = AsyncClient::new(opts_graceful, 16);
    wait_for_incoming(&mut el_graceful, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    c_graceful.disconnect().await.unwrap();
    // Poll until DISCONNECT is written out.
    let _ = tokio::time::timeout(Duration::from_millis(500), async {
        while el_graceful.poll().await.is_ok() {}
    })
    .await;

    // Client 2: connects with LWT, then drops TCP connection abruptly -> LWT MUST fire!
    let mut opts_abrupt = broker.mqtt_options("c-abrupt");
    opts_abrupt.set_last_will(RumqttLastWill::new(
        "clients/c-abrupt/status",
        "offline",
        QoS::AtLeastOnce,
        false,
    ));
    let (_c_abrupt, mut el_abrupt) = AsyncClient::new(opts_abrupt, 16);
    wait_for_incoming(&mut el_abrupt, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    drop(el_abrupt);
    drop(_c_abrupt);

    // Observer should receive ONLY c-abrupt's LWT, never c-graceful's.
    let will_msg = wait_for_incoming(&mut obs_el, Duration::from_secs(3), |inc| match inc {
        Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(will_msg.topic, "clients/c-abrupt/status");
    assert_eq!(will_msg.payload.as_ref(), b"offline");

    broker.stop().await;
}

#[tokio::test]
async fn duplicate_client_id_kicks_old_connection() {
    let broker = TestBroker::start().await;
    let mut events_rx = broker.event_bus.subscribe();

    let (client_old, mut el_old) = AsyncClient::new(broker.mqtt_options("same-id"), 16);
    wait_for_incoming(&mut el_old, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    client_old
        .subscribe("dup/test", QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut el_old, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    // Second client connects with identical ClientID -> takes over!
    let (client_new, mut el_new) = AsyncClient::new(broker.mqtt_options("same-id"), 16);
    wait_for_incoming(&mut el_new, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;

    // Old client's event loop must observe connection termination.
    let old_kicked = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if el_old.poll().await.is_err() {
                return true;
            }
        }
    })
    .await
    .expect("old client should be disconnected on duplicate ClientID");
    assert!(old_kicked);

    // EventBus must have emitted ClientDisconnected with DuplicateClientId.
    let mut saw_dup_event = false;
    while let Ok(ev) = events_rx.try_recv() {
        if let BrokerEvent::ClientDisconnected {
            client_id,
            reason: DisconnectReason::DuplicateClientId,
            ..
        } = ev
            && client_id == "same-id"
        {
            saw_dup_event = true;
            break;
        }
    }
    assert!(saw_dup_event, "expected DuplicateClientId disconnect event");

    // New client continues operating normally.
    client_new
        .subscribe("dup/live", QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut el_new, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    broker.stop().await;
}

#[tokio::test]
async fn keep_alive_pingresp_and_timeout_disconnect() {
    let broker = TestBroker::start().await;
    let mut events_rx = broker.event_bus.subscribe();

    // Part 1: Healthy client with keep_alive=1s exchanges PINGREQ/PINGRESP.
    let mut opts = broker.mqtt_options("ka-healthy");
    opts.set_keep_alive(Duration::from_secs(1));
    let (_ka_client, mut ka_el) = AsyncClient::new(opts, 16);
    wait_for_incoming(&mut ka_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::ConnAck(_)).then_some(())
    })
    .await;
    wait_for_incoming(&mut ka_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::PingResp).then_some(())
    })
    .await;

    // Part 2: Silent raw TCP client with keep_alive=1s must be disconnected after ~1.5s.
    let mut raw = TcpStream::connect(broker.addr).await.unwrap();
    let cfg = CodecConfig::default();
    let mut out = BytesMut::new();
    encode_packet(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V311,
            clean_session: true,
            keep_alive: 1,
            client_id: "ka-silent".into(),
            last_will: Some(LastWill {
                topic: "ka/will".into(),
                message: Bytes::from_static(b"timed-out"),
                qos: CodecQoS::AtMostOnce,
                retain: false,
                properties: Properties::default(),
            }),
            username: None,
            password: None,
            properties: Properties::default(),
        })),
        &mut out,
        &cfg,
    )
    .unwrap();
    raw.write_all(&out).await.unwrap();

    let mut in_buf = BytesMut::with_capacity(64);
    let n = raw.read_buf(&mut in_buf).await.unwrap();
    assert!(n > 0);
    assert!(matches!(
        decode_packet(&mut in_buf, &cfg).unwrap(),
        Some(Packet::ConnAck(_))
    ));

    // Stay completely silent; expect broker to close TCP socket after 1.5x keep_alive (1.5s).
    let mut eof_buf = [0u8; 16];
    let read_res = tokio::time::timeout(Duration::from_secs(3), raw.read(&mut eof_buf))
        .await
        .expect("broker should close silent client within 1.5x keep_alive");
    assert_eq!(
        read_res.unwrap_or(0),
        0,
        "expected EOF on keep-alive timeout"
    );

    // Verify KeepAliveTimeout event was emitted.
    let saw_timeout = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(BrokerEvent::ClientDisconnected {
                client_id,
                reason: DisconnectReason::KeepAliveTimeout,
                ..
            }) = events_rx.recv().await
                && client_id == "ka-silent"
            {
                return true;
            }
        }
    })
    .await
    .expect("expected KeepAliveTimeout event");
    assert!(saw_timeout);

    broker.stop().await;
}

#[tokio::test]
async fn builtin_pub_and_sub_roundtrip() {
    let broker = TestBroker::start().await;
    let port = broker.addr.port();
    let mut events_rx = broker.event_bus.subscribe();

    let sub_task = tokio::spawn(run_sub(SubOptions {
        host: "127.0.0.1".into(),
        port,
        protocol: ProtocolVersion::V311,
        topic: "cli/+/hello".into(),
        qos: CodecQoS::AtLeastOnce,
        client_id: Some("cli-sub-test".into()),
        username: None,
        password: None,
        tls: Default::default(),
        keep_alive: 10,
        count: Some(1),
    }));

    // Wait until built-in subscriber has registered its subscription.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(BrokerEvent::ClientSubscribed { client_id, .. }) = events_rx.recv().await
                && client_id == "cli-sub-test"
            {
                break;
            }
        }
    })
    .await
    .expect("built-in sub should subscribe");

    run_pub(PubOptions {
        host: "127.0.0.1".into(),
        port,
        protocol: ProtocolVersion::V311,
        topic: "cli/v1/hello".into(),
        message: "world".into(),
        qos: CodecQoS::AtLeastOnce,
        retain: false,
        client_id: Some("cli-pub-test".into()),
        username: None,
        password: None,
        tls: Default::default(),
        message_expiry: None,
        content_type: None,
        user_properties: Vec::new(),
    })
    .await
    .expect("built-in pub should succeed");

    tokio::time::timeout(Duration::from_secs(3), sub_task)
        .await
        .expect("built-in sub should exit after count=1")
        .expect("sub task panicked")
        .expect("built-in sub returned error");

    broker.stop().await;
}

#[tokio::test]
async fn unsubscribe_stops_further_delivery() {
    let broker = TestBroker::start().await;

    let (sub_client, mut sub_el) = AsyncClient::new(broker.mqtt_options("sub-unsub"), 16);
    let (pub_client, mut pub_el) = AsyncClient::new(broker.mqtt_options("pub-unsub"), 16);

    for el in [&mut sub_el, &mut pub_el] {
        wait_for_incoming(el, Duration::from_secs(3), |inc| {
            matches!(inc, Incoming::ConnAck(_)).then_some(())
        })
        .await;
    }

    sub_client
        .subscribe("updates/#", QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::SubAck(_)).then_some(())
    })
    .await;

    sub_client.unsubscribe("updates/#").await.unwrap();
    wait_for_incoming(&mut sub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::UnsubAck(_)).then_some(())
    })
    .await;

    pub_client
        .publish("updates/v1", QoS::AtLeastOnce, false, "should-not-arrive")
        .await
        .unwrap();
    wait_for_incoming(&mut pub_el, Duration::from_secs(3), |inc| {
        matches!(inc, Incoming::PubAck(_)).then_some(())
    })
    .await;

    let unexpected = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            if let Ok(Event::Incoming(Incoming::Publish(p))) = sub_el.poll().await {
                return p;
            }
        }
    })
    .await;
    assert!(
        unexpected.is_err(),
        "unsubscribed client must not receive further messages"
    );

    broker.stop().await;
}

#[tokio::test]
async fn protocol_version_and_empty_client_id_handling() {
    let broker = TestBroker::start().await;
    let cfg = CodecConfig::default();

    // 1. Unsupported protocol version (level 6) -> CONNACK 0x01 UnacceptableProtocolVersion
    let mut s1 = TcpStream::connect(broker.addr).await.unwrap();
    let v6_connect = [
        0x10u8, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x06, 0x02, 0x00, 0x3c, 0x00, 0x00,
    ];
    s1.write_all(&v6_connect).await.unwrap();
    let mut buf1 = BytesMut::with_capacity(32);
    let _ = s1.read_buf(&mut buf1).await.unwrap();
    match decode_packet(&mut buf1, &cfg).unwrap() {
        Some(Packet::ConnAck(ack)) => {
            assert!(!ack.session_present);
            assert_eq!(
                ack.return_code,
                mqtt_codec::ConnectReturnCode::UnacceptableProtocolVersion
            );
        }
        other => panic!("expected UnacceptableProtocolVersion CONNACK, got {other:?}"),
    }

    // 2. Empty ClientID with clean_session = false -> CONNACK 0x02 IdentifierRejected
    let mut s2 = TcpStream::connect(broker.addr).await.unwrap();
    let mut out2 = BytesMut::new();
    encode_packet(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V311,
            clean_session: false,
            keep_alive: 30,
            client_id: String::new(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        })),
        &mut out2,
        &cfg,
    )
    .unwrap();
    s2.write_all(&out2).await.unwrap();
    let mut buf2 = BytesMut::with_capacity(32);
    let _ = s2.read_buf(&mut buf2).await.unwrap();
    match decode_packet(&mut buf2, &cfg).unwrap() {
        Some(Packet::ConnAck(ack)) => {
            assert_eq!(
                ack.return_code,
                mqtt_codec::ConnectReturnCode::IdentifierRejected
            );
        }
        other => panic!("expected IdentifierRejected CONNACK, got {other:?}"),
    }

    // 3. Empty ClientID with clean_session = true -> CONNACK 0x00 Accepted
    let mut s3 = TcpStream::connect(broker.addr).await.unwrap();
    let mut out3 = BytesMut::new();
    encode_packet(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V311,
            clean_session: true,
            keep_alive: 30,
            client_id: String::new(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        })),
        &mut out3,
        &cfg,
    )
    .unwrap();
    s3.write_all(&out3).await.unwrap();
    let mut buf3 = BytesMut::with_capacity(32);
    let _ = s3.read_buf(&mut buf3).await.unwrap();
    match decode_packet(&mut buf3, &cfg).unwrap() {
        Some(Packet::ConnAck(ack)) => {
            assert_eq!(ack.return_code, mqtt_codec::ConnectReturnCode::Accepted);
        }
        other => panic!("expected Accepted CONNACK, got {other:?}"),
    }

    broker.stop().await;
}
