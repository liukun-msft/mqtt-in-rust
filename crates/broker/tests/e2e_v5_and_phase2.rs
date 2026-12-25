use bytes::{Bytes, BytesMut};
use mqtt_broker::client::{PubOptions, SubOptions, run_pub, run_sub};
use mqtt_broker::{Broker, BrokerConfig, BrokerEvent, EventBus, TlsConfig};
use mqtt_codec::{
    CodecConfig, ConnectPacket, Packet, Properties, ProtocolVersion, PubRelPacket, PublishPacket,
    QoS as CodecQoS, ReasonCode, decode_packet_v, encode_packet_v,
};
use rumqttc::v5::mqttbytes::QoS as V5QoS;
use rumqttc::v5::mqttbytes::v5::{ConnectProperties, PublishProperties};
use rumqttc::v5::{
    AsyncClient as V5Client, Event as V5Event, Incoming as V5Incoming, MqttOptions as V5Options,
};
use rumqttc::{
    AsyncClient as V3Client, Event as V3Event, Incoming as V3Incoming, MqttOptions as V3Options,
    QoS as V3QoS,
};
use rustls::pki_types::{CertificateDer, ServerName};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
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
    async fn start_with_config(mut config: BrokerConfig) -> Self {
        config.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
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

    async fn start() -> Self {
        Self::start_with_config(BrokerConfig::default()).await
    }

    fn v3_opts(&self, client_id: &str) -> V3Options {
        let mut opts = V3Options::new(client_id, "127.0.0.1", self.addr.port());
        opts.set_keep_alive(Duration::from_secs(30));
        opts
    }

    fn v5_opts(&self, client_id: &str) -> V5Options {
        let mut opts = V5Options::new(client_id, "127.0.0.1", self.addr.port());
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

async fn wait_v3<F, T>(el: &mut rumqttc::EventLoop, timeout: Duration, mut pred: F) -> T
where
    F: FnMut(V3Incoming) -> Option<T>,
{
    tokio::time::timeout(timeout, async {
        loop {
            match el.poll().await.expect("v3 eventloop poll error") {
                V3Event::Incoming(inc) => {
                    if let Some(v) = pred(inc) {
                        return v;
                    }
                }
                V3Event::Outgoing(_) => {}
            }
        }
    })
    .await
    .expect("timed out waiting for v3 packet")
}

async fn wait_v5<F, T>(el: &mut rumqttc::v5::EventLoop, timeout: Duration, mut pred: F) -> T
where
    F: FnMut(V5Incoming) -> Option<T>,
{
    tokio::time::timeout(timeout, async {
        loop {
            match el.poll().await.expect("v5 eventloop poll error") {
                V5Event::Incoming(inc) => {
                    if let Some(v) = pred(inc) {
                        return v;
                    }
                }
                V5Event::Outgoing(_) => {}
            }
        }
    })
    .await
    .expect("timed out waiting for v5 packet")
}

#[tokio::test]
async fn v311_and_v50_mixed_interoperability() {
    let broker = TestBroker::start().await;

    let (v3_client, mut v3_el) = V3Client::new(broker.v3_opts("interop-v3"), 16);
    let (v5_client, mut v5_el) = V5Client::new(broker.v5_opts("interop-v5"), 16);

    wait_v3(&mut v3_el, Duration::from_secs(3), |i| {
        matches!(i, V3Incoming::ConnAck(_)).then_some(())
    })
    .await;
    wait_v5(&mut v5_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::ConnAck(_)).then_some(())
    })
    .await;

    // Both subscribe to interop/#
    v3_client
        .subscribe("interop/#", V3QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_v3(&mut v3_el, Duration::from_secs(3), |i| {
        matches!(i, V3Incoming::SubAck(_)).then_some(())
    })
    .await;

    v5_client
        .subscribe("interop/#", V5QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_v5(&mut v5_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::SubAck(_)).then_some(())
    })
    .await;

    // v5 publishes with User Properties & Content Type -> both v5 and v3 receive it!
    let pub_props = PublishProperties {
        content_type: Some("application/json".into()),
        user_properties: vec![("source".into(), "v5".into())],
        ..PublishProperties::default()
    };
    v5_client
        .publish_with_properties(
            "interop/from-v5",
            V5QoS::AtLeastOnce,
            false,
            r#"{"hello":"world"}"#,
            pub_props,
        )
        .await
        .unwrap();

    // Drive v5 eventloop until both PubAck and echoed Publish arrive.
    let mut v5_saw_publish = None;
    let mut v5_saw_ack = false;
    tokio::time::timeout(Duration::from_secs(3), async {
        while !(v5_saw_ack && v5_saw_publish.is_some()) {
            if let V5Event::Incoming(inc) = v5_el.poll().await.unwrap() {
                match inc {
                    V5Incoming::PubAck(_) => v5_saw_ack = true,
                    V5Incoming::Publish(p) => v5_saw_publish = Some(p),
                    _ => {}
                }
            }
        }
    })
    .await
    .unwrap();

    let v5_msg = v5_saw_publish.unwrap();
    assert_eq!(v5_msg.topic.as_ref(), b"interop/from-v5");
    let props = v5_msg.properties.expect("v5 properties preserved");
    assert_eq!(props.content_type.as_deref(), Some("application/json"));
    assert_eq!(
        props.user_properties,
        vec![("source".to_string(), "v5".to_string())]
    );

    let v3_msg = wait_v3(&mut v3_el, Duration::from_secs(3), |i| match i {
        V3Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(v3_msg.topic, "interop/from-v5");
    assert_eq!(v3_msg.payload.as_ref(), br#"{"hello":"world"}"#);

    // v3 publishes -> v5 receives it seamlessly.
    v3_client
        .publish("interop/from-v3", V3QoS::AtLeastOnce, false, "hi-from-v3")
        .await
        .unwrap();
    wait_v3(&mut v3_el, Duration::from_secs(3), |i| {
        matches!(i, V3Incoming::PubAck(_)).then_some(())
    })
    .await;

    let v5_from_v3 = wait_v5(&mut v5_el, Duration::from_secs(3), |i| match i {
        V5Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(v5_from_v3.topic.as_ref(), b"interop/from-v3");
    assert_eq!(v5_from_v3.payload.as_ref(), b"hi-from-v3");

    broker.stop().await;
}

#[tokio::test]
async fn qos2_four_step_handshake_and_deduplication() {
    let broker = TestBroker::start().await;

    // Subscriber via rumqttc v5 at QoS 2.
    let (sub, mut sub_el) = V5Client::new(broker.v5_opts("qos2-sub"), 16);
    wait_v5(&mut sub_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::ConnAck(_)).then_some(())
    })
    .await;
    sub.subscribe("payments/tx", V5QoS::ExactlyOnce)
        .await
        .unwrap();
    wait_v5(&mut sub_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::SubAck(_)).then_some(())
    })
    .await;

    // Publisher via rumqttc v5 at QoS 2: verify full PUBREC -> PUBREL -> PUBCOMP.
    let (pub_c, mut pub_el) = V5Client::new(broker.v5_opts("qos2-pub"), 16);
    wait_v5(&mut pub_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::ConnAck(_)).then_some(())
    })
    .await;
    pub_c
        .publish("payments/tx", V5QoS::ExactlyOnce, false, "tx-100")
        .await
        .unwrap();

    // Publisher must see PUBREC and PUBCOMP.
    let mut saw_pubrec = false;
    let mut saw_pubcomp = false;
    tokio::time::timeout(Duration::from_secs(3), async {
        while !(saw_pubrec && saw_pubcomp) {
            if let V5Event::Incoming(inc) = pub_el.poll().await.unwrap() {
                match inc {
                    V5Incoming::PubRec(_) => saw_pubrec = true,
                    V5Incoming::PubComp(_) => saw_pubcomp = true,
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("publisher should complete QoS 2 handshake");

    // Subscriber must receive QoS 2 PUBLISH and PUBREL.
    let mut got_pub = None;
    let mut saw_sub_pubrel = false;
    tokio::time::timeout(Duration::from_secs(3), async {
        while !(got_pub.is_some() && saw_sub_pubrel) {
            if let V5Event::Incoming(inc) = sub_el.poll().await.unwrap() {
                match inc {
                    V5Incoming::Publish(p) => got_pub = Some(p),
                    V5Incoming::PubRel(_) => saw_sub_pubrel = true,
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("subscriber should complete QoS 2 handshake");
    let got_pub = got_pub.unwrap();
    assert_eq!(got_pub.qos, V5QoS::ExactlyOnce);
    assert_eq!(got_pub.payload.as_ref(), b"tx-100");

    // Now test duplicate QoS 2 retransmission deduplication using raw socket.
    let mut raw = TcpStream::connect(broker.addr).await.unwrap();
    let cfg = CodecConfig::default();
    let mut out = BytesMut::new();
    encode_packet_v(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "qos2-raw-dup".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        })),
        ProtocolVersion::V50,
        &mut out,
        &cfg,
    )
    .unwrap();
    raw.write_all(&out).await.unwrap();
    let mut in_buf = BytesMut::with_capacity(128);
    let _ = raw.read_buf(&mut in_buf).await.unwrap();
    assert!(matches!(
        decode_packet_v(&mut in_buf, ProtocolVersion::V50, &cfg).unwrap(),
        Some(Packet::ConnAck(_))
    ));

    // Send PUBLISH(pid=7, qos=2) TWICE before PUBREL -> subscriber must only receive it ONCE!
    for dup in [false, true] {
        out.clear();
        encode_packet_v(
            &Packet::Publish(PublishPacket {
                dup,
                qos: CodecQoS::ExactlyOnce,
                retain: false,
                topic: "payments/tx".into(),
                packet_id: Some(7),
                payload: Bytes::from_static(b"tx-dedup"),
                properties: Properties::default(),
            }),
            ProtocolVersion::V50,
            &mut out,
            &cfg,
        )
        .unwrap();
        raw.write_all(&out).await.unwrap();
        loop {
            if let Some(pkt) = decode_packet_v(&mut in_buf, ProtocolVersion::V50, &cfg).unwrap() {
                assert!(matches!(pkt, Packet::PubRec(r) if r.packet_id == 7));
                break;
            }
            let _ = raw.read_buf(&mut in_buf).await.unwrap();
        }
    }

    // Complete handshake with PUBREL(7) -> expect PUBCOMP(7).
    out.clear();
    encode_packet_v(
        &Packet::PubRel(PubRelPacket::new(7)),
        ProtocolVersion::V50,
        &mut out,
        &cfg,
    )
    .unwrap();
    raw.write_all(&out).await.unwrap();
    loop {
        if let Some(pkt) = decode_packet_v(&mut in_buf, ProtocolVersion::V50, &cfg).unwrap() {
            assert!(matches!(pkt, Packet::PubComp(c) if c.packet_id == 7));
            break;
        }
        let _ = raw.read_buf(&mut in_buf).await.unwrap();
    }

    // Subscriber must receive "tx-dedup" exactly once.
    let first = wait_v5(&mut sub_el, Duration::from_secs(3), |i| match i {
        V5Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(first.payload.as_ref(), b"tx-dedup");

    let second = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            if let Ok(V5Event::Incoming(V5Incoming::Publish(p))) = sub_el.poll().await {
                return p;
            }
        }
    })
    .await;
    assert!(
        second.is_err(),
        "duplicate QoS 2 publish must not be delivered twice"
    );

    broker.stop().await;
}

#[tokio::test]
async fn persistent_session_offline_queue_and_expiry() {
    let broker = TestBroker::start().await;
    let mut events_rx = broker.event_bus.subscribe();

    // 1. Connect v5 client with clean_start=false and session_expiry=60s, subscribe, then disconnect.
    let mut opts1 = broker.v5_opts("persist-client");
    opts1.set_clean_start(false);
    opts1.set_connect_properties(ConnectProperties {
        session_expiry_interval: Some(60),
        ..ConnectProperties::default()
    });
    let (c1, mut el1) = V5Client::new(opts1, 16);
    let ack1 = wait_v5(&mut el1, Duration::from_secs(3), |i| match i {
        V5Incoming::ConnAck(a) => Some(a),
        _ => None,
    })
    .await;
    assert!(!ack1.session_present);

    c1.subscribe("alerts/#", V5QoS::AtLeastOnce).await.unwrap();
    wait_v5(&mut el1, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::SubAck(_)).then_some(())
    })
    .await;

    c1.disconnect().await.unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(400), async {
        while el1.poll().await.is_ok() {}
    })
    .await;
    drop(el1);
    drop(c1);

    // Wait until disconnect event confirms session persisted.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(BrokerEvent::ClientDisconnected {
                client_id,
                session_persisted: true,
                ..
            }) = events_rx.recv().await
                && client_id == "persist-client"
            {
                break;
            }
        }
    })
    .await
    .expect("session should be marked persisted");

    // 2. While client is offline, publish two QoS 1 messages.
    let (pub_c, mut pub_el) = V5Client::new(broker.v5_opts("persist-pub"), 16);
    wait_v5(&mut pub_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::ConnAck(_)).then_some(())
    })
    .await;
    for msg in ["offline-1", "offline-2"] {
        pub_c
            .publish("alerts/cpu", V5QoS::AtLeastOnce, false, msg)
            .await
            .unwrap();
        wait_v5(&mut pub_el, Duration::from_secs(3), |i| {
            matches!(i, V5Incoming::PubAck(_)).then_some(())
        })
        .await;
    }

    // 3. Reconnect with clean_start=false and short session_expiry=1s -> expect session_present=true & both messages!
    let mut opts2 = broker.v5_opts("persist-client");
    opts2.set_clean_start(false);
    opts2.set_connect_properties(ConnectProperties {
        session_expiry_interval: Some(1),
        ..ConnectProperties::default()
    });
    let (c2, mut el2) = V5Client::new(opts2, 16);
    let ack2 = wait_v5(&mut el2, Duration::from_secs(3), |i| match i {
        V5Incoming::ConnAck(a) => Some(a),
        _ => None,
    })
    .await;
    assert!(
        ack2.session_present,
        "reconnected persistent session must report session_present=true"
    );

    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while received.len() < 2 {
            if let V5Event::Incoming(V5Incoming::Publish(p)) = el2.poll().await.unwrap() {
                received.push(String::from_utf8(p.payload.to_vec()).unwrap());
            }
        }
    })
    .await
    .expect("should receive both offline messages on reconnect");
    assert_eq!(received, vec!["offline-1", "offline-2"]);

    // 4. Disconnect and wait >1s for session_expiry_interval=1 to expire -> next reconnect has session_present=false.
    c2.disconnect().await.unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(400), async {
        while el2.poll().await.is_ok() {}
    })
    .await;
    drop(el2);
    drop(c2);

    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if let Ok(BrokerEvent::SessionExpired { client_id }) = events_rx.recv().await
                && client_id == "persist-client"
            {
                break;
            }
        }
    })
    .await
    .expect("session should expire after 1 second");

    let mut opts3 = broker.v5_opts("persist-client");
    opts3.set_clean_start(false);
    let (_c3, mut el3) = V5Client::new(opts3, 16);
    let ack3 = wait_v5(&mut el3, Duration::from_secs(3), |i| match i {
        V5Incoming::ConnAck(a) => Some(a),
        _ => None,
    })
    .await;
    assert!(!ack3.session_present, "expired session must not be present");

    broker.stop().await;
}

#[tokio::test]
async fn shared_subscriptions_round_robin_delivery() {
    let broker = TestBroker::start().await;

    let (w1, mut el1) = V5Client::new(broker.v5_opts("worker-1"), 16);
    let (w2, mut el2) = V5Client::new(broker.v5_opts("worker-2"), 16);
    let (pub_c, mut pub_el) = V5Client::new(broker.v5_opts("job-pub"), 16);

    for el in [&mut el1, &mut el2, &mut pub_el] {
        wait_v5(el, Duration::from_secs(3), |i| {
            matches!(i, V5Incoming::ConnAck(_)).then_some(())
        })
        .await;
    }

    w1.subscribe("$share/workers/jobs/+", V5QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_v5(&mut el1, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::SubAck(_)).then_some(())
    })
    .await;

    w2.subscribe("$share/workers/jobs/+", V5QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_v5(&mut el2, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::SubAck(_)).then_some(())
    })
    .await;

    for i in 0..6 {
        pub_c
            .publish(
                format!("jobs/{i}"),
                V5QoS::AtLeastOnce,
                false,
                format!("job-{i}"),
            )
            .await
            .unwrap();
        wait_v5(&mut pub_el, Duration::from_secs(3), |inc| {
            matches!(inc, V5Incoming::PubAck(_)).then_some(())
        })
        .await;
    }

    let mut got1 = Vec::new();
    let mut got2 = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while got1.len() < 3 {
            if let V5Event::Incoming(V5Incoming::Publish(p)) = el1.poll().await.unwrap() {
                got1.push(String::from_utf8(p.payload.to_vec()).unwrap());
            }
        }
        while got2.len() < 3 {
            if let V5Event::Incoming(V5Incoming::Publish(p)) = el2.poll().await.unwrap() {
                got2.push(String::from_utf8(p.payload.to_vec()).unwrap());
            }
        }
    })
    .await
    .expect("both shared workers should receive 3 messages each");

    assert_eq!(got1.len(), 3);
    assert_eq!(got2.len(), 3);
    // Combined set must contain all 6 unique jobs with zero overlap.
    let mut combined: Vec<String> = got1.into_iter().chain(got2).collect();
    combined.sort();
    assert_eq!(
        combined,
        vec!["job-0", "job-1", "job-2", "job-3", "job-4", "job-5"]
    );

    broker.stop().await;
}

#[tokio::test]
async fn v5_topic_alias_and_message_expiry() {
    let broker = TestBroker::start().await;

    // Subscriber listens to alias/test
    let (sub, mut sub_el) = V5Client::new(broker.v5_opts("alias-sub"), 16);
    wait_v5(&mut sub_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::ConnAck(_)).then_some(())
    })
    .await;
    sub.subscribe("alias/test", V5QoS::AtLeastOnce)
        .await
        .unwrap();
    wait_v5(&mut sub_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::SubAck(_)).then_some(())
    })
    .await;

    // Raw v5 publisher registers Topic Alias 1, then publishes with empty topic + alias 1.
    let mut raw = TcpStream::connect(broker.addr).await.unwrap();
    let cfg = CodecConfig::default();
    let mut out = BytesMut::new();
    encode_packet_v(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "alias-pub".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        })),
        ProtocolVersion::V50,
        &mut out,
        &cfg,
    )
    .unwrap();
    raw.write_all(&out).await.unwrap();
    let mut in_buf = BytesMut::with_capacity(128);
    let _ = raw.read_buf(&mut in_buf).await.unwrap();
    let Some(Packet::ConnAck(ack)) =
        decode_packet_v(&mut in_buf, ProtocolVersion::V50, &cfg).unwrap()
    else {
        panic!("expected v5 CONNACK");
    };
    assert!(ack.properties.topic_alias_maximum.unwrap_or(0) >= 16);

    // 1st publish binds alias 1 -> "alias/test"
    out.clear();
    encode_packet_v(
        &Packet::Publish(PublishPacket {
            dup: false,
            qos: CodecQoS::AtMostOnce,
            retain: false,
            topic: "alias/test".into(),
            packet_id: None,
            payload: Bytes::from_static(b"first"),
            properties: Properties {
                topic_alias: Some(1),
                ..Properties::default()
            },
        }),
        ProtocolVersion::V50,
        &mut out,
        &cfg,
    )
    .unwrap();
    // 2nd publish uses empty topic + alias 1
    encode_packet_v(
        &Packet::Publish(PublishPacket {
            dup: false,
            qos: CodecQoS::AtMostOnce,
            retain: false,
            topic: String::new(),
            packet_id: None,
            payload: Bytes::from_static(b"second-via-alias"),
            properties: Properties {
                topic_alias: Some(1),
                ..Properties::default()
            },
        }),
        ProtocolVersion::V50,
        &mut out,
        &cfg,
    )
    .unwrap();
    raw.write_all(&out).await.unwrap();

    let mut msgs = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while msgs.len() < 2 {
            if let V5Event::Incoming(V5Incoming::Publish(p)) = sub_el.poll().await.unwrap() {
                assert_eq!(p.topic.as_ref(), b"alias/test");
                msgs.push(String::from_utf8(p.payload.to_vec()).unwrap());
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(msgs, vec!["first", "second-via-alias"]);

    // Message Expiry test on Retained messages:
    // Publish retained message with 1s expiry, wait 1.2s, verify new subscriber gets nothing!
    let (exp_pub, mut exp_el) = V5Client::new(broker.v5_opts("exp-pub"), 16);
    wait_v5(&mut exp_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::ConnAck(_)).then_some(())
    })
    .await;

    let short_props = PublishProperties {
        message_expiry_interval: Some(1),
        ..PublishProperties::default()
    };
    exp_pub
        .publish_with_properties(
            "exp/short",
            V5QoS::AtLeastOnce,
            true,
            "ephemeral",
            short_props,
        )
        .await
        .unwrap();
    wait_v5(&mut exp_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::PubAck(_)).then_some(())
    })
    .await;

    let long_props = PublishProperties {
        message_expiry_interval: Some(60),
        ..PublishProperties::default()
    };
    exp_pub
        .publish_with_properties("exp/long", V5QoS::AtLeastOnce, true, "durable", long_props)
        .await
        .unwrap();
    wait_v5(&mut exp_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::PubAck(_)).then_some(())
    })
    .await;

    tokio::time::sleep(Duration::from_millis(1200)).await;

    let (late_sub, mut late_el) = V5Client::new(broker.v5_opts("exp-late-sub"), 16);
    wait_v5(&mut late_el, Duration::from_secs(3), |i| {
        matches!(i, V5Incoming::ConnAck(_)).then_some(())
    })
    .await;
    late_sub
        .subscribe("exp/#", V5QoS::AtLeastOnce)
        .await
        .unwrap();

    let retained = wait_v5(&mut late_el, Duration::from_secs(3), |i| match i {
        V5Incoming::Publish(p) => Some(p),
        _ => None,
    })
    .await;
    assert_eq!(retained.topic.as_ref(), b"exp/long");
    assert_eq!(retained.payload.as_ref(), b"durable");
    let remaining_ttl = retained
        .properties
        .and_then(|p| p.message_expiry_interval)
        .expect("remaining message_expiry_interval must be present");
    assert!(remaining_ttl > 0 && remaining_ttl < 60);

    // Ensure expired "exp/short" was NOT delivered.
    let extra = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            if let Ok(V5Event::Incoming(V5Incoming::Publish(p))) = late_el.poll().await {
                return p;
            }
        }
    })
    .await;
    assert!(
        extra.is_err(),
        "expired retained message must not be delivered"
    );

    broker.stop().await;
}

#[tokio::test]
async fn basic_authentication_and_v5_cli_qos2() {
    let mut users = HashMap::new();
    users.insert("alice".into(), "s3cr3t".into());
    let broker = TestBroker::start_with_config(BrokerConfig {
        users,
        ..BrokerConfig::default()
    })
    .await;

    // 1. Wrong password over v5 must fail with BadUserNameOrPassword (0x86).
    let mut raw = TcpStream::connect(broker.addr).await.unwrap();
    let cfg = CodecConfig::default();
    let mut out = BytesMut::new();
    encode_packet_v(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "bad-auth".into(),
            last_will: None,
            username: Some("alice".into()),
            password: Some(Bytes::from_static(b"wrong")),
            properties: Properties::default(),
        })),
        ProtocolVersion::V50,
        &mut out,
        &cfg,
    )
    .unwrap();
    raw.write_all(&out).await.unwrap();
    let mut in_buf = BytesMut::with_capacity(64);
    let _ = raw.read_buf(&mut in_buf).await.unwrap();
    match decode_packet_v(&mut in_buf, ProtocolVersion::V50, &cfg).unwrap() {
        Some(Packet::ConnAck(ack)) => {
            assert_eq!(ack.reason_code, ReasonCode::BadUserNameOrPassword);
        }
        other => panic!("expected BadUserNameOrPassword CONNACK, got {other:?}"),
    }

    // 2. Correct credentials via built-in CLI sub & pub using MQTT 5.0 + QoS 2!
    let mut events_rx = broker.event_bus.subscribe();
    let port = broker.addr.port();

    let sub_task = tokio::spawn(run_sub(SubOptions {
        host: "127.0.0.1".into(),
        port,
        protocol: ProtocolVersion::V50,
        topic: "secure/data".into(),
        qos: CodecQoS::ExactlyOnce,
        client_id: Some("auth-sub".into()),
        username: Some("alice".into()),
        password: Some("s3cr3t".into()),
        tls: Default::default(),
        keep_alive: 15,
        count: Some(1),
    }));

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(BrokerEvent::ClientSubscribed { client_id, .. }) = events_rx.recv().await
                && client_id == "auth-sub"
            {
                break;
            }
        }
    })
    .await
    .expect("authenticated v5 sub should subscribe");

    run_pub(PubOptions {
        host: "127.0.0.1".into(),
        port,
        protocol: ProtocolVersion::V50,
        topic: "secure/data".into(),
        message: "classified".into(),
        qos: CodecQoS::ExactlyOnce,
        retain: false,
        client_id: Some("auth-pub".into()),
        username: Some("alice".into()),
        password: Some("s3cr3t".into()),
        tls: Default::default(),
        message_expiry: None,
        content_type: None,
        user_properties: Vec::new(),
    })
    .await
    .expect("authenticated v5 QoS 2 pub should succeed");

    tokio::time::timeout(Duration::from_secs(3), sub_task)
        .await
        .expect("auth sub should complete")
        .expect("sub task panicked")
        .expect("auth sub returned error");

    broker.stop().await;
}

#[tokio::test]
async fn optional_tls_listener_accepts_mqtt_v5_client() {
    // Generate self-signed localhost cert in memory (zero external files).
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = cert.cert.pem().into_bytes();
    let key_pem = cert.key_pair.serialize_pem().into_bytes();
    let cert_der: CertificateDer<'static> = cert.cert.der().clone();

    let broker = TestBroker::start_with_config(BrokerConfig {
        tls: Some(TlsConfig { cert_pem, key_pem }),
        ..BrokerConfig::default()
    })
    .await;

    // Connect a TLS client trusting the generated self-signed cert.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der).unwrap();
    let provider = rustls::crypto::ring::default_provider();
    let client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));

    let tcp = TcpStream::connect(broker.addr).await.unwrap();
    let server_name = ServerName::try_from("localhost").unwrap();
    let mut tls_stream = connector.connect(server_name, tcp).await.unwrap();

    let codec_cfg = CodecConfig::default();
    let mut out = BytesMut::new();
    encode_packet_v(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "tls-v5-client".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        })),
        ProtocolVersion::V50,
        &mut out,
        &codec_cfg,
    )
    .unwrap();
    tls_stream.write_all(&out).await.unwrap();

    let mut in_buf = BytesMut::with_capacity(128);
    let n = tls_stream.read_buf(&mut in_buf).await.unwrap();
    assert!(n > 0);
    match decode_packet_v(&mut in_buf, ProtocolVersion::V50, &codec_cfg).unwrap() {
        Some(Packet::ConnAck(ack)) => assert_eq!(ack.reason_code, ReasonCode::Success),
        other => panic!("expected v5 CONNACK over TLS, got {other:?}"),
    }

    broker.stop().await;
}
