use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use mqtt_broker::client::{PubOptions, SubOptions, run_pub, run_sub};
use mqtt_broker::{
    Acl, AclUserRule, BenchOptions, Broker, BrokerConfig, BrokerEvent, ClientTlsOptions, EventBus,
    TlsConfig, run_bench,
};
use mqtt_codec::{
    CodecConfig, ConnectPacket, LastWill, Packet, Properties, ProtocolVersion, PubAckPacket,
    PublishPacket, QoS, ReasonCode, SubAckCode, SubscribeFilter, SubscribePacket, decode_packet_v,
    encode_packet_v,
};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

struct TestBroker {
    addr: SocketAddr,
    ws_addr: Option<SocketAddr>,
    event_bus: EventBus,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<()>,
}

impl TestBroker {
    async fn start_with_config(mut config: BrokerConfig) -> Self {
        config.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        if config.ws_bind_addr.is_some() {
            config.ws_bind_addr = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
        }
        let broker = Broker::bind(config).await.expect("bind test broker");
        let addr = broker.local_addr();
        let ws_addr = broker.ws_local_addr();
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
            ws_addr,
            event_bus,
            shutdown_tx: Some(shutdown_tx),
            join,
        }
    }

    async fn start() -> Self {
        Self::start_with_config(BrokerConfig {
            sys_interval: None,
            ..BrokerConfig::default()
        })
        .await
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.join.await;
    }
}

async fn send_v5(stream: &mut TcpStream, pkt: &Packet) {
    let mut buf = BytesMut::new();
    encode_packet_v(pkt, ProtocolVersion::V50, &mut buf, &CodecConfig::default()).unwrap();
    stream.write_all(&buf).await.unwrap();
}

async fn recv_v5(stream: &mut TcpStream, buf: &mut BytesMut, timeout: Duration) -> Packet {
    tokio::time::timeout(timeout, async {
        loop {
            if let Some(pkt) =
                decode_packet_v(buf, ProtocolVersion::V50, &CodecConfig::default()).unwrap()
            {
                return pkt;
            }
            let n = stream.read_buf(buf).await.unwrap();
            assert!(n > 0, "unexpected EOF while waiting for v5 packet");
        }
    })
    .await
    .expect("timed out waiting for v5 packet")
}

async fn connect_v5(addr: SocketAddr, connect: ConnectPacket) -> (TcpStream, BytesMut, Packet) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let _ = stream.set_nodelay(true);
    send_v5(&mut stream, &Packet::Connect(Box::new(connect))).await;
    let mut buf = BytesMut::with_capacity(1024);
    let ack = recv_v5(&mut stream, &mut buf, Duration::from_secs(3)).await;
    (stream, buf, ack)
}

#[tokio::test]
async fn will_delay_interval_cancels_on_reconnect_and_fires_after_delay() {
    let broker = TestBroker::start().await;

    // Observer subscribes to wills/#
    let (mut obs, mut obs_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "will-obs".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;
    send_v5(
        &mut obs,
        &Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("wills/#", QoS::AtLeastOnce)],
            properties: Properties::default(),
        }),
    )
    .await;
    assert!(matches!(
        recv_v5(&mut obs, &mut obs_buf, Duration::from_secs(3)).await,
        Packet::SubAck(_)
    ));

    // Part A: Client connects with will_delay_interval = 2s & session_expiry = 30s,
    // disconnects abruptly, then reconnects after 300ms -> LWT MUST be cancelled!
    let make_connect = |msg: &'static [u8], delay: u32| ConnectPacket {
        protocol_version: ProtocolVersion::V50,
        clean_session: false,
        keep_alive: 30,
        client_id: "will-delayed-client".into(),
        last_will: Some(LastWill {
            topic: "wills/client".into(),
            message: Bytes::from_static(msg),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: Properties {
                will_delay_interval: Some(delay),
                ..Properties::default()
            },
        }),
        username: None,
        password: None,
        properties: Properties {
            session_expiry_interval: Some(30),
            ..Properties::default()
        },
    };

    let (c1, _, _) = connect_v5(broker.addr, make_connect(b"cancelled-will", 2)).await;
    drop(c1);
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Reconnect before 2s elapses, with a new will_delay = 1s.
    let (c2, _, ack2) = connect_v5(broker.addr, make_connect(b"fired-will", 1)).await;
    assert!(matches!(ack2, Packet::ConnAck(a) if a.session_present));

    // Verify "cancelled-will" never arrived during the next 400ms.
    let early = tokio::time::timeout(Duration::from_millis(400), obs.read_buf(&mut obs_buf)).await;
    assert!(
        early.is_err(),
        "reconnecting before will_delay must cancel LWT"
    );

    // Part B: Drop c2 abruptly and do NOT reconnect -> "fired-will" MUST arrive after ~1s!
    drop(c2);
    let too_soon =
        tokio::time::timeout(Duration::from_millis(400), obs.read_buf(&mut obs_buf)).await;
    assert!(too_soon.is_err(), "delayed LWT must not fire immediately");

    let pkt = recv_v5(&mut obs, &mut obs_buf, Duration::from_secs(3)).await;
    match pkt {
        Packet::Publish(p) => {
            assert_eq!(p.topic, "wills/client");
            assert_eq!(p.payload.as_ref(), b"fired-will");
        }
        other => panic!("expected delayed will PUBLISH, got {other:?}"),
    }

    broker.stop().await;
}

#[tokio::test]
async fn server_initiated_v5_disconnect_reason_codes() {
    let broker = TestBroker::start().await;

    // 1. Duplicate ClientID takeover -> old v5 client receives DISCONNECT(SessionTakenOver 0x8E)
    let (mut old_s, mut old_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "v5-takeover".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;

    let (mut new_s, mut new_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "v5-takeover".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;

    match recv_v5(&mut old_s, &mut old_buf, Duration::from_secs(3)).await {
        Packet::Disconnect(d) => assert_eq!(d.reason_code, ReasonCode::SessionTakenOver),
        other => panic!("expected DISCONNECT(SessionTakenOver), got {other:?}"),
    }

    // 2. KeepAlive timeout -> silent v5 client receives DISCONNECT(KeepAliveTimeout 0x8D)
    let (mut ka_s, mut ka_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 1,
            client_id: "v5-ka-timeout".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;

    match recv_v5(&mut ka_s, &mut ka_buf, Duration::from_secs(3)).await {
        Packet::Disconnect(d) => assert_eq!(d.reason_code, ReasonCode::KeepAliveTimeout),
        other => panic!("expected DISCONNECT(KeepAliveTimeout), got {other:?}"),
    }

    // 3. Broker graceful shutdown -> connected v5 client receives DISCONNECT(ServerShuttingDown 0x8B)
    let stop_fut = broker.stop();
    let recv_fut = recv_v5(&mut new_s, &mut new_buf, Duration::from_secs(3));
    let ((), disc_pkt) = tokio::join!(stop_fut, recv_fut);
    match disc_pkt {
        Packet::Disconnect(d) => assert_eq!(d.reason_code, ReasonCode::ServerShuttingDown),
        other => panic!("expected DISCONNECT(ServerShuttingDown), got {other:?}"),
    }
}

#[tokio::test]
async fn client_receive_maximum_flow_control_and_max_packet_size() {
    let broker = TestBroker::start().await;

    // Subscriber declares receive_maximum=1 and maximum_packet_size=64.
    let (mut sub, mut sub_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "fc-sub".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties {
                receive_maximum: Some(1),
                maximum_packet_size: Some(64),
                ..Properties::default()
            },
        },
    )
    .await;
    send_v5(
        &mut sub,
        &Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("fc/#", QoS::AtLeastOnce)],
            properties: Properties::default(),
        }),
    )
    .await;
    assert!(matches!(
        recv_v5(&mut sub, &mut sub_buf, Duration::from_secs(3)).await,
        Packet::SubAck(_)
    ));

    // Publisher sends: msg1 (small), oversized (200B -> skipped), msg2 (small).
    let (mut pub_s, mut pub_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "fc-pub".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;

    for (pid, payload) in [
        (1u16, Bytes::from_static(b"msg-1")),
        (2u16, Bytes::from(vec![b'Z'; 200])),
        (3u16, Bytes::from_static(b"msg-2")),
    ] {
        send_v5(
            &mut pub_s,
            &Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "fc/data".into(),
                packet_id: Some(pid),
                payload,
                properties: Properties::default(),
            }),
        )
        .await;
        assert!(matches!(
            recv_v5(&mut pub_s, &mut pub_buf, Duration::from_secs(3)).await,
            Packet::PubAck(a) if a.packet_id == pid
        ));
    }

    // Because receive_maximum == 1, ONLY msg-1 may arrive before subscriber sends PUBACK!
    let p1 = match recv_v5(&mut sub, &mut sub_buf, Duration::from_secs(3)).await {
        Packet::Publish(p) => p,
        other => panic!("expected first PUBLISH, got {other:?}"),
    };
    assert_eq!(p1.payload.as_ref(), b"msg-1");
    let pid1 = p1.packet_id.expect("QoS 1 must carry packet_id");

    // Confirm second message is held back while pid1 is unacknowledged.
    let held = tokio::time::timeout(Duration::from_millis(200), sub.read_buf(&mut sub_buf)).await;
    assert!(
        held.is_err(),
        "receive_maximum=1 must hold msg-2 until msg-1 is PUBACKed"
    );

    // Send PUBACK for msg-1 -> oversized is skipped, msg-2 is immediately released!
    send_v5(&mut sub, &Packet::PubAck(PubAckPacket::new(pid1))).await;
    let p2 = match recv_v5(&mut sub, &mut sub_buf, Duration::from_secs(3)).await {
        Packet::Publish(p) => p,
        other => panic!("expected msg-2 PUBLISH after PUBACK, got {other:?}"),
    };
    assert_eq!(p2.payload.as_ref(), b"msg-2");

    broker.stop().await;
}

#[tokio::test]
async fn payload_format_indicator_rejects_invalid_utf8() {
    let broker = TestBroker::start().await;
    let (mut s, mut buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "pfi-pub".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;

    send_v5(
        &mut s,
        &Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "utf8/only".into(),
            packet_id: Some(1),
            payload: Bytes::from_static(&[0xff, 0xfe, 0xfd]),
            properties: Properties {
                payload_format_indicator: Some(1),
                ..Properties::default()
            },
        }),
    )
    .await;

    match recv_v5(&mut s, &mut buf, Duration::from_secs(3)).await {
        Packet::PubAck(ack) => {
            assert_eq!(ack.packet_id, 1);
            assert_eq!(ack.reason_code, ReasonCode::PayloadFormatInvalid);
        }
        other => panic!("expected PUBACK(PayloadFormatInvalid), got {other:?}"),
    }

    broker.stop().await;
}

#[tokio::test]
async fn mqtt_over_websocket_v5_pubsub_and_tcp_interop() {
    let broker = TestBroker::start_with_config(BrokerConfig {
        ws_bind_addr: Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)),
        sys_interval: None,
        ..BrokerConfig::default()
    })
    .await;
    let ws_addr = broker.ws_addr.expect("ws_addr should be bound");

    // 1. Connect TCP v5 subscriber.
    let (mut tcp_sub, mut tcp_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "tcp-interop-sub".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;
    send_v5(
        &mut tcp_sub,
        &Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("ws/#", QoS::AtLeastOnce)],
            properties: Properties::default(),
        }),
    )
    .await;
    assert!(matches!(
        recv_v5(&mut tcp_sub, &mut tcp_buf, Duration::from_secs(3)).await,
        Packet::SubAck(_)
    ));

    // 2. Connect WebSocket v5 client requesting `Sec-WebSocket-Protocol: mqtt`.
    let mut req = format!("ws://{ws_addr}/mqtt")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("sec-websocket-protocol", "mqtt".parse().unwrap());
    let (mut ws, resp) = tokio_tungstenite::connect_async(req)
        .await
        .expect("WebSocket connect failed");
    assert_eq!(
        resp.headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("mqtt")
    );

    let cfg = CodecConfig::default();
    let mut frame_buf = BytesMut::new();
    encode_packet_v(
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "ws-v5-client".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        })),
        ProtocolVersion::V50,
        &mut frame_buf,
        &cfg,
    )
    .unwrap();
    ws.send(WsMessage::Binary(frame_buf.split().to_vec()))
        .await
        .unwrap();

    // Receive CONNACK over WebSocket binary frame.
    let mut ws_in = BytesMut::new();
    let connack_msg = ws.next().await.unwrap().unwrap();
    if let WsMessage::Binary(data) = connack_msg {
        ws_in.extend_from_slice(&data);
    } else {
        panic!("expected binary WS frame for CONNACK");
    }
    assert!(matches!(
        decode_packet_v(&mut ws_in, ProtocolVersion::V50, &cfg).unwrap(),
        Some(Packet::ConnAck(a)) if a.reason_code == ReasonCode::Success
    ));

    // Publish from WebSocket client -> TCP subscriber receives it!
    encode_packet_v(
        &Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "ws/hello".into(),
            packet_id: Some(9),
            payload: Bytes::from_static(b"from-browser-ws"),
            properties: Properties::default(),
        }),
        ProtocolVersion::V50,
        &mut frame_buf,
        &cfg,
    )
    .unwrap();
    ws.send(WsMessage::Binary(frame_buf.split().to_vec()))
        .await
        .unwrap();

    // WS client gets PUBACK(9)
    let ack_msg = ws.next().await.unwrap().unwrap();
    if let WsMessage::Binary(data) = ack_msg {
        ws_in.extend_from_slice(&data);
    }
    assert!(matches!(
        decode_packet_v(&mut ws_in, ProtocolVersion::V50, &cfg).unwrap(),
        Some(Packet::PubAck(a)) if a.packet_id == 9
    ));

    // TCP subscriber gets the message published over WebSocket!
    match recv_v5(&mut tcp_sub, &mut tcp_buf, Duration::from_secs(3)).await {
        Packet::Publish(p) => {
            assert_eq!(p.topic, "ws/hello");
            assert_eq!(p.payload.as_ref(), b"from-browser-ws");
        }
        other => panic!("expected TCP PUBLISH from WS client, got {other:?}"),
    }

    broker.stop().await;
}

#[tokio::test]
async fn topic_acl_enforces_publish_and_subscribe_rules() {
    let mut users = HashMap::new();
    users.insert("sensor".into(), "pass".into());

    let mut acl = Acl::new();
    acl.add_rule(
        "sensor",
        AclUserRule {
            publish: vec!["sensors/+/temp".into()],
            subscribe: vec!["commands/sensor/#".into()],
        },
    )
    .unwrap();

    let broker = TestBroker::start_with_config(BrokerConfig {
        users,
        acl,
        sys_interval: None,
        ..BrokerConfig::default()
    })
    .await;

    let (mut s, mut buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "acl-sensor".into(),
            last_will: None,
            username: Some("sensor".into()),
            password: Some(Bytes::from_static(b"pass")),
            properties: Properties::default(),
        },
    )
    .await;

    // Subscribe to one allowed filter and one forbidden filter.
    send_v5(
        &mut s,
        &Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![
                SubscribeFilter::new("commands/sensor/reboot", QoS::AtLeastOnce),
                SubscribeFilter::new("admin/#", QoS::AtLeastOnce),
            ],
            properties: Properties::default(),
        }),
    )
    .await;
    match recv_v5(&mut s, &mut buf, Duration::from_secs(3)).await {
        Packet::SubAck(ack) => {
            assert_eq!(
                ack.return_codes,
                vec![SubAckCode::SuccessQoS1, SubAckCode::NotAuthorized]
            );
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }

    // Forbidden publish -> PUBACK(NotAuthorized)
    send_v5(
        &mut s,
        &Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "admin/shutdown".into(),
            packet_id: Some(2),
            payload: Bytes::from_static(b"nope"),
            properties: Properties::default(),
        }),
    )
    .await;
    match recv_v5(&mut s, &mut buf, Duration::from_secs(3)).await {
        Packet::PubAck(ack) => {
            assert_eq!(ack.packet_id, 2);
            assert_eq!(ack.reason_code, ReasonCode::NotAuthorized);
        }
        other => panic!("expected PUBACK(NotAuthorized), got {other:?}"),
    }

    // Allowed publish -> PUBACK(NoMatchingSubscribers or Success, NOT NotAuthorized)
    send_v5(
        &mut s,
        &Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "sensors/room1/temp".into(),
            packet_id: Some(3),
            payload: Bytes::from_static(b"22.5"),
            properties: Properties::default(),
        }),
    )
    .await;
    match recv_v5(&mut s, &mut buf, Duration::from_secs(3)).await {
        Packet::PubAck(ack) => {
            assert_eq!(ack.packet_id, 3);
            assert_ne!(ack.reason_code, ReasonCode::NotAuthorized);
        }
        other => panic!("expected allowed PUBACK, got {other:?}"),
    }

    broker.stop().await;
}

#[tokio::test]
async fn sys_broker_metrics_published_and_isolated() {
    let broker = TestBroker::start_with_config(BrokerConfig {
        sys_interval: Some(Duration::from_secs(1)),
        ..BrokerConfig::default()
    })
    .await;

    let (mut sys_sub, mut sys_buf, _) = connect_v5(
        broker.addr,
        ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            keep_alive: 30,
            client_id: "sys-monitor".into(),
            last_will: None,
            username: None,
            password: None,
            properties: Properties::default(),
        },
    )
    .await;

    send_v5(
        &mut sys_sub,
        &Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("$SYS/broker/#", QoS::AtMostOnce)],
            properties: Properties::default(),
        }),
    )
    .await;

    let mut seen: HashMap<String, String> = HashMap::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !seen.contains_key("$SYS/broker/version")
            || !seen.contains_key("$SYS/broker/clients/connected")
        {
            if let Packet::Publish(p) =
                recv_v5(&mut sys_sub, &mut sys_buf, Duration::from_secs(2)).await
            {
                seen.insert(p.topic, String::from_utf8_lossy(&p.payload).into_owned());
            }
        }
    })
    .await
    .expect("should receive initial retained $SYS/broker/* metrics");

    assert_eq!(
        seen.get("$SYS/broker/version").map(String::as_str),
        Some(concat!("mqtt-in-rust ", env!("CARGO_PKG_VERSION")))
    );

    broker.stop().await;
}

#[tokio::test]
async fn builtin_bench_and_cli_tls_insecure_pub_sub() {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = cert.cert.pem().into_bytes();
    let key_pem = cert.key_pair.serialize_pem().into_bytes();

    let broker = TestBroker::start_with_config(BrokerConfig {
        tls: Some(TlsConfig { cert_pem, key_pem }),
        sys_interval: None,
        ..BrokerConfig::default()
    })
    .await;
    let port = broker.addr.port();

    let insecure_tls = ClientTlsOptions {
        enabled: true,
        ca_cert: None,
        insecure: true,
    };

    // 1. CLI pub/sub over TLS with --insecure and MQTT 5.0 properties.
    let mut events_rx = broker.event_bus.subscribe();
    let sub_tls = insecure_tls.clone();
    let sub_task = tokio::spawn(run_sub(SubOptions {
        host: "localhost".into(),
        port,
        protocol: ProtocolVersion::V50,
        topic: "tls/v1/test".into(),
        qos: QoS::AtLeastOnce,
        client_id: Some("tls-cli-sub".into()),
        username: None,
        password: None,
        tls: sub_tls,
        keep_alive: 15,
        count: Some(1),
    }));

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(BrokerEvent::ClientSubscribed { client_id, .. }) = events_rx.recv().await
                && client_id == "tls-cli-sub"
            {
                break;
            }
        }
    })
    .await
    .unwrap();

    run_pub(PubOptions {
        host: "localhost".into(),
        port,
        protocol: ProtocolVersion::V50,
        topic: "tls/v1/test".into(),
        message: r#"{"ok":true}"#.into(),
        qos: QoS::AtLeastOnce,
        retain: false,
        client_id: Some("tls-cli-pub".into()),
        username: None,
        password: None,
        tls: insecure_tls.clone(),
        message_expiry: Some(60),
        content_type: Some("application/json".into()),
        user_properties: vec![("env".into(), "test".into())],
    })
    .await
    .expect("TLS CLI pub should succeed");

    tokio::time::timeout(Duration::from_secs(3), sub_task)
        .await
        .unwrap()
        .unwrap()
        .expect("TLS CLI sub should exit after count=1");

    // 2. Concurrent built-in benchmark over TLS (4 clients x 50 QoS 1 messages = 200 msgs).
    let report = run_bench(BenchOptions {
        host: "localhost".into(),
        port,
        protocol: ProtocolVersion::V50,
        clients: 4,
        messages_per_client: 50,
        payload_size: 128,
        qos: QoS::AtLeastOnce,
        topic_prefix: "bench/tls".into(),
        username: None,
        password: None,
        tls: insecure_tls,
    })
    .await
    .expect("TLS benchmark should succeed");

    assert_eq!(report.total_messages, 200);
    assert_eq!(report.total_bytes, 200 * 128);
    assert!(report.msgs_per_sec > 0.0);
    assert!(report.avg_latency_ms.is_some());
    assert!(report.p95_latency_ms.is_some());

    broker.stop().await;
}
