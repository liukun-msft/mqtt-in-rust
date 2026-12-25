use mqtt_broker::{
    Broker, BrokerConfig, ReplayOptions, load_recording, run_replay, spawn_recorder,
};
use mqtt_codec::ProtocolVersion;
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;

#[tokio::test]
async fn record_and_replay_preserves_utf8_and_binary_payloads() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let capture_path = std::env::temp_dir().join(format!("mqtt-in-rust-capture-{unique}.jsonl"));

    // 1. Start Broker #1 with traffic recording enabled.
    let broker1 = Broker::bind(BrokerConfig {
        bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        ..BrokerConfig::default()
    })
    .await
    .unwrap();
    let addr1 = broker1.local_addr();
    let rec_handle = spawn_recorder(&broker1.event_bus(), capture_path.clone()).unwrap();
    let (stop1_tx, stop1_rx) = oneshot::channel();
    let join1 = tokio::spawn(async move {
        let _ = broker1
            .run(async {
                let _ = stop1_rx.await;
            })
            .await;
    });

    // Publish 2 messages: one JSON UTF-8 (QoS 1) and one arbitrary binary payload (QoS 2).
    let mut pub_opts = MqttOptions::new("rec-pub", "127.0.0.1", addr1.port());
    pub_opts.set_keep_alive(Duration::from_secs(30));
    let (pub_c, mut pub_el) = AsyncClient::new(pub_opts, 16);

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Event::Incoming(Incoming::ConnAck(_)) = pub_el.poll().await.unwrap() {
                break;
            }
        }
    })
    .await
    .unwrap();

    pub_c
        .publish("rec/json", QoS::AtLeastOnce, false, r#"{"seq":1}"#)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Event::Incoming(Incoming::PubAck(_)) = pub_el.poll().await.unwrap() {
                break;
            }
        }
    })
    .await
    .unwrap();

    let binary_payload: Vec<u8> = vec![0x00, 0xff, 0x10, 0x42, 0xfe];
    pub_c
        .publish("rec/bin", QoS::ExactlyOnce, false, binary_payload.clone())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Event::Incoming(Incoming::PubComp(_)) = pub_el.poll().await.unwrap() {
                break;
            }
        }
    })
    .await
    .unwrap();

    // Give recorder task a brief moment to flush before shutdown.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _ = stop1_tx.send(());
    let _ = join1.await;
    rec_handle.abort();

    let recorded = load_recording(&capture_path).unwrap();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].topic, "rec/json");
    assert_eq!(recorded[0].payload_utf8.as_deref(), Some(r#"{"seq":1}"#));
    assert_eq!(recorded[1].topic, "rec/bin");
    assert!(recorded[1].payload_utf8.is_none());
    assert_eq!(
        recorded[1].decode_payload().unwrap().as_ref(),
        &binary_payload
    );

    // 2. Start Broker #2, attach subscriber, and replay the JSONL capture via MQTT 5.0!
    let broker2 = Broker::bind(BrokerConfig {
        bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        ..BrokerConfig::default()
    })
    .await
    .unwrap();
    let addr2 = broker2.local_addr();
    let (stop2_tx, stop2_rx) = oneshot::channel();
    let join2 = tokio::spawn(async move {
        let _ = broker2
            .run(async {
                let _ = stop2_rx.await;
            })
            .await;
    });

    let mut sub_opts = MqttOptions::new("replay-sub", "127.0.0.1", addr2.port());
    sub_opts.set_keep_alive(Duration::from_secs(30));
    let (sub_c, mut sub_el) = AsyncClient::new(sub_opts, 16);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Event::Incoming(Incoming::ConnAck(_)) = sub_el.poll().await.unwrap() {
                break;
            }
        }
    })
    .await
    .unwrap();
    sub_c.subscribe("rec/#", QoS::ExactlyOnce).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Event::Incoming(Incoming::SubAck(_)) = sub_el.poll().await.unwrap() {
                break;
            }
        }
    })
    .await
    .unwrap();

    let replayed = run_replay(ReplayOptions {
        file: capture_path.clone(),
        host: "127.0.0.1".into(),
        port: addr2.port(),
        protocol: ProtocolVersion::V50,
        speed: 1.0,
        no_delay: true,
        repeat: false,
        client_id: Some("replayer".into()),
        username: None,
        password: None,
        tls: Default::default(),
    })
    .await
    .unwrap();
    assert_eq!(replayed, 2);

    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while received.len() < 2 {
            if let Event::Incoming(Incoming::Publish(p)) = sub_el.poll().await.unwrap() {
                received.push((p.topic, p.payload.to_vec()));
            }
        }
    })
    .await
    .unwrap();

    assert_eq!(
        received,
        vec![
            ("rec/json".to_owned(), br#"{"seq":1}"#.to_vec()),
            ("rec/bin".to_owned(), binary_payload),
        ]
    );

    let _ = stop2_tx.send(());
    let _ = join2.await;
    let _ = std::fs::remove_file(&capture_path);
}
