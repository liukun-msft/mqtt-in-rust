use crate::*;
use bytes::{Bytes, BytesMut};
use proptest::prelude::*;

fn roundtrip_v(packet: &Packet, version: ProtocolVersion) -> Packet {
    let config = CodecConfig::default();
    let mut buf = BytesMut::new();
    encode_packet_v(packet, version, &mut buf, &config).expect("encode should succeed");
    let decoded = decode_packet_v(&mut buf, version, &config)
        .expect("decode should succeed")
        .expect("packet should be complete");
    assert!(buf.is_empty(), "all encoded bytes should be consumed");
    decoded
}

fn roundtrip(packet: &Packet) -> Packet {
    roundtrip_v(packet, ProtocolVersion::V311)
}

#[test]
fn roundtrip_all_14_v311_packet_types() {
    let packets = vec![
        Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V311,
            clean_session: true,
            keep_alive: 60,
            client_id: "client-1".into(),
            last_will: Some(LastWill {
                topic: "clients/client-1/status".into(),
                message: Bytes::from_static(b"offline"),
                qos: QoS::AtLeastOnce,
                retain: true,
                properties: Properties::default(),
            }),
            username: Some("alice".into()),
            password: Some(Bytes::from_static(b"\x00secret\xff")),
            properties: Properties::default(),
        })),
        Packet::ConnAck(ConnAckPacket::accepted(true)),
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: true,
            topic: "sensors/room1/temp".into(),
            packet_id: None,
            payload: Bytes::from_static(b"23.5"),
            properties: Properties::default(),
        }),
        Packet::Publish(PublishPacket {
            dup: true,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "sensors/room1/temp".into(),
            packet_id: Some(42),
            payload: Bytes::from_static(b"24.0"),
            properties: Properties::default(),
        }),
        Packet::PubAck(PubAckPacket::new(1)),
        Packet::PubRec(PubRecPacket::new(2)),
        Packet::PubRel(PubRelPacket::new(3)),
        Packet::PubComp(PubCompPacket::new(4)),
        Packet::Subscribe(SubscribePacket {
            packet_id: 10,
            filters: vec![
                SubscribeFilter::new("sensors/+/temp", QoS::AtMostOnce),
                SubscribeFilter::new("alerts/#", QoS::AtLeastOnce),
            ],
            properties: Properties::default(),
        }),
        Packet::SubAck(SubAckPacket {
            packet_id: 10,
            return_codes: vec![
                SubAckCode::SuccessQoS0,
                SubAckCode::SuccessQoS1,
                SubAckCode::SuccessQoS2,
                SubAckCode::Failure,
            ],
            properties: Properties::default(),
        }),
        Packet::Unsubscribe(UnsubscribePacket {
            packet_id: 11,
            filters: vec!["sensors/+/temp".into(), "alerts/#".into()],
            properties: Properties::default(),
        }),
        Packet::UnsubAck(UnsubAckPacket {
            packet_id: 11,
            reason_codes: Vec::new(),
            properties: Properties::default(),
        }),
        Packet::PingReq,
        Packet::PingResp,
        Packet::Disconnect(DisconnectPacket::default()),
    ];

    for pkt in packets {
        assert_eq!(roundtrip(&pkt), pkt);
    }
}

#[test]
fn roundtrip_all_15_v50_packet_types_with_properties() {
    let rich_connect_props = Properties {
        session_expiry_interval: Some(3600),
        receive_maximum: Some(64),
        maximum_packet_size: Some(65536),
        topic_alias_maximum: Some(16),
        request_response_information: Some(1),
        request_problem_information: Some(1),
        user_properties: vec![
            ("env".into(), "dev".into()),
            ("app".into(), "sensor".into()),
        ],
        authentication_method: Some("SCRAM".into()),
        authentication_data: Some(Bytes::from_static(b"challenge")),
        ..Properties::default()
    };

    let will_props = Properties {
        will_delay_interval: Some(10),
        payload_format_indicator: Some(1),
        message_expiry_interval: Some(120),
        content_type: Some("text/plain".into()),
        response_topic: Some("reply/will".into()),
        correlation_data: Some(Bytes::from_static(b"corr-1")),
        user_properties: vec![("will".into(), "yes".into())],
        ..Properties::default()
    };

    let connack_props = Properties {
        session_expiry_interval: Some(3600),
        receive_maximum: Some(128),
        maximum_qos: Some(1),
        retain_available: Some(1),
        maximum_packet_size: Some(1_048_576),
        assigned_client_identifier: Some("auto-99".into()),
        topic_alias_maximum: Some(32),
        reason_string: Some("welcome".into()),
        wildcard_subscription_available: Some(1),
        subscription_identifier_available: Some(1),
        shared_subscription_available: Some(1),
        server_keep_alive: Some(45),
        response_information: Some("resp/info".into()),
        server_reference: Some("mqtt.local".into()),
        user_properties: vec![("broker".into(), "mqtt-in-rust".into())],
        ..Properties::default()
    };

    let publish_props = Properties {
        payload_format_indicator: Some(1),
        message_expiry_interval: Some(30),
        topic_alias: Some(3),
        response_topic: Some("resp/topic".into()),
        correlation_data: Some(Bytes::from_static(b"\x01\x02\x03")),
        subscription_identifiers: vec![7, 300],
        content_type: Some("application/json".into()),
        user_properties: vec![("trace".into(), "abc".into())],
        ..Properties::default()
    };

    let packets = vec![
        Packet::Connect(Box::new(ConnectPacket {
            protocol_version: ProtocolVersion::V50,
            clean_session: false,
            keep_alive: 30,
            client_id: "v5-client".into(),
            last_will: Some(LastWill {
                topic: "v5/will".into(),
                message: Bytes::from_static(b"gone"),
                qos: QoS::ExactlyOnce,
                retain: true,
                properties: will_props,
            }),
            username: None,
            password: Some(Bytes::from_static(b"token-only-v5")),
            properties: rich_connect_props,
        })),
        Packet::ConnAck(ConnAckPacket {
            session_present: true,
            return_code: ConnectReturnCode::Accepted,
            reason_code: ReasonCode::Success,
            properties: connack_props,
        }),
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: true,
            topic: String::new(),
            packet_id: Some(77),
            payload: Bytes::from_static(b"{\"ok\":true}"),
            properties: publish_props,
        }),
        Packet::PubAck(PubAckPacket {
            packet_id: 1,
            reason_code: ReasonCode::NoMatchingSubscribers,
            properties: Properties {
                reason_string: Some("nobody listening".into()),
                ..Properties::default()
            },
        }),
        Packet::PubRec(PubRecPacket {
            packet_id: 2,
            reason_code: ReasonCode::Success,
            properties: Properties::default(),
        }),
        Packet::PubRel(PubRelPacket {
            packet_id: 3,
            reason_code: ReasonCode::PacketIdentifierNotFound,
            properties: Properties::default(),
        }),
        Packet::PubComp(PubCompPacket {
            packet_id: 4,
            reason_code: ReasonCode::Success,
            properties: Properties {
                user_properties: vec![("done".into(), "1".into())],
                ..Properties::default()
            },
        }),
        Packet::Subscribe(SubscribePacket {
            packet_id: 10,
            filters: vec![
                SubscribeFilter {
                    filter: "$share/workers/jobs/+".into(),
                    qos: QoS::ExactlyOnce,
                    no_local: true,
                    retain_as_published: true,
                    retain_handling: RetainHandling::SendAtSubscribeIfNew,
                },
                SubscribeFilter {
                    filter: "logs/#".into(),
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: RetainHandling::DoNotSend,
                },
            ],
            properties: Properties {
                subscription_identifiers: vec![42],
                ..Properties::default()
            },
        }),
        Packet::SubAck(SubAckPacket {
            packet_id: 10,
            return_codes: vec![SubAckCode::SuccessQoS2, SubAckCode::NotAuthorized],
            properties: Properties {
                reason_string: Some("partial".into()),
                ..Properties::default()
            },
        }),
        Packet::Unsubscribe(UnsubscribePacket {
            packet_id: 11,
            filters: vec!["$share/workers/jobs/+".into()],
            properties: Properties {
                user_properties: vec![("k".into(), "v".into())],
                ..Properties::default()
            },
        }),
        Packet::UnsubAck(UnsubAckPacket {
            packet_id: 11,
            reason_codes: vec![ReasonCode::Success, ReasonCode::NoSubscriptionExisted],
            properties: Properties::default(),
        }),
        Packet::PingReq,
        Packet::PingResp,
        Packet::Disconnect(DisconnectPacket {
            reason_code: ReasonCode::DisconnectWithWillMessage,
            properties: Properties {
                session_expiry_interval: Some(60),
                reason_string: Some("restarting".into()),
                ..Properties::default()
            },
        }),
        Packet::Auth(AuthPacket {
            reason_code: ReasonCode::ContinueAuthentication,
            properties: Properties {
                authentication_method: Some("SCRAM".into()),
                authentication_data: Some(Bytes::from_static(b"step2")),
                ..Properties::default()
            },
        }),
    ];

    for pkt in packets {
        assert_eq!(roundtrip_v(&pkt, ProtocolVersion::V50), pkt);
    }

    // Verify CONNECT auto-negotiation: default decode_packet() detects v5.0 CONNECT.
    let v5_connect = Packet::Connect(Box::new(ConnectPacket {
        protocol_version: ProtocolVersion::V50,
        clean_session: true,
        keep_alive: 15,
        client_id: "auto-detect".into(),
        last_will: None,
        username: None,
        password: None,
        properties: Properties {
            session_expiry_interval: Some(120),
            ..Properties::default()
        },
    }));
    let mut buf = BytesMut::new();
    encode_packet(&v5_connect, &mut buf, &CodecConfig::default()).unwrap();
    let decoded = decode_packet(&mut buf, &CodecConfig::default())
        .unwrap()
        .unwrap();
    assert_eq!(decoded, v5_connect);
}

#[test]
fn streaming_byte_by_byte_decode() {
    let pkt = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "a/b/c".into(),
        packet_id: Some(99),
        payload: Bytes::from(vec![b'x'; 200]),
        properties: Properties::default(),
    });
    let config = CodecConfig::default();
    let mut encoded = BytesMut::new();
    encode_packet(&pkt, &mut encoded, &config).unwrap();

    let mut incoming = BytesMut::new();
    for (i, &byte) in encoded.iter().enumerate() {
        incoming.extend_from_slice(&[byte]);
        let res = decode_packet(&mut incoming, &config).unwrap();
        if i + 1 < encoded.len() {
            assert!(res.is_none(), "should wait for full packet at byte {i}");
        } else {
            assert_eq!(res, Some(pkt.clone()));
            assert!(incoming.is_empty());
        }
    }
}

#[test]
fn remaining_length_boundaries_and_overflow() {
    for &val in &[
        0usize,
        1,
        127,
        128,
        16_383,
        16_384,
        2_097_151,
        2_097_152,
        MAX_REMAINING_LENGTH,
    ] {
        let mut buf = BytesMut::new();
        encode_remaining_length(val, &mut buf).unwrap();
        let (decoded, len) = decode_remaining_length(&buf).unwrap().unwrap();
        assert_eq!(decoded, val);
        assert_eq!(len, buf.len());
        assert_eq!(len, remaining_length_size(val).unwrap());
    }

    assert_eq!(
        decode_remaining_length(&[0x80, 0x80, 0x80, 0x80, 0x01]),
        Err(CodecError::MalformedRemainingLength)
    );
    assert_eq!(
        decode_remaining_length(&[0x80, 0x00]),
        Err(CodecError::MalformedRemainingLength)
    );
    let mut buf = BytesMut::new();
    assert_eq!(
        encode_remaining_length(MAX_REMAINING_LENGTH + 1, &mut buf),
        Err(CodecError::MalformedRemainingLength)
    );
}

#[test]
fn enforces_max_packet_size_on_decode_and_encode() {
    let small_config = CodecConfig::with_max_packet_size(16);
    let pkt = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: "sensors/temp".into(),
        packet_id: None,
        payload: Bytes::from_static(b"0123456789"),
        properties: Properties::default(),
    });

    let mut dst = BytesMut::new();
    assert!(matches!(
        encode_packet(&pkt, &mut dst, &small_config),
        Err(CodecError::PacketTooLarge { .. })
    ));
    assert!(dst.is_empty(), "failed encode must not mutate dst");

    encode_packet(&pkt, &mut dst, &CodecConfig::default()).unwrap();
    let mut header_only = BytesMut::from(&dst[..2]);
    assert!(matches!(
        decode_packet(&mut header_only, &small_config),
        Err(CodecError::PacketTooLarge { .. })
    ));
}

#[test]
fn rejects_malformed_packets_v311_and_v50() {
    let config = CodecConfig::default();

    let mut buf = BytesMut::from(&[0x00u8, 0x00][..]);
    assert!(matches!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidPacketType(0))
    ));
    let mut buf = BytesMut::from(&[0xf0u8, 0x00][..]);
    assert!(matches!(
        decode_packet_v(&mut buf, ProtocolVersion::V311, &config),
        Err(CodecError::InvalidPacketType(15))
    ));

    let mut buf = BytesMut::from(&[0x80u8, 0x00][..]);
    assert!(matches!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidHeaderFlags {
            packet_type: PacketType::Subscribe,
            flags: 0
        })
    ));

    let mut buf = BytesMut::from(&[0x38u8, 0x03, 0x00, 0x01, b'a'][..]);
    assert!(matches!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidHeaderFlags {
            packet_type: PacketType::Publish,
            ..
        })
    ));

    let mut buf = BytesMut::from(&[0x36u8, 0x03, 0x00, 0x01, b'a'][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidQoS(3))
    );

    let mut buf = BytesMut::from(&[0xc0u8, 0x01, 0x00][..]);
    assert!(matches!(
        decode_packet(&mut buf, &config),
        Err(CodecError::TrailingBytes {
            packet_type: PacketType::PingReq,
            remaining: 1
        })
    ));

    let mut buf = BytesMut::from(&[0x40u8, 0x02, 0x00, 0x00][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::ZeroPacketId)
    );

    let mut buf = BytesMut::from(&[0x30u8, 0x04, 0x00, 0x02, 0xff, 0xfe][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidUtf8)
    );
    let mut buf = BytesMut::from(&[0x30u8, 0x05, 0x00, 0x03, b'a', 0x00, b'b'][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidUtf8)
    );

    let mut buf = BytesMut::from(
        &[
            0x10u8, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x01, 0x00, 0x3c, 0x00, 0x00,
        ][..],
    );
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidConnectFlags(0x01))
    );

    let mut buf = BytesMut::from(
        &[
            0x10u8, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x42, 0x00, 0x3c, 0x00, 0x00,
        ][..],
    );
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidConnectFlags(0x42))
    );

    let mut buf = BytesMut::from(
        &[
            0x10u8, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x06, 0x02, 0x00, 0x3c, 0x00, 0x00,
        ][..],
    );
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::UnsupportedProtocolVersion(6))
    );

    // MQTT 5.0 duplicate property (two session_expiry_interval 0x11)
    let mut buf = BytesMut::from(
        &[
            0x20u8, 0x0d, 0x00, 0x00, 0x0a, 0x11, 0, 0, 0, 1, 0x11, 0, 0, 0, 2,
        ][..],
    );
    assert_eq!(
        decode_packet_v(&mut buf, ProtocolVersion::V50, &config),
        Err(CodecError::DuplicateProperty(0x11))
    );

    // MQTT 5.0 invalid property id (0x7f)
    let mut buf = BytesMut::from(&[0x20u8, 0x04, 0x00, 0x00, 0x01, 0x7f][..]);
    assert_eq!(
        decode_packet_v(&mut buf, ProtocolVersion::V50, &config),
        Err(CodecError::InvalidPropertyId(0x7f))
    );

    // MQTT 5.0 topic_alias == 0 is invalid
    let mut buf = BytesMut::from(&[0x30u8, 0x07, 0x00, 0x01, b'a', 0x03, 0x23, 0x00, 0x00][..]);
    assert_eq!(
        decode_packet_v(&mut buf, ProtocolVersion::V50, &config),
        Err(CodecError::InvalidPropertyValue { id: 0x23 })
    );

    // MQTT 5.0 SUBSCRIBE reserved option bits set
    let mut buf = BytesMut::from(&[0x82u8, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, b'a', 0x40][..]);
    assert_eq!(
        decode_packet_v(&mut buf, ProtocolVersion::V50, &config),
        Err(CodecError::InvalidSubscriptionOptions(0x40))
    );

    // MQTT 5.0 PUBLISH empty topic without topic_alias is rejected
    let mut buf = BytesMut::from(&[0x30u8, 0x03, 0x00, 0x00, 0x00][..]);
    assert!(matches!(
        decode_packet_v(&mut buf, ProtocolVersion::V50, &config),
        Err(CodecError::InvalidTopicName(_))
    ));
}

#[test]
fn topic_validation_shared_subscriptions_and_matching() {
    for ok in ["a", "a/b/c", "/", "/a", "a/", "$SYS/broker/clients"] {
        assert!(validate_topic_name(ok).is_ok(), "{ok:?} should be valid");
    }
    for bad in ["", "+", "#", "a/+/b", "a/#", "a\0b"] {
        assert!(
            validate_topic_name(bad).is_err(),
            "{bad:?} should be invalid"
        );
    }

    for ok in [
        "#",
        "+",
        "+/+",
        "/+",
        "a/#",
        "a/+/c/#",
        "$SYS/#",
        "$share/workers/jobs/+",
        "$share/group1/#",
    ] {
        assert!(validate_topic_filter(ok).is_ok(), "{ok:?} should be valid");
    }
    for bad in [
        "",
        "#/a",
        "a/#/b",
        "a#",
        "a+",
        "+a",
        "sport/tennis#",
        "a/b+c",
        "a\0b",
        "$share/",
        "$share/group",
        "$share/group/",
        "$share//a",
        "$share/g+1/a",
        "$share/g#1/a",
        "$share/group/a/#/b",
    ] {
        assert!(
            validate_topic_filter(bad).is_err(),
            "{bad:?} should be invalid"
        );
    }

    assert_eq!(
        parse_shared_filter("$share/workers/jobs/+"),
        Some(("workers", "jobs/+"))
    );
    assert_eq!(parse_shared_filter("jobs/+"), None);

    assert!(topic_matches("$share/workers/jobs/+", "jobs/42"));
    assert!(!topic_matches("$share/workers/#", "$SYS/uptime"));
    assert!(topic_matches(
        "sport/tennis/player1/#",
        "sport/tennis/player1"
    ));
    assert!(!topic_matches("#", "$SYS/broker/uptime"));
    assert!(topic_matches("$SYS/#", "$SYS/broker/uptime"));
}

fn arb_qos() -> impl Strategy<Value = QoS> {
    prop_oneof![
        Just(QoS::AtMostOnce),
        Just(QoS::AtLeastOnce),
        Just(QoS::ExactlyOnce),
    ]
}

fn arb_topic_segment() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9_-]{0,8}"
}

fn arb_topic_name() -> impl Strategy<Value = String> {
    prop::collection::vec(arb_topic_segment(), 1..=5)
        .prop_map(|parts| parts.join("/"))
        .prop_filter("non-empty topic", |s| !s.is_empty())
}

fn arb_topic_filter() -> impl Strategy<Value = String> {
    let mid_segment = prop_oneof![arb_topic_segment(), Just("+".to_string())];
    (prop::collection::vec(mid_segment, 1..=4), any::<bool>())
        .prop_map(|(mut parts, add_hash)| {
            if add_hash {
                parts.push("#".to_string());
            }
            parts.join("/")
        })
        .prop_filter("non-empty filter", |s| !s.is_empty())
}

fn arb_safe_string() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9_.:/-]{0,20}"
}

fn arb_v5_properties() -> impl Strategy<Value = Properties> {
    (
        prop::option::of(0u32..10000),
        prop::option::of(arb_safe_string()),
        prop::option::of(1u16..100),
        prop::collection::vec((arb_safe_string(), arb_safe_string()), 0..3),
    )
        .prop_map(
            |(message_expiry_interval, content_type, topic_alias, user_properties)| Properties {
                message_expiry_interval,
                content_type,
                topic_alias,
                user_properties,
                ..Properties::default()
            },
        )
}

fn arb_v311_packet() -> impl Strategy<Value = Packet> {
    let connect = (
        any::<bool>(),
        any::<u16>(),
        arb_safe_string(),
        prop::option::of((
            arb_topic_name(),
            prop::collection::vec(any::<u8>(), 0..32),
            arb_qos(),
            any::<bool>(),
        )),
        prop::option::of((
            arb_safe_string(),
            prop::option::of(prop::collection::vec(any::<u8>(), 0..32)),
        )),
    )
        .prop_map(|(clean_session, keep_alive, client_id, will, creds)| {
            let last_will = will.map(|(topic, message, qos, retain)| LastWill {
                topic,
                message: Bytes::from(message),
                qos,
                retain,
                properties: Properties::default(),
            });
            let (username, password) = match creds {
                Some((u, p)) => (Some(u), p.map(Bytes::from)),
                None => (None, None),
            };
            Packet::Connect(Box::new(ConnectPacket {
                protocol_version: ProtocolVersion::V311,
                clean_session,
                keep_alive,
                client_id,
                last_will,
                username,
                password,
                properties: Properties::default(),
            }))
        });

    let connack = (
        any::<bool>(),
        prop_oneof![
            Just(ConnectReturnCode::Accepted),
            Just(ConnectReturnCode::UnacceptableProtocolVersion),
            Just(ConnectReturnCode::IdentifierRejected),
            Just(ConnectReturnCode::ServerUnavailable),
            Just(ConnectReturnCode::BadUserNameOrPassword),
            Just(ConnectReturnCode::NotAuthorized),
        ],
    )
        .prop_map(|(sp, return_code)| {
            let session_present = return_code == ConnectReturnCode::Accepted && sp;
            Packet::ConnAck(ConnAckPacket::from_return_code(
                session_present,
                return_code,
            ))
        });

    let publish = (
        any::<bool>(),
        arb_qos(),
        any::<bool>(),
        arb_topic_name(),
        1u16..=u16::MAX,
        prop::collection::vec(any::<u8>(), 0..128),
    )
        .prop_map(|(dup_raw, qos, retain, topic, pid, payload)| {
            let (dup, packet_id) = if qos == QoS::AtMostOnce {
                (false, None)
            } else {
                (dup_raw, Some(pid))
            };
            Packet::Publish(PublishPacket {
                dup,
                qos,
                retain,
                topic,
                packet_id,
                payload: Bytes::from(payload),
                properties: Properties::default(),
            })
        });

    let subscribe = (
        1u16..=u16::MAX,
        prop::collection::vec((arb_topic_filter(), arb_qos()), 1..=4),
    )
        .prop_map(|(packet_id, pairs)| {
            Packet::Subscribe(SubscribePacket {
                packet_id,
                filters: pairs
                    .into_iter()
                    .map(|(filter, qos)| SubscribeFilter::new(filter, qos))
                    .collect(),
                properties: Properties::default(),
            })
        });

    let suback = (
        1u16..=u16::MAX,
        prop::collection::vec(
            prop_oneof![
                Just(SubAckCode::SuccessQoS0),
                Just(SubAckCode::SuccessQoS1),
                Just(SubAckCode::SuccessQoS2),
                Just(SubAckCode::Failure),
            ],
            1..=4,
        ),
    )
        .prop_map(|(packet_id, return_codes)| {
            Packet::SubAck(SubAckPacket {
                packet_id,
                return_codes,
                properties: Properties::default(),
            })
        });

    let unsubscribe = (
        1u16..=u16::MAX,
        prop::collection::vec(arb_topic_filter(), 1..=4),
    )
        .prop_map(|(packet_id, filters)| {
            Packet::Unsubscribe(UnsubscribePacket {
                packet_id,
                filters,
                properties: Properties::default(),
            })
        });

    prop_oneof![
        connect,
        connack,
        publish,
        (1u16..=u16::MAX).prop_map(|id| Packet::PubAck(PubAckPacket::new(id))),
        (1u16..=u16::MAX).prop_map(|id| Packet::PubRec(PubRecPacket::new(id))),
        (1u16..=u16::MAX).prop_map(|id| Packet::PubRel(PubRelPacket::new(id))),
        (1u16..=u16::MAX).prop_map(|id| Packet::PubComp(PubCompPacket::new(id))),
        subscribe,
        suback,
        unsubscribe,
        (1u16..=u16::MAX).prop_map(|packet_id| Packet::UnsubAck(UnsubAckPacket {
            packet_id,
            reason_codes: Vec::new(),
            properties: Properties::default(),
        })),
        Just(Packet::PingReq),
        Just(Packet::PingResp),
        Just(Packet::Disconnect(DisconnectPacket::default())),
    ]
}

fn arb_v50_packet() -> impl Strategy<Value = Packet> {
    let publish = (
        any::<bool>(),
        arb_qos(),
        any::<bool>(),
        arb_topic_name(),
        1u16..=u16::MAX,
        prop::collection::vec(any::<u8>(), 0..128),
        arb_v5_properties(),
    )
        .prop_map(|(dup_raw, qos, retain, topic, pid, payload, properties)| {
            let (dup, packet_id) = if qos == QoS::AtMostOnce {
                (false, None)
            } else {
                (dup_raw, Some(pid))
            };
            Packet::Publish(PublishPacket {
                dup,
                qos,
                retain,
                topic,
                packet_id,
                payload: Bytes::from(payload),
                properties,
            })
        });

    let subscribe = (
        1u16..=u16::MAX,
        prop::collection::vec(
            (
                arb_topic_filter(),
                arb_qos(),
                any::<bool>(),
                any::<bool>(),
                prop_oneof![
                    Just(RetainHandling::SendAtSubscribe),
                    Just(RetainHandling::SendAtSubscribeIfNew),
                    Just(RetainHandling::DoNotSend),
                ],
            ),
            1..=4,
        ),
    )
        .prop_map(|(packet_id, items)| {
            Packet::Subscribe(SubscribePacket {
                packet_id,
                filters: items
                    .into_iter()
                    .map(
                        |(filter, qos, no_local, retain_as_published, retain_handling)| {
                            SubscribeFilter {
                                filter,
                                qos,
                                no_local,
                                retain_as_published,
                                retain_handling,
                            }
                        },
                    )
                    .collect(),
                properties: Properties::default(),
            })
        });

    let unsuback = (
        1u16..=u16::MAX,
        prop::collection::vec(
            prop_oneof![
                Just(ReasonCode::Success),
                Just(ReasonCode::NoSubscriptionExisted),
                Just(ReasonCode::NotAuthorized),
            ],
            1..=4,
        ),
    )
        .prop_map(|(packet_id, reason_codes)| {
            Packet::UnsubAck(UnsubAckPacket {
                packet_id,
                reason_codes,
                properties: Properties::default(),
            })
        });

    let disconnect = (
        prop_oneof![
            Just(ReasonCode::Success),
            Just(ReasonCode::DisconnectWithWillMessage),
            Just(ReasonCode::SessionTakenOver),
        ],
        prop::option::of(0u32..3600),
    )
        .prop_map(|(reason_code, session_expiry_interval)| {
            Packet::Disconnect(DisconnectPacket {
                reason_code,
                properties: Properties {
                    session_expiry_interval,
                    ..Properties::default()
                },
            })
        });

    let auth = (
        prop_oneof![
            Just(ReasonCode::Success),
            Just(ReasonCode::ContinueAuthentication),
            Just(ReasonCode::ReAuthenticate),
        ],
        prop::option::of(arb_safe_string()),
    )
        .prop_map(|(reason_code, authentication_method)| {
            Packet::Auth(AuthPacket {
                reason_code,
                properties: Properties {
                    authentication_method,
                    ..Properties::default()
                },
            })
        });

    prop_oneof![publish, subscribe, unsuback, disconnect, auth]
}

proptest! {
    #[test]
    fn proptest_v311_packet_roundtrip(packet in arb_v311_packet()) {
        prop_assert_eq!(roundtrip_v(&packet, ProtocolVersion::V311), packet);
    }

    #[test]
    fn proptest_v50_packet_roundtrip(packet in arb_v50_packet()) {
        prop_assert_eq!(roundtrip_v(&packet, ProtocolVersion::V50), packet);
    }

    #[test]
    fn proptest_random_bytes_never_panic_v311_and_v50(data in prop::collection::vec(any::<u8>(), 0..128)) {
        let mut buf1 = BytesMut::from(&data[..]);
        let _ = decode_packet_v(&mut buf1, ProtocolVersion::V311, &CodecConfig::default());
        let mut buf2 = BytesMut::from(&data[..]);
        let _ = decode_packet_v(&mut buf2, ProtocolVersion::V50, &CodecConfig::default());
    }
}
