use crate::*;
use bytes::{Bytes, BytesMut};
use proptest::prelude::*;

fn roundtrip(packet: &Packet) -> Packet {
    let config = CodecConfig::default();
    let mut buf = BytesMut::new();
    encode_packet(packet, &mut buf, &config).expect("encode should succeed");
    let decoded = decode_packet(&mut buf, &config)
        .expect("decode should succeed")
        .expect("packet should be complete");
    assert!(buf.is_empty(), "all encoded bytes should be consumed");
    decoded
}

#[test]
fn roundtrip_all_14_packet_types() {
    let packets = vec![
        Packet::Connect(ConnectPacket {
            protocol_version: ProtocolVersion::V311,
            clean_session: true,
            keep_alive: 60,
            client_id: "client-1".into(),
            last_will: Some(LastWill {
                topic: "clients/client-1/status".into(),
                message: Bytes::from_static(b"offline"),
                qos: QoS::AtLeastOnce,
                retain: true,
                properties: Properties,
            }),
            username: Some("alice".into()),
            password: Some(Bytes::from_static(b"\x00secret\xff")),
            properties: Properties,
        }),
        Packet::ConnAck(ConnAckPacket {
            session_present: true,
            return_code: ConnectReturnCode::Accepted,
            properties: Properties,
        }),
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: true,
            topic: "sensors/room1/temp".into(),
            packet_id: None,
            payload: Bytes::from_static(b"23.5"),
            properties: Properties,
        }),
        Packet::Publish(PublishPacket {
            dup: true,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "sensors/room1/temp".into(),
            packet_id: Some(42),
            payload: Bytes::from_static(b"24.0"),
            properties: Properties,
        }),
        Packet::PubAck(PubAckPacket {
            packet_id: 1,
            properties: Properties,
        }),
        Packet::PubRec(PubRecPacket {
            packet_id: 2,
            properties: Properties,
        }),
        Packet::PubRel(PubRelPacket {
            packet_id: 3,
            properties: Properties,
        }),
        Packet::PubComp(PubCompPacket {
            packet_id: 4,
            properties: Properties,
        }),
        Packet::Subscribe(SubscribePacket {
            packet_id: 10,
            filters: vec![
                SubscribeFilter {
                    filter: "sensors/+/temp".into(),
                    qos: QoS::AtMostOnce,
                },
                SubscribeFilter {
                    filter: "alerts/#".into(),
                    qos: QoS::AtLeastOnce,
                },
            ],
            properties: Properties,
        }),
        Packet::SubAck(SubAckPacket {
            packet_id: 10,
            return_codes: vec![
                SubAckCode::SuccessQoS0,
                SubAckCode::SuccessQoS1,
                SubAckCode::SuccessQoS2,
                SubAckCode::Failure,
            ],
            properties: Properties,
        }),
        Packet::Unsubscribe(UnsubscribePacket {
            packet_id: 11,
            filters: vec!["sensors/+/temp".into(), "alerts/#".into()],
            properties: Properties,
        }),
        Packet::UnsubAck(UnsubAckPacket {
            packet_id: 11,
            properties: Properties,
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
fn streaming_byte_by_byte_decode() {
    let pkt = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "a/b/c".into(),
        packet_id: Some(99),
        payload: Bytes::from(vec![b'x'; 200]), // triggers 2-byte remaining length
        properties: Properties,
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

    // 5-byte remaining length (4th byte has MSB set) -> MalformedRemainingLength
    assert_eq!(
        decode_remaining_length(&[0x80, 0x80, 0x80, 0x80, 0x01]),
        Err(CodecError::MalformedRemainingLength)
    );
    // Non-minimal encoding -> MalformedRemainingLength
    assert_eq!(
        decode_remaining_length(&[0x80, 0x00]),
        Err(CodecError::MalformedRemainingLength)
    );
    // Exceeding MAX_REMAINING_LENGTH on encode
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
        properties: Properties,
    });

    let mut dst = BytesMut::new();
    assert!(matches!(
        encode_packet(&pkt, &mut dst, &small_config),
        Err(CodecError::PacketTooLarge { .. })
    ));
    assert!(dst.is_empty(), "failed encode must not mutate dst");

    // Encode with default config, then fail-fast on decode before full body even arrives!
    encode_packet(&pkt, &mut dst, &CodecConfig::default()).unwrap();
    let mut header_only = BytesMut::from(&dst[..2]);
    assert!(matches!(
        decode_packet(&mut header_only, &small_config),
        Err(CodecError::PacketTooLarge { .. })
    ));
}

#[test]
fn rejects_malformed_packets() {
    let config = CodecConfig::default();

    // Invalid packet type 0 and 15
    for bad_first in [0x00u8, 0xf0u8] {
        let mut buf = BytesMut::from(&[bad_first, 0x00][..]);
        assert!(matches!(
            decode_packet(&mut buf, &config),
            Err(CodecError::InvalidPacketType(_))
        ));
    }

    // Invalid fixed header flags for SUBSCRIBE (must be 0b0010)
    let mut buf = BytesMut::from(&[0x80u8, 0x00][..]);
    assert!(matches!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidHeaderFlags {
            packet_type: PacketType::Subscribe,
            flags: 0
        })
    ));

    // PUBLISH QoS 0 with DUP=1 is forbidden
    let mut buf = BytesMut::from(&[0x38u8, 0x03, 0x00, 0x01, b'a'][..]);
    assert!(matches!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidHeaderFlags {
            packet_type: PacketType::Publish,
            ..
        })
    ));

    // PUBLISH QoS 3 is invalid
    let mut buf = BytesMut::from(&[0x36u8, 0x03, 0x00, 0x01, b'a'][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidQoS(3))
    );

    // PINGREQ with non-zero remaining length
    let mut buf = BytesMut::from(&[0xc0u8, 0x01, 0x00][..]);
    assert!(matches!(
        decode_packet(&mut buf, &config),
        Err(CodecError::TrailingBytes {
            packet_type: PacketType::PingReq,
            remaining: 1
        })
    ));

    // PUBACK with packet_id == 0
    let mut buf = BytesMut::from(&[0x40u8, 0x02, 0x00, 0x00][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::ZeroPacketId)
    );

    // Invalid UTF-8 in PUBLISH topic
    let mut buf = BytesMut::from(&[0x30u8, 0x04, 0x00, 0x02, 0xff, 0xfe][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidUtf8)
    );

    // NUL byte in UTF-8 topic
    let mut buf = BytesMut::from(&[0x30u8, 0x05, 0x00, 0x03, b'a', 0x00, b'b'][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidUtf8)
    );

    // CONNECT with reserved bit 0 set
    let mut buf = BytesMut::from(
        &[
            0x10u8, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x01, 0x00, 0x3c, 0x00, 0x00,
        ][..],
    );
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidConnectFlags(0x01))
    );

    // CONNECT with password flag without username flag
    let mut buf = BytesMut::from(
        &[
            0x10u8, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x42, 0x00, 0x3c, 0x00, 0x00,
        ][..],
    );
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidConnectFlags(0x42))
    );

    // CONNECT with unsupported protocol version 5 (returns UnsupportedProtocolVersion)
    let mut buf = BytesMut::from(
        &[
            0x10u8, 0x0c, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x3c, 0x00, 0x00,
        ][..],
    );
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::UnsupportedProtocolVersion(5))
    );

    // SUBSCRIBE with zero filters
    let mut buf = BytesMut::from(&[0x82u8, 0x02, 0x00, 0x01][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::EmptyFilters)
    );

    // CONNACK with session_present=1 and non-zero return code
    let mut buf = BytesMut::from(&[0x20u8, 0x02, 0x01, 0x02][..]);
    assert_eq!(
        decode_packet(&mut buf, &config),
        Err(CodecError::InvalidConnAckFlags(0x01))
    );
}

#[test]
fn topic_validation_and_matching_rules() {
    // Valid topic names
    for ok in ["a", "a/b/c", "/", "/a", "a/", "$SYS/broker/clients"] {
        assert!(validate_topic_name(ok).is_ok(), "{ok:?} should be valid");
    }
    // Invalid topic names
    for bad in ["", "+", "#", "a/+/b", "a/#", "a\0b"] {
        assert!(
            validate_topic_name(bad).is_err(),
            "{bad:?} should be invalid"
        );
    }

    // Valid topic filters
    for ok in [
        "#",
        "+",
        "+/+",
        "/+",
        "a/#",
        "a/+/c/#",
        "sport/tennis/player1/#",
        "$SYS/#",
        "$SYS/monitor/+",
    ] {
        assert!(validate_topic_filter(ok).is_ok(), "{ok:?} should be valid");
    }
    // Invalid topic filters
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
    ] {
        assert!(
            validate_topic_filter(bad).is_err(),
            "{bad:?} should be invalid"
        );
    }

    // Matching rules including $SYS isolation
    assert!(topic_matches(
        "sport/tennis/player1/#",
        "sport/tennis/player1"
    ));
    assert!(topic_matches(
        "sport/tennis/player1/#",
        "sport/tennis/player1/ranking"
    ));
    assert!(topic_matches(
        "sport/tennis/player1/#",
        "sport/tennis/player1/score/wimbledon"
    ));
    assert!(topic_matches("+/+", "/"));
    assert!(topic_matches("/+", "/"));
    assert!(topic_matches("/+", "/finance"));
    assert!(!topic_matches("+", "/finance"));
    assert!(!topic_matches("#", "$SYS/broker/uptime"));
    assert!(!topic_matches("+/broker/uptime", "$SYS/broker/uptime"));
    assert!(topic_matches("$SYS/#", "$SYS/broker/uptime"));
    assert!(topic_matches("$SYS/+/uptime", "$SYS/broker/uptime"));
    assert!(topic_matches("#", "a/$b"));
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
    "[a-zA-Z0-9_.:/-]{0,24}"
}

fn arb_packet() -> impl Strategy<Value = Packet> {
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
                properties: Properties,
            });
            let (username, password) = match creds {
                Some((u, p)) => (Some(u), p.map(Bytes::from)),
                None => (None, None),
            };
            Packet::Connect(ConnectPacket {
                protocol_version: ProtocolVersion::V311,
                clean_session,
                keep_alive,
                client_id,
                last_will,
                username,
                password,
                properties: Properties,
            })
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
            let session_present = if return_code == ConnectReturnCode::Accepted {
                sp
            } else {
                false
            };
            Packet::ConnAck(ConnAckPacket {
                session_present,
                return_code,
                properties: Properties,
            })
        });

    let publish = (
        any::<bool>(),
        arb_qos(),
        any::<bool>(),
        arb_topic_name(),
        1u16..=u16::MAX,
        prop::collection::vec(any::<u8>(), 0..256),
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
                properties: Properties,
            })
        });

    let subscribe = (
        1u16..=u16::MAX,
        prop::collection::vec((arb_topic_filter(), arb_qos()), 1..=5),
    )
        .prop_map(|(packet_id, pairs)| {
            Packet::Subscribe(SubscribePacket {
                packet_id,
                filters: pairs
                    .into_iter()
                    .map(|(filter, qos)| SubscribeFilter { filter, qos })
                    .collect(),
                properties: Properties,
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
            1..=5,
        ),
    )
        .prop_map(|(packet_id, return_codes)| {
            Packet::SubAck(SubAckPacket {
                packet_id,
                return_codes,
                properties: Properties,
            })
        });

    let unsubscribe = (
        1u16..=u16::MAX,
        prop::collection::vec(arb_topic_filter(), 1..=5),
    )
        .prop_map(|(packet_id, filters)| {
            Packet::Unsubscribe(UnsubscribePacket {
                packet_id,
                filters,
                properties: Properties,
            })
        });

    prop_oneof![
        connect,
        connack,
        publish,
        (1u16..=u16::MAX).prop_map(|packet_id| Packet::PubAck(PubAckPacket {
            packet_id,
            properties: Properties
        })),
        (1u16..=u16::MAX).prop_map(|packet_id| Packet::PubRec(PubRecPacket {
            packet_id,
            properties: Properties
        })),
        (1u16..=u16::MAX).prop_map(|packet_id| Packet::PubRel(PubRelPacket {
            packet_id,
            properties: Properties
        })),
        (1u16..=u16::MAX).prop_map(|packet_id| Packet::PubComp(PubCompPacket {
            packet_id,
            properties: Properties
        })),
        subscribe,
        suback,
        unsubscribe,
        (1u16..=u16::MAX).prop_map(|packet_id| Packet::UnsubAck(UnsubAckPacket {
            packet_id,
            properties: Properties
        })),
        Just(Packet::PingReq),
        Just(Packet::PingResp),
        Just(Packet::Disconnect(DisconnectPacket::default())),
    ]
}

proptest! {
    #[test]
    fn proptest_packet_roundtrip(packet in arb_packet()) {
        prop_assert_eq!(roundtrip(&packet), packet);
    }

    #[test]
    fn proptest_random_bytes_never_panic(data in prop::collection::vec(any::<u8>(), 0..128)) {
        let mut buf = BytesMut::from(&data[..]);
        let _ = decode_packet(&mut buf, &CodecConfig::default());
    }
}
