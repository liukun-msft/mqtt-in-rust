use crate::error::CodecError;
use crate::packet::{
    ConnAckPacket, ConnectPacket, DisconnectPacket, Packet, PubAckPacket, PubCompPacket,
    PubRecPacket, PubRelPacket, PublishPacket, SubAckPacket, SubscribePacket, UnsubAckPacket,
    UnsubscribePacket,
};
use crate::topic::{validate_topic_filter, validate_topic_name};
use crate::types::{
    ConnectReturnCode, LastWill, PacketType, Properties, ProtocolVersion, QoS, SubAckCode,
    SubscribeFilter,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Default maximum packet size (1 MiB) including fixed header and remaining length.
pub const DEFAULT_MAX_PACKET_SIZE: usize = 1024 * 1024;

/// Maximum MQTT Remaining Length (4-byte variable integer = 268,435,455 bytes).
pub const MAX_REMAINING_LENGTH: usize = 268_435_455;

/// Configuration for the Sans-IO MQTT codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodecConfig {
    /// Maximum total encoded packet size in bytes (fixed header + body).
    pub max_packet_size: usize,
}

impl Default for CodecConfig {
    fn default() -> Self {
        Self {
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
        }
    }
}

impl CodecConfig {
    #[must_use]
    pub const fn with_max_packet_size(max_packet_size: usize) -> Self {
        Self { max_packet_size }
    }
}

/// Decodes a variable-length Remaining Length field from `src`.
///
/// Returns `Ok(None)` if more bytes are required, `Ok(Some((value, len)))` on success,
/// or `Err(CodecError::MalformedRemainingLength)` if it exceeds 4 bytes or uses
/// a non-minimal encoding.
pub fn decode_remaining_length(src: &[u8]) -> Result<Option<(usize, usize)>, CodecError> {
    let mut value: usize = 0;
    let mut multiplier: usize = 1;

    for (idx, &byte) in src.iter().enumerate() {
        if idx >= 4 {
            return Err(CodecError::MalformedRemainingLength);
        }
        // Reject non-minimal encodings such as [0x80, 0x00].
        if idx > 0 && byte == 0 {
            return Err(CodecError::MalformedRemainingLength);
        }
        value += usize::from(byte & 0x7f) * multiplier;
        if (byte & 0x80) == 0 {
            return Ok(Some((value, idx + 1)));
        }
        if idx == 3 {
            // 4th byte still has continuation bit set -> > 4 bytes.
            return Err(CodecError::MalformedRemainingLength);
        }
        multiplier *= 128;
    }

    Ok(None)
}

/// Returns the encoded byte length (1..=4) of a Remaining Length value.
pub fn remaining_length_size(mut value: usize) -> Result<usize, CodecError> {
    if value > MAX_REMAINING_LENGTH {
        return Err(CodecError::MalformedRemainingLength);
    }
    let mut count = 0;
    loop {
        value /= 128;
        count += 1;
        if value == 0 {
            return Ok(count);
        }
    }
}

/// Encodes a Remaining Length value into `dst`.
pub fn encode_remaining_length(mut value: usize, dst: &mut BytesMut) -> Result<(), CodecError> {
    if value > MAX_REMAINING_LENGTH {
        return Err(CodecError::MalformedRemainingLength);
    }
    loop {
        let mut encoded = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            encoded |= 0x80;
        }
        dst.put_u8(encoded);
        if value == 0 {
            return Ok(());
        }
    }
}

/// Attempts to decode one complete MQTT 3.1.1 packet from `src`.
///
/// - Returns `Ok(None)` when `src` does not yet contain a complete packet, leaving `src` untouched.
/// - Returns `Ok(Some(packet))` and consumes the packet's bytes from `src` when complete.
/// - Returns `Err(CodecError)` on protocol violation or if the packet exceeds `config.max_packet_size`.
pub fn decode_packet(
    src: &mut BytesMut,
    config: &CodecConfig,
) -> Result<Option<Packet>, CodecError> {
    if src.is_empty() {
        return Ok(None);
    }

    let first = src[0];
    let packet_type = PacketType::try_from(first >> 4)?;
    let flags = first & 0x0f;
    validate_fixed_header_flags(packet_type, flags)?;

    let Some((remaining_len, rl_len)) = decode_remaining_length(&src[1..])? else {
        return Ok(None);
    };

    let header_len = 1 + rl_len;
    let total_len = header_len
        .checked_add(remaining_len)
        .ok_or(CodecError::MalformedRemainingLength)?;

    if total_len > config.max_packet_size {
        return Err(CodecError::PacketTooLarge {
            size: total_len,
            max: config.max_packet_size,
        });
    }

    if src.len() < total_len {
        return Ok(None);
    }

    src.advance(header_len);
    let mut body = src.split_to(remaining_len).freeze();

    let packet = match packet_type {
        PacketType::Connect => Packet::Connect(decode_connect(&mut body)?),
        PacketType::ConnAck => Packet::ConnAck(decode_connack(&mut body)?),
        PacketType::Publish => Packet::Publish(decode_publish(flags, &mut body)?),
        PacketType::PubAck => Packet::PubAck(PubAckPacket {
            packet_id: decode_packet_id_only(PacketType::PubAck, &mut body)?,
            properties: Properties,
        }),
        PacketType::PubRec => Packet::PubRec(PubRecPacket {
            packet_id: decode_packet_id_only(PacketType::PubRec, &mut body)?,
            properties: Properties,
        }),
        PacketType::PubRel => Packet::PubRel(PubRelPacket {
            packet_id: decode_packet_id_only(PacketType::PubRel, &mut body)?,
            properties: Properties,
        }),
        PacketType::PubComp => Packet::PubComp(PubCompPacket {
            packet_id: decode_packet_id_only(PacketType::PubComp, &mut body)?,
            properties: Properties,
        }),
        PacketType::Subscribe => Packet::Subscribe(decode_subscribe(&mut body)?),
        PacketType::SubAck => Packet::SubAck(decode_suback(&mut body)?),
        PacketType::Unsubscribe => Packet::Unsubscribe(decode_unsubscribe(&mut body)?),
        PacketType::UnsubAck => Packet::UnsubAck(UnsubAckPacket {
            packet_id: decode_packet_id_only(PacketType::UnsubAck, &mut body)?,
            properties: Properties,
        }),
        PacketType::PingReq => {
            ensure_empty(PacketType::PingReq, &body)?;
            Packet::PingReq
        }
        PacketType::PingResp => {
            ensure_empty(PacketType::PingResp, &body)?;
            Packet::PingResp
        }
        PacketType::Disconnect => {
            ensure_empty(PacketType::Disconnect, &body)?;
            Packet::Disconnect(DisconnectPacket {
                properties: Properties,
            })
        }
    };

    Ok(Some(packet))
}

/// Encodes one MQTT 3.1.1 packet into `dst`.
///
/// Validates packet invariants and `config.max_packet_size` before writing,
/// leaving `dst` untouched if an error is returned.
pub fn encode_packet(
    packet: &Packet,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    match packet {
        Packet::Connect(p) => encode_connect(p, dst, config),
        Packet::ConnAck(p) => encode_connack(p, dst, config),
        Packet::Publish(p) => encode_publish(p, dst, config),
        Packet::PubAck(p) => {
            encode_packet_id_only(PacketType::PubAck, 0x0, p.packet_id, dst, config)
        }
        Packet::PubRec(p) => {
            encode_packet_id_only(PacketType::PubRec, 0x0, p.packet_id, dst, config)
        }
        Packet::PubRel(p) => {
            encode_packet_id_only(PacketType::PubRel, 0x2, p.packet_id, dst, config)
        }
        Packet::PubComp(p) => {
            encode_packet_id_only(PacketType::PubComp, 0x0, p.packet_id, dst, config)
        }
        Packet::Subscribe(p) => encode_subscribe(p, dst, config),
        Packet::SubAck(p) => encode_suback(p, dst, config),
        Packet::Unsubscribe(p) => encode_unsubscribe(p, dst, config),
        Packet::UnsubAck(p) => {
            encode_packet_id_only(PacketType::UnsubAck, 0x0, p.packet_id, dst, config)
        }
        Packet::PingReq => encode_empty(PacketType::PingReq, dst, config),
        Packet::PingResp => encode_empty(PacketType::PingResp, dst, config),
        Packet::Disconnect(_) => encode_empty(PacketType::Disconnect, dst, config),
    }
}

fn validate_fixed_header_flags(packet_type: PacketType, flags: u8) -> Result<(), CodecError> {
    let valid = match packet_type {
        PacketType::Publish => {
            let qos_raw = (flags & 0b0110) >> 1;
            let dup = (flags & 0b1000) != 0;
            if qos_raw > 2 {
                return Err(CodecError::InvalidQoS(qos_raw));
            }
            // MQTT 3.1.1 [MQTT-3.3.1-2]: DUP MUST be 0 for QoS 0 messages.
            !(qos_raw == 0 && dup)
        }
        PacketType::PubRel | PacketType::Subscribe | PacketType::Unsubscribe => flags == 0b0010,
        _ => flags == 0b0000,
    };

    if !valid {
        return Err(CodecError::InvalidHeaderFlags { packet_type, flags });
    }
    Ok(())
}

fn ensure_empty(packet_type: PacketType, body: &Bytes) -> Result<(), CodecError> {
    if body.is_empty() {
        Ok(())
    } else {
        Err(CodecError::TrailingBytes {
            packet_type,
            remaining: body.len(),
        })
    }
}

fn read_u8(body: &mut Bytes) -> Result<u8, CodecError> {
    if body.remaining() < 1 {
        return Err(CodecError::TruncatedPacket);
    }
    Ok(body.get_u8())
}

fn read_u16(body: &mut Bytes) -> Result<u16, CodecError> {
    if body.remaining() < 2 {
        return Err(CodecError::TruncatedPacket);
    }
    Ok(body.get_u16())
}

fn read_non_zero_packet_id(body: &mut Bytes) -> Result<u16, CodecError> {
    let id = read_u16(body)?;
    if id == 0 {
        return Err(CodecError::ZeroPacketId);
    }
    Ok(id)
}

fn read_binary(body: &mut Bytes) -> Result<Bytes, CodecError> {
    let len = usize::from(read_u16(body)?);
    if body.remaining() < len {
        return Err(CodecError::TruncatedPacket);
    }
    Ok(body.split_to(len))
}

fn read_utf8(body: &mut Bytes) -> Result<String, CodecError> {
    let raw = read_binary(body)?;
    let s = std::str::from_utf8(&raw).map_err(|_| CodecError::InvalidUtf8)?;
    if s.contains('\0') {
        return Err(CodecError::InvalidUtf8);
    }
    Ok(s.to_owned())
}

fn check_utf8_encodable(s: &str) -> Result<usize, CodecError> {
    if s.contains('\0') {
        return Err(CodecError::InvalidUtf8);
    }
    if s.len() > u16::MAX as usize {
        return Err(CodecError::FieldTooLong(s.len()));
    }
    Ok(2 + s.len())
}

fn check_binary_encodable(b: &[u8]) -> Result<usize, CodecError> {
    if b.len() > u16::MAX as usize {
        return Err(CodecError::FieldTooLong(b.len()));
    }
    Ok(2 + b.len())
}

fn write_binary(b: &[u8], dst: &mut BytesMut) {
    dst.put_u16(b.len() as u16);
    dst.put_slice(b);
}

fn write_fixed_header(
    packet_type: PacketType,
    flags: u8,
    remaining_len: usize,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    let rl_len = remaining_length_size(remaining_len)?;
    let total_len = 1 + rl_len + remaining_len;
    if total_len > config.max_packet_size {
        return Err(CodecError::PacketTooLarge {
            size: total_len,
            max: config.max_packet_size,
        });
    }
    dst.reserve(total_len);
    dst.put_u8(((packet_type as u8) << 4) | (flags & 0x0f));
    encode_remaining_length(remaining_len, dst)?;
    Ok(())
}

fn decode_connect(body: &mut Bytes) -> Result<ConnectPacket, CodecError> {
    let protocol_name = read_utf8(body)?;
    if protocol_name != "MQTT" {
        return Err(CodecError::InvalidProtocolName(protocol_name));
    }

    let protocol_level = read_u8(body)?;
    let protocol_version = ProtocolVersion::try_from(protocol_level)?;

    let flags = read_u8(body)?;
    // Reserved bit 0 must be 0.
    if (flags & 0x01) != 0 {
        return Err(CodecError::InvalidConnectFlags(flags));
    }

    let clean_session = (flags & 0x02) != 0;
    let will_flag = (flags & 0x04) != 0;
    let will_qos_raw = (flags & 0x18) >> 3;
    let will_retain = (flags & 0x20) != 0;
    let password_flag = (flags & 0x40) != 0;
    let username_flag = (flags & 0x80) != 0;

    if !will_flag && (will_qos_raw != 0 || will_retain) {
        return Err(CodecError::InvalidConnectFlags(flags));
    }
    if !username_flag && password_flag {
        return Err(CodecError::InvalidConnectFlags(flags));
    }

    let will_qos = QoS::try_from(will_qos_raw)?;
    let keep_alive = read_u16(body)?;
    let client_id = read_utf8(body)?;

    let last_will = if will_flag {
        let topic = read_utf8(body)?;
        validate_topic_name(&topic)?;
        let message = read_binary(body)?;
        Some(LastWill {
            topic,
            message,
            qos: will_qos,
            retain: will_retain,
            properties: Properties,
        })
    } else {
        None
    };

    let username = if username_flag {
        Some(read_utf8(body)?)
    } else {
        None
    };

    let password = if password_flag {
        Some(read_binary(body)?)
    } else {
        None
    };

    ensure_empty(PacketType::Connect, body)?;

    Ok(ConnectPacket {
        protocol_version,
        clean_session,
        keep_alive,
        client_id,
        last_will,
        username,
        password,
        properties: Properties,
    })
}

fn encode_connect(
    p: &ConnectPacket,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    if p.protocol_version != ProtocolVersion::V311 {
        return Err(CodecError::UnsupportedProtocolVersion(
            p.protocol_version as u8,
        ));
    }
    if p.username.is_none() && p.password.is_some() {
        return Err(CodecError::InvalidPacket(
            "CONNECT password cannot be set without username in MQTT 3.1.1",
        ));
    }

    // Variable header: "MQTT" (6 bytes) + level (1) + flags (1) + keep_alive (2) = 10 bytes
    let mut remaining_len: usize = 10;
    remaining_len += check_utf8_encodable(&p.client_id)?;

    if let Some(will) = &p.last_will {
        validate_topic_name(&will.topic)?;
        remaining_len += check_utf8_encodable(&will.topic)?;
        remaining_len += check_binary_encodable(&will.message)?;
    }
    if let Some(user) = &p.username {
        remaining_len += check_utf8_encodable(user)?;
    }
    if let Some(pass) = &p.password {
        remaining_len += check_binary_encodable(pass)?;
    }

    write_fixed_header(PacketType::Connect, 0x0, remaining_len, dst, config)?;

    write_binary(b"MQTT", dst);
    dst.put_u8(ProtocolVersion::V311 as u8);

    let mut flags: u8 = 0;
    if p.clean_session {
        flags |= 0x02;
    }
    if let Some(will) = &p.last_will {
        flags |= 0x04;
        flags |= will.qos.as_u8() << 3;
        if will.retain {
            flags |= 0x20;
        }
    }
    if p.password.is_some() {
        flags |= 0x40;
    }
    if p.username.is_some() {
        flags |= 0x80;
    }
    dst.put_u8(flags);
    dst.put_u16(p.keep_alive);

    write_binary(p.client_id.as_bytes(), dst);
    if let Some(will) = &p.last_will {
        write_binary(will.topic.as_bytes(), dst);
        write_binary(&will.message, dst);
    }
    if let Some(user) = &p.username {
        write_binary(user.as_bytes(), dst);
    }
    if let Some(pass) = &p.password {
        write_binary(pass, dst);
    }

    Ok(())
}

fn decode_connack(body: &mut Bytes) -> Result<ConnAckPacket, CodecError> {
    let ack_flags = read_u8(body)?;
    if (ack_flags & 0xfe) != 0 {
        return Err(CodecError::InvalidConnAckFlags(ack_flags));
    }
    let session_present = (ack_flags & 0x01) != 0;
    let return_code = ConnectReturnCode::try_from(read_u8(body)?)?;
    // MQTT 3.1.1 [MQTT-3.2.2-4]: non-zero return code MUST have session_present = 0.
    if return_code != ConnectReturnCode::Accepted && session_present {
        return Err(CodecError::InvalidConnAckFlags(ack_flags));
    }
    ensure_empty(PacketType::ConnAck, body)?;

    Ok(ConnAckPacket {
        session_present,
        return_code,
        properties: Properties,
    })
}

fn encode_connack(
    p: &ConnAckPacket,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    if p.return_code != ConnectReturnCode::Accepted && p.session_present {
        return Err(CodecError::InvalidPacket(
            "CONNACK session_present must be false when return_code is non-zero",
        ));
    }
    write_fixed_header(PacketType::ConnAck, 0x0, 2, dst, config)?;
    dst.put_u8(u8::from(p.session_present));
    dst.put_u8(p.return_code as u8);
    Ok(())
}

fn decode_publish(flags: u8, body: &mut Bytes) -> Result<PublishPacket, CodecError> {
    let dup = (flags & 0b1000) != 0;
    let qos = QoS::try_from((flags & 0b0110) >> 1)?;
    let retain = (flags & 0b0001) != 0;

    let topic = read_utf8(body)?;
    validate_topic_name(&topic)?;

    let packet_id = if qos == QoS::AtMostOnce {
        None
    } else {
        Some(read_non_zero_packet_id(body)?)
    };

    let payload = body.split_to(body.remaining());

    Ok(PublishPacket {
        dup,
        qos,
        retain,
        topic,
        packet_id,
        payload,
        properties: Properties,
    })
}

fn encode_publish(
    p: &PublishPacket,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    validate_topic_name(&p.topic)?;
    if p.qos == QoS::AtMostOnce {
        if p.dup {
            return Err(CodecError::InvalidHeaderFlags {
                packet_type: PacketType::Publish,
                flags: 0b1000,
            });
        }
        if p.packet_id.is_some() {
            return Err(CodecError::InvalidPacket(
                "QoS 0 PUBLISH must not have a packet identifier",
            ));
        }
    } else {
        match p.packet_id {
            None => {
                return Err(CodecError::InvalidPacket(
                    "QoS > 0 PUBLISH must have a packet identifier",
                ));
            }
            Some(0) => return Err(CodecError::ZeroPacketId),
            Some(_) => {}
        }
    }

    let topic_encoded_len = check_utf8_encodable(&p.topic)?;
    let pid_len = if p.qos == QoS::AtMostOnce { 0 } else { 2 };
    let remaining_len = topic_encoded_len
        .checked_add(pid_len)
        .and_then(|n| n.checked_add(p.payload.len()))
        .ok_or(CodecError::MalformedRemainingLength)?;

    let mut flags: u8 = p.qos.as_u8() << 1;
    if p.dup {
        flags |= 0b1000;
    }
    if p.retain {
        flags |= 0b0001;
    }

    write_fixed_header(PacketType::Publish, flags, remaining_len, dst, config)?;
    write_binary(p.topic.as_bytes(), dst);
    if let Some(pid) = p.packet_id {
        dst.put_u16(pid);
    }
    dst.put_slice(&p.payload);
    Ok(())
}

fn decode_packet_id_only(packet_type: PacketType, body: &mut Bytes) -> Result<u16, CodecError> {
    let packet_id = read_non_zero_packet_id(body)?;
    ensure_empty(packet_type, body)?;
    Ok(packet_id)
}

fn encode_packet_id_only(
    packet_type: PacketType,
    flags: u8,
    packet_id: u16,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    if packet_id == 0 {
        return Err(CodecError::ZeroPacketId);
    }
    write_fixed_header(packet_type, flags, 2, dst, config)?;
    dst.put_u16(packet_id);
    Ok(())
}

fn decode_subscribe(body: &mut Bytes) -> Result<SubscribePacket, CodecError> {
    let packet_id = read_non_zero_packet_id(body)?;
    let mut filters = Vec::new();
    while body.has_remaining() {
        let filter = read_utf8(body)?;
        validate_topic_filter(&filter)?;
        let qos = QoS::try_from(read_u8(body)?)?;
        filters.push(SubscribeFilter { filter, qos });
    }
    if filters.is_empty() {
        return Err(CodecError::EmptyFilters);
    }
    Ok(SubscribePacket {
        packet_id,
        filters,
        properties: Properties,
    })
}

fn encode_subscribe(
    p: &SubscribePacket,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    if p.packet_id == 0 {
        return Err(CodecError::ZeroPacketId);
    }
    if p.filters.is_empty() {
        return Err(CodecError::EmptyFilters);
    }
    let mut remaining_len: usize = 2;
    for sf in &p.filters {
        validate_topic_filter(&sf.filter)?;
        remaining_len = remaining_len
            .checked_add(check_utf8_encodable(&sf.filter)?)
            .and_then(|n| n.checked_add(1))
            .ok_or(CodecError::MalformedRemainingLength)?;
    }

    write_fixed_header(PacketType::Subscribe, 0b0010, remaining_len, dst, config)?;
    dst.put_u16(p.packet_id);
    for sf in &p.filters {
        write_binary(sf.filter.as_bytes(), dst);
        dst.put_u8(sf.qos.as_u8());
    }
    Ok(())
}

fn decode_suback(body: &mut Bytes) -> Result<SubAckPacket, CodecError> {
    let packet_id = read_non_zero_packet_id(body)?;
    let mut return_codes = Vec::with_capacity(body.remaining());
    while body.has_remaining() {
        return_codes.push(SubAckCode::try_from(read_u8(body)?)?);
    }
    if return_codes.is_empty() {
        return Err(CodecError::EmptyFilters);
    }
    Ok(SubAckPacket {
        packet_id,
        return_codes,
        properties: Properties,
    })
}

fn encode_suback(
    p: &SubAckPacket,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    if p.packet_id == 0 {
        return Err(CodecError::ZeroPacketId);
    }
    if p.return_codes.is_empty() {
        return Err(CodecError::EmptyFilters);
    }
    let remaining_len = 2usize
        .checked_add(p.return_codes.len())
        .ok_or(CodecError::MalformedRemainingLength)?;

    write_fixed_header(PacketType::SubAck, 0x0, remaining_len, dst, config)?;
    dst.put_u16(p.packet_id);
    for &code in &p.return_codes {
        dst.put_u8(code as u8);
    }
    Ok(())
}

fn decode_unsubscribe(body: &mut Bytes) -> Result<UnsubscribePacket, CodecError> {
    let packet_id = read_non_zero_packet_id(body)?;
    let mut filters = Vec::new();
    while body.has_remaining() {
        let filter = read_utf8(body)?;
        validate_topic_filter(&filter)?;
        filters.push(filter);
    }
    if filters.is_empty() {
        return Err(CodecError::EmptyFilters);
    }
    Ok(UnsubscribePacket {
        packet_id,
        filters,
        properties: Properties,
    })
}

fn encode_unsubscribe(
    p: &UnsubscribePacket,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    if p.packet_id == 0 {
        return Err(CodecError::ZeroPacketId);
    }
    if p.filters.is_empty() {
        return Err(CodecError::EmptyFilters);
    }
    let mut remaining_len: usize = 2;
    for filter in &p.filters {
        validate_topic_filter(filter)?;
        remaining_len = remaining_len
            .checked_add(check_utf8_encodable(filter)?)
            .ok_or(CodecError::MalformedRemainingLength)?;
    }

    write_fixed_header(PacketType::Unsubscribe, 0b0010, remaining_len, dst, config)?;
    dst.put_u16(p.packet_id);
    for filter in &p.filters {
        write_binary(filter.as_bytes(), dst);
    }
    Ok(())
}

fn encode_empty(
    packet_type: PacketType,
    dst: &mut BytesMut,
    config: &CodecConfig,
) -> Result<(), CodecError> {
    write_fixed_header(packet_type, 0x0, 0, dst, config)
}
