use crate::codec::{encode_remaining_length, remaining_length_size};
use crate::error::CodecError;
use crate::types::Properties;
use bytes::{Buf, BufMut, Bytes, BytesMut};

fn read_varint_from_bytes(body: &mut Bytes) -> Result<u32, CodecError> {
    let mut value: u32 = 0;
    let mut multiplier: u32 = 1;
    for idx in 0..4 {
        if !body.has_remaining() {
            return Err(CodecError::TruncatedPacket);
        }
        let byte = body.get_u8();
        if idx > 0 && byte == 0 {
            return Err(CodecError::MalformedRemainingLength);
        }
        value += u32::from(byte & 0x7f) * multiplier;
        if (byte & 0x80) == 0 {
            return Ok(value);
        }
        if idx == 3 {
            return Err(CodecError::MalformedRemainingLength);
        }
        multiplier *= 128;
    }
    Err(CodecError::MalformedRemainingLength)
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

fn read_u32(body: &mut Bytes) -> Result<u32, CodecError> {
    if body.remaining() < 4 {
        return Err(CodecError::TruncatedPacket);
    }
    Ok(body.get_u32())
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

fn check_utf8(s: &str) -> Result<usize, CodecError> {
    if s.contains('\0') {
        return Err(CodecError::InvalidUtf8);
    }
    if s.len() > u16::MAX as usize {
        return Err(CodecError::FieldTooLong(s.len()));
    }
    Ok(2 + s.len())
}

fn check_binary(b: &[u8]) -> Result<usize, CodecError> {
    if b.len() > u16::MAX as usize {
        return Err(CodecError::FieldTooLong(b.len()));
    }
    Ok(2 + b.len())
}

fn write_binary(b: &[u8], dst: &mut BytesMut) {
    dst.put_u16(b.len() as u16);
    dst.put_slice(b);
}

fn set_once<T>(slot: &mut Option<T>, id: u32, val: T) -> Result<(), CodecError> {
    if slot.is_some() {
        return Err(CodecError::DuplicateProperty(id));
    }
    *slot = Some(val);
    Ok(())
}

/// Decodes an MQTT 5.0 Properties block (prefixed by its variable-byte-integer length).
pub(crate) fn decode_properties(body: &mut Bytes) -> Result<Properties, CodecError> {
    let prop_len = read_varint_from_bytes(body)? as usize;
    if body.remaining() < prop_len {
        return Err(CodecError::TruncatedPacket);
    }
    let mut slice = body.split_to(prop_len);
    let mut props = Properties::default();

    while slice.has_remaining() {
        let id = read_varint_from_bytes(&mut slice)?;
        match id {
            0x01 => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.payload_format_indicator, id, v)?;
            }
            0x02 => set_once(
                &mut props.message_expiry_interval,
                id,
                read_u32(&mut slice)?,
            )?,
            0x03 => set_once(&mut props.content_type, id, read_utf8(&mut slice)?)?,
            0x08 => set_once(&mut props.response_topic, id, read_utf8(&mut slice)?)?,
            0x09 => set_once(&mut props.correlation_data, id, read_binary(&mut slice)?)?,
            0x0B => {
                let sub_id = read_varint_from_bytes(&mut slice)?;
                if sub_id == 0 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                props.subscription_identifiers.push(sub_id);
            }
            0x11 => set_once(
                &mut props.session_expiry_interval,
                id,
                read_u32(&mut slice)?,
            )?,
            0x12 => set_once(
                &mut props.assigned_client_identifier,
                id,
                read_utf8(&mut slice)?,
            )?,
            0x13 => set_once(&mut props.server_keep_alive, id, read_u16(&mut slice)?)?,
            0x15 => set_once(&mut props.authentication_method, id, read_utf8(&mut slice)?)?,
            0x16 => set_once(&mut props.authentication_data, id, read_binary(&mut slice)?)?,
            0x17 => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.request_problem_information, id, v)?;
            }
            0x18 => set_once(&mut props.will_delay_interval, id, read_u32(&mut slice)?)?,
            0x19 => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.request_response_information, id, v)?;
            }
            0x1A => set_once(&mut props.response_information, id, read_utf8(&mut slice)?)?,
            0x1C => set_once(&mut props.server_reference, id, read_utf8(&mut slice)?)?,
            0x1F => set_once(&mut props.reason_string, id, read_utf8(&mut slice)?)?,
            0x21 => {
                let v = read_u16(&mut slice)?;
                if v == 0 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.receive_maximum, id, v)?;
            }
            0x22 => set_once(&mut props.topic_alias_maximum, id, read_u16(&mut slice)?)?,
            0x23 => {
                let v = read_u16(&mut slice)?;
                if v == 0 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.topic_alias, id, v)?;
            }
            0x24 => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.maximum_qos, id, v)?;
            }
            0x25 => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.retain_available, id, v)?;
            }
            0x26 => {
                let k = read_utf8(&mut slice)?;
                let v = read_utf8(&mut slice)?;
                props.user_properties.push((k, v));
            }
            0x27 => {
                let v = read_u32(&mut slice)?;
                if v == 0 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.maximum_packet_size, id, v)?;
            }
            0x28 => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.wildcard_subscription_available, id, v)?;
            }
            0x29 => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.subscription_identifier_available, id, v)?;
            }
            0x2A => {
                let v = read_u8(&mut slice)?;
                if v > 1 {
                    return Err(CodecError::InvalidPropertyValue { id });
                }
                set_once(&mut props.shared_subscription_available, id, v)?;
            }
            other => return Err(CodecError::InvalidPropertyId(other)),
        }
    }

    Ok(props)
}

/// Validates and computes the byte length of the serialized properties body (without its length prefix).
pub(crate) fn properties_body_len(props: &Properties) -> Result<usize, CodecError> {
    let mut len: usize = 0;

    if let Some(v) = props.payload_format_indicator {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x01 });
        }
        len += 2;
    }
    if props.message_expiry_interval.is_some() {
        len += 5;
    }
    if let Some(s) = &props.content_type {
        len += 1 + check_utf8(s)?;
    }
    if let Some(s) = &props.response_topic {
        len += 1 + check_utf8(s)?;
    }
    if let Some(b) = &props.correlation_data {
        len += 1 + check_binary(b)?;
    }
    for &sub_id in &props.subscription_identifiers {
        if sub_id == 0 {
            return Err(CodecError::InvalidPropertyValue { id: 0x0B });
        }
        len += 1 + remaining_length_size(sub_id as usize)?;
    }
    if props.session_expiry_interval.is_some() {
        len += 5;
    }
    if let Some(s) = &props.assigned_client_identifier {
        len += 1 + check_utf8(s)?;
    }
    if props.server_keep_alive.is_some() {
        len += 3;
    }
    if let Some(s) = &props.authentication_method {
        len += 1 + check_utf8(s)?;
    }
    if let Some(b) = &props.authentication_data {
        len += 1 + check_binary(b)?;
    }
    if let Some(v) = props.request_problem_information {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x17 });
        }
        len += 2;
    }
    if props.will_delay_interval.is_some() {
        len += 5;
    }
    if let Some(v) = props.request_response_information {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x19 });
        }
        len += 2;
    }
    if let Some(s) = &props.response_information {
        len += 1 + check_utf8(s)?;
    }
    if let Some(s) = &props.server_reference {
        len += 1 + check_utf8(s)?;
    }
    if let Some(s) = &props.reason_string {
        len += 1 + check_utf8(s)?;
    }
    if let Some(v) = props.receive_maximum {
        if v == 0 {
            return Err(CodecError::InvalidPropertyValue { id: 0x21 });
        }
        len += 3;
    }
    if props.topic_alias_maximum.is_some() {
        len += 3;
    }
    if let Some(v) = props.topic_alias {
        if v == 0 {
            return Err(CodecError::InvalidPropertyValue { id: 0x23 });
        }
        len += 3;
    }
    if let Some(v) = props.maximum_qos {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x24 });
        }
        len += 2;
    }
    if let Some(v) = props.retain_available {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x25 });
        }
        len += 2;
    }
    for (k, v) in &props.user_properties {
        len += 1 + check_utf8(k)? + check_utf8(v)?;
    }
    if let Some(v) = props.maximum_packet_size {
        if v == 0 {
            return Err(CodecError::InvalidPropertyValue { id: 0x27 });
        }
        len += 5;
    }
    if let Some(v) = props.wildcard_subscription_available {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x28 });
        }
        len += 2;
    }
    if let Some(v) = props.subscription_identifier_available {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x29 });
        }
        len += 2;
    }
    if let Some(v) = props.shared_subscription_available {
        if v > 1 {
            return Err(CodecError::InvalidPropertyValue { id: 0x2A });
        }
        len += 2;
    }

    Ok(len)
}

/// Computes total encoded size of an MQTT 5.0 Properties block (length prefix + body).
pub(crate) fn properties_encoded_len(props: &Properties) -> Result<usize, CodecError> {
    let body_len = properties_body_len(props)?;
    Ok(remaining_length_size(body_len)? + body_len)
}

/// Encodes an MQTT 5.0 Properties block (length prefix + body) into `dst`.
pub(crate) fn encode_properties(props: &Properties, dst: &mut BytesMut) -> Result<(), CodecError> {
    let body_len = properties_body_len(props)?;
    encode_remaining_length(body_len, dst)?;

    if let Some(v) = props.payload_format_indicator {
        dst.put_u8(0x01);
        dst.put_u8(v);
    }
    if let Some(v) = props.message_expiry_interval {
        dst.put_u8(0x02);
        dst.put_u32(v);
    }
    if let Some(s) = &props.content_type {
        dst.put_u8(0x03);
        write_binary(s.as_bytes(), dst);
    }
    if let Some(s) = &props.response_topic {
        dst.put_u8(0x08);
        write_binary(s.as_bytes(), dst);
    }
    if let Some(b) = &props.correlation_data {
        dst.put_u8(0x09);
        write_binary(b, dst);
    }
    for &sub_id in &props.subscription_identifiers {
        dst.put_u8(0x0B);
        encode_remaining_length(sub_id as usize, dst)?;
    }
    if let Some(v) = props.session_expiry_interval {
        dst.put_u8(0x11);
        dst.put_u32(v);
    }
    if let Some(s) = &props.assigned_client_identifier {
        dst.put_u8(0x12);
        write_binary(s.as_bytes(), dst);
    }
    if let Some(v) = props.server_keep_alive {
        dst.put_u8(0x13);
        dst.put_u16(v);
    }
    if let Some(s) = &props.authentication_method {
        dst.put_u8(0x15);
        write_binary(s.as_bytes(), dst);
    }
    if let Some(b) = &props.authentication_data {
        dst.put_u8(0x16);
        write_binary(b, dst);
    }
    if let Some(v) = props.request_problem_information {
        dst.put_u8(0x17);
        dst.put_u8(v);
    }
    if let Some(v) = props.will_delay_interval {
        dst.put_u8(0x18);
        dst.put_u32(v);
    }
    if let Some(v) = props.request_response_information {
        dst.put_u8(0x19);
        dst.put_u8(v);
    }
    if let Some(s) = &props.response_information {
        dst.put_u8(0x1A);
        write_binary(s.as_bytes(), dst);
    }
    if let Some(s) = &props.server_reference {
        dst.put_u8(0x1C);
        write_binary(s.as_bytes(), dst);
    }
    if let Some(s) = &props.reason_string {
        dst.put_u8(0x1F);
        write_binary(s.as_bytes(), dst);
    }
    if let Some(v) = props.receive_maximum {
        dst.put_u8(0x21);
        dst.put_u16(v);
    }
    if let Some(v) = props.topic_alias_maximum {
        dst.put_u8(0x22);
        dst.put_u16(v);
    }
    if let Some(v) = props.topic_alias {
        dst.put_u8(0x23);
        dst.put_u16(v);
    }
    if let Some(v) = props.maximum_qos {
        dst.put_u8(0x24);
        dst.put_u8(v);
    }
    if let Some(v) = props.retain_available {
        dst.put_u8(0x25);
        dst.put_u8(v);
    }
    for (k, v) in &props.user_properties {
        dst.put_u8(0x26);
        write_binary(k.as_bytes(), dst);
        write_binary(v.as_bytes(), dst);
    }
    if let Some(v) = props.maximum_packet_size {
        dst.put_u8(0x27);
        dst.put_u32(v);
    }
    if let Some(v) = props.wildcard_subscription_available {
        dst.put_u8(0x28);
        dst.put_u8(v);
    }
    if let Some(v) = props.subscription_identifier_available {
        dst.put_u8(0x29);
        dst.put_u8(v);
    }
    if let Some(v) = props.shared_subscription_available {
        dst.put_u8(0x2A);
        dst.put_u8(v);
    }

    Ok(())
}
