use crate::types::PacketType;
use thiserror::Error;

/// Errors returned while decoding or encoding MQTT packets.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CodecError {
    #[error("packet size {size} exceeds maximum allowed {max} bytes")]
    PacketTooLarge { size: usize, max: usize },

    #[error("malformed variable-length remaining length field")]
    MalformedRemainingLength,

    #[error("invalid MQTT packet type: {0}")]
    InvalidPacketType(u8),

    #[error("invalid fixed header flags 0x{flags:x} for packet type {packet_type:?}")]
    InvalidHeaderFlags { packet_type: PacketType, flags: u8 },

    #[error("invalid protocol name: {0:?}")]
    InvalidProtocolName(String),

    #[error("unsupported protocol version: {0}")]
    UnsupportedProtocolVersion(u8),

    #[error("invalid CONNECT flags byte: 0x{0:02x}")]
    InvalidConnectFlags(u8),

    #[error("invalid QoS level: {0}")]
    InvalidQoS(u8),

    #[error("invalid CONNACK flags byte: 0x{0:02x}")]
    InvalidConnAckFlags(u8),

    #[error("invalid CONNACK return code: {0}")]
    InvalidConnectReturnCode(u8),

    #[error("invalid SUBACK return code: 0x{0:02x}")]
    InvalidSubAckReturnCode(u8),

    #[error("invalid UTF-8 string (invalid encoding or contains NUL character)")]
    InvalidUtf8,

    #[error("invalid topic name: {0:?}")]
    InvalidTopicName(String),

    #[error("invalid topic filter: {0:?}")]
    InvalidTopicFilter(String),

    #[error("packet identifier must be non-zero")]
    ZeroPacketId,

    #[error("packet must contain at least one topic filter or return code")]
    EmptyFilters,

    #[error("unexpected {remaining} trailing byte(s) in {packet_type:?} packet")]
    TrailingBytes {
        packet_type: PacketType,
        remaining: usize,
    },

    #[error("truncated packet: remaining length ended before required fields")]
    TruncatedPacket,

    #[error("encoded string or binary field length {0} exceeds u16::MAX")]
    FieldTooLong(usize),

    #[error("inconsistent packet state: {0}")]
    InvalidPacket(&'static str),
}
