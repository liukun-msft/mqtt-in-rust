//! Pure Sans-IO MQTT 3.1.1 & 5.0 packet codec.

pub mod codec;
pub mod error;
pub mod packet;
pub mod properties;
pub mod topic;
pub mod types;

#[cfg(test)]
mod tests;

pub use codec::{
    CodecConfig, DEFAULT_MAX_PACKET_SIZE, MAX_REMAINING_LENGTH, decode_packet, decode_packet_v,
    decode_remaining_length, encode_packet, encode_packet_v, encode_remaining_length,
    remaining_length_size,
};
pub use error::CodecError;
pub use packet::{
    AuthPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, Packet, PubAckPacket,
    PubCompPacket, PubRecPacket, PubRelPacket, PublishPacket, SubAckPacket, SubscribePacket,
    UnsubAckPacket, UnsubscribePacket,
};
pub use topic::{
    SHARED_SUBSCRIPTION_PREFIX, is_sys_topic, parse_shared_filter, topic_matches,
    validate_topic_filter, validate_topic_name,
};
pub use types::{
    ConnectReturnCode, LastWill, PacketType, Properties, ProtocolVersion, QoS, ReasonCode,
    RetainHandling, SubAckCode, SubscribeFilter,
};
