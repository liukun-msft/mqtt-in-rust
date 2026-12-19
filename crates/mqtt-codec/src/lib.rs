//! Pure Sans-IO MQTT 3.1.1 packet codec (with forward-compatible IR for MQTT 5.0).

pub mod codec;
pub mod error;
pub mod packet;
pub mod topic;
pub mod types;

#[cfg(test)]
mod tests;

pub use codec::{
    CodecConfig, DEFAULT_MAX_PACKET_SIZE, MAX_REMAINING_LENGTH, decode_packet,
    decode_remaining_length, encode_packet, encode_remaining_length, remaining_length_size,
};
pub use error::CodecError;
pub use packet::{
    ConnAckPacket, ConnectPacket, DisconnectPacket, Packet, PubAckPacket, PubCompPacket,
    PubRecPacket, PubRelPacket, PublishPacket, SubAckPacket, SubscribePacket, UnsubAckPacket,
    UnsubscribePacket,
};
pub use topic::{is_sys_topic, topic_matches, validate_topic_filter, validate_topic_name};
pub use types::{
    ConnectReturnCode, LastWill, PacketType, Properties, ProtocolVersion, QoS, SubAckCode,
    SubscribeFilter,
};
