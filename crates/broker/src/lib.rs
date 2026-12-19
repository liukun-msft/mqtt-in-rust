//! Core MQTT 3.1.1 & 5.0 broker library.

pub mod cli;
pub mod client;
pub mod connection;
pub mod events;
pub mod recorder;
pub mod router;
pub mod server;
pub mod tls;
pub mod trie;
pub mod tui;

pub use events::{BrokerEvent, DisconnectReason, EventBus, spawn_traffic_logger};
pub use recorder::{RecordedMessage, ReplayOptions, load_recording, run_replay, spawn_recorder};
pub use server::{Broker, BrokerConfig, DEFAULT_BIND_ADDR};
pub use tls::TlsConfig;
pub use trie::{MatchResult, MatchedSub, SubscriptionEntry, TopicTrie};
pub use tui::{TuiState, TuiTab, run_tui};
