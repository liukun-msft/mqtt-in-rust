//! Core MQTT 3.1.1 & 5.0 broker library.

pub mod acl;
pub mod bench;
pub mod cli;
pub mod client;
pub mod config;
pub mod connection;
pub mod events;
pub mod recorder;
pub mod router;
pub mod server;
pub mod tls;
pub mod trie;
pub mod tui;
pub mod ws;

pub use acl::{Acl, AclUserRule};
pub use bench::{BenchOptions, BenchReport, run_bench};
pub use config::{FileConfig, default_config_template};
pub use events::{BrokerEvent, DisconnectReason, EventBus, spawn_traffic_logger};
pub use recorder::{RecordedMessage, ReplayOptions, load_recording, run_replay, spawn_recorder};
pub use server::{Broker, BrokerConfig, DEFAULT_BIND_ADDR};
pub use tls::{ClientTlsOptions, TlsConfig};
pub use trie::{MatchResult, MatchedSub, SubscriptionEntry, TopicTrie};
pub use tui::{TuiState, TuiTab, run_tui};
