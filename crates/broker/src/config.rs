use crate::acl::{Acl, AclUserRule};
use crate::server::{BrokerConfig, DEFAULT_CLIENT_CHANNEL_CAPACITY, DEFAULT_CONNECT_TIMEOUT};
use crate::tls::TlsConfig;
use anyhow::{Context, Result};
use mqtt_codec::DEFAULT_MAX_PACKET_SIZE;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Default `$SYS/broker/*` publish interval (10 seconds).
pub const DEFAULT_SYS_INTERVAL_SECS: u64 = 10;

/// Declarative TOML configuration file format (`mqtt-in-rust.toml`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FileConfig {
    #[serde(default)]
    pub server: ServerFileConfig,
    #[serde(default)]
    pub tls: Option<TlsFileConfig>,
    #[serde(default)]
    pub auth: AuthFileConfig,
    #[serde(default)]
    pub sys: SysFileConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerFileConfig {
    #[serde(default = "default_host")]
    pub host: IpAddr,
    #[serde(default = "default_port")]
    pub port: u16,
    /// Optional WebSocket listener port (e.g. 8083). Disabled when omitted.
    #[serde(default)]
    pub ws_port: Option<u16>,
    #[serde(default = "default_max_packet_size")]
    pub max_packet_size: usize,
    #[serde(default = "default_client_queue_size")]
    pub client_queue_size: usize,
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,
}

impl Default for ServerFileConfig {
    fn default() -> Self {
        Self {
            host: default_host(),
            port: default_port(),
            ws_port: None,
            max_packet_size: default_max_packet_size(),
            client_queue_size: default_client_queue_size(),
            connect_timeout_secs: default_connect_timeout_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsFileConfig {
    pub cert: PathBuf,
    pub key: PathBuf,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuthFileConfig {
    /// Map of `username = "password"`. Empty disables authentication.
    #[serde(default)]
    pub users: HashMap<String, String>,
    /// Optional per-user topic ACL rules. Use `"*"` as the default fallback user.
    #[serde(default)]
    pub acl: HashMap<String, AclUserRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SysFileConfig {
    /// Interval in seconds to publish `$SYS/broker/*` retained metrics (`0` disables `$SYS`).
    #[serde(default = "default_sys_interval_secs")]
    pub interval_secs: u64,
}

impl Default for SysFileConfig {
    fn default() -> Self {
        Self {
            interval_secs: DEFAULT_SYS_INTERVAL_SECS,
        }
    }
}

fn default_host() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}
const fn default_port() -> u16 {
    1883
}
const fn default_max_packet_size() -> usize {
    DEFAULT_MAX_PACKET_SIZE
}
const fn default_client_queue_size() -> usize {
    DEFAULT_CLIENT_CHANNEL_CAPACITY
}
const fn default_connect_timeout_secs() -> u64 {
    DEFAULT_CONNECT_TIMEOUT.as_secs()
}
const fn default_sys_interval_secs() -> u64 {
    DEFAULT_SYS_INTERVAL_SECS
}

impl FileConfig {
    /// Loads and parses a TOML configuration file from disk.
    pub fn from_file(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {}", path.display()))?;
        Self::from_toml_str(&content)
            .with_context(|| format!("failed to parse TOML config: {}", path.display()))
    }

    /// Parses a TOML configuration string.
    pub fn from_toml_str(s: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(s)?;
        Ok(cfg)
    }

    /// Converts this file configuration into a runtime `BrokerConfig`.
    pub fn into_broker_config(self) -> Result<BrokerConfig> {
        let tls = match self.tls {
            Some(t) => Some(TlsConfig::from_pem_files(&t.cert, &t.key)?),
            None => None,
        };
        let mut acl = Acl::new();
        for (user, rule) in self.auth.acl {
            acl.add_rule(user, rule)
                .context("invalid topic filter in [auth.acl]")?;
        }
        let ws_bind_addr = self
            .server
            .ws_port
            .map(|p| SocketAddr::new(self.server.host, p));
        let sys_interval = if self.sys.interval_secs == 0 {
            None
        } else {
            Some(Duration::from_secs(self.sys.interval_secs))
        };

        Ok(BrokerConfig {
            bind_addr: SocketAddr::new(self.server.host, self.server.port),
            ws_bind_addr,
            max_packet_size: self.server.max_packet_size,
            client_channel_capacity: self.server.client_queue_size,
            connect_timeout: Duration::from_secs(self.server.connect_timeout_secs),
            users: self.auth.users,
            acl,
            tls,
            sys_interval,
        })
    }
}

/// Returns a well-documented starter `mqtt-in-rust.toml` template.
#[must_use]
pub const fn default_config_template() -> &'static str {
    r##"# mqtt-in-rust configuration file
# Any CLI flag passed to `mqtt-in-rust serve` overrides values set here.

[server]
host = "127.0.0.1"
port = 1883
# Uncomment to enable MQTT over WebSocket (ws://127.0.0.1:8083/mqtt)
# ws_port = 8083
max_packet_size = 1048576
client_queue_size = 256
connect_timeout_secs = 10

[sys]
# Publish $SYS/broker/* retained metrics every N seconds (0 disables $SYS)
interval_secs = 10

# [tls]
# cert = "cert.pem"
# key = "key.pem"

[auth]
# Leave [auth.users] empty to allow anonymous connections.
[auth.users]
# alice = "secret"
# sensor = "sensor-pass"

# Optional per-user Topic ACLs. Use "*" for default fallback rules.
# [auth.acl.alice]
# publish = ["#"]
# subscribe = ["#", "$SYS/#"]
#
# [auth.acl.sensor]
# publish = ["sensors/+/telemetry"]
# subscribe = ["commands/sensor/#"]
"##
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_template_and_custom_acl_config() {
        let base = FileConfig::from_toml_str(default_config_template()).unwrap();
        assert_eq!(base.server.port, 1883);
        assert!(base.server.ws_port.is_none());
        assert_eq!(base.sys.interval_secs, 10);

        let custom = r#"
[server]
host = "0.0.0.0"
port = 2883
ws_port = 8083

[sys]
interval_secs = 5

[auth.users]
alice = "pass1"
sensor = "pass2"

[auth.acl.sensor]
publish = ["sensors/+/temp"]
subscribe = ["commands/#"]
"#;
        let parsed = FileConfig::from_toml_str(custom).unwrap();
        let broker_cfg = parsed.into_broker_config().unwrap();
        assert_eq!(broker_cfg.bind_addr.port(), 2883);
        assert_eq!(broker_cfg.ws_bind_addr.unwrap().port(), 8083);
        assert_eq!(broker_cfg.sys_interval, Some(Duration::from_secs(5)));
        assert!(
            broker_cfg
                .acl
                .can_publish(Some("sensor"), "sensors/r1/temp")
        );
        assert!(!broker_cfg.acl.can_publish(Some("sensor"), "admin/reset"));
    }
}
