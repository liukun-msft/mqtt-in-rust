use crate::events::{BrokerEvent, EventBus};
use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::{Bytes, BytesMut};
use mqtt_codec::{
    CodecConfig, ConnectPacket, ConnectReturnCode, DisconnectPacket, Packet, Properties,
    ProtocolVersion, PubRelPacket, PublishPacket, QoS, ReasonCode, decode_packet_v,
    encode_packet_v, validate_topic_name,
};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use tracing::{info, warn};

/// One recorded MQTT publish message persisted as a JSONL line.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordedMessage {
    pub ts_ms: u64,
    pub client_id: String,
    pub topic: String,
    pub qos: u8,
    pub retain: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_utf8: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
}

impl RecordedMessage {
    #[must_use]
    pub fn from_publish(
        client_id: String,
        topic: String,
        qos: QoS,
        retain: bool,
        payload: &[u8],
    ) -> Self {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let payload_utf8 = std::str::from_utf8(payload).ok().map(str::to_owned);
        let payload_base64 = Some(BASE64.encode(payload));
        Self {
            ts_ms,
            client_id,
            topic,
            qos: qos.as_u8(),
            retain,
            payload_utf8,
            payload_base64,
        }
    }

    pub fn decode_payload(&self) -> Result<Bytes> {
        if let Some(b64) = &self.payload_base64 {
            let raw = BASE64
                .decode(b64)
                .context("invalid base64 payload in recorded JSONL")?;
            return Ok(Bytes::from(raw));
        }
        if let Some(text) = &self.payload_utf8 {
            return Ok(Bytes::from(text.as_bytes().to_vec()));
        }
        Ok(Bytes::new())
    }
}

/// Spawns a decoupled background task that records `MessagePublished` events to a JSONL file.
pub fn spawn_recorder(event_bus: &EventBus, path: PathBuf) -> Result<tokio::task::JoinHandle<()>> {
    let file = File::create(&path)
        .with_context(|| format!("failed to create recording file: {}", path.display()))?;
    let mut writer = BufWriter::new(file);
    let mut rx = event_bus.subscribe();

    info!(path = %path.display(), "recording MQTT traffic to JSONL");

    let handle = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(BrokerEvent::MessagePublished {
                    client_id,
                    topic,
                    qos,
                    retain,
                    payload,
                    ..
                }) => {
                    let rec =
                        RecordedMessage::from_publish(client_id, topic, qos, retain, &payload);
                    match serde_json::to_string(&rec) {
                        Ok(line) => {
                            if let Err(err) =
                                writeln!(writer, "{line}").and_then(|()| writer.flush())
                            {
                                warn!(error = %err, "failed to write recorded MQTT message");
                                break;
                            }
                        }
                        Err(err) => {
                            warn!(error = %err, "failed to serialize recorded MQTT message");
                        }
                    }
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    warn!(skipped, "traffic recorder lagged behind event bus");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
        let _ = writer.flush();
    });

    Ok(handle)
}

/// Reads all recorded messages from a JSONL file.
pub fn load_recording(path: &Path) -> Result<Vec<RecordedMessage>> {
    let file = File::open(path)
        .with_context(|| format!("failed to open recording file: {}", path.display()))?;
    let reader = BufReader::new(file);
    let mut records = Vec::new();

    for (idx, line_res) in reader.lines().enumerate() {
        let line = line_res.with_context(|| format!("failed reading line {}", idx + 1))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: RecordedMessage = serde_json::from_str(trimmed)
            .with_context(|| format!("invalid JSONL record at line {}", idx + 1))?;
        validate_topic_name(&rec.topic)
            .with_context(|| format!("invalid topic in recording at line {}", idx + 1))?;
        records.push(rec);
    }

    Ok(records)
}

/// Options for the built-in `replay` subcommand.
#[derive(Debug, Clone)]
pub struct ReplayOptions {
    pub file: PathBuf,
    pub host: String,
    pub port: u16,
    pub protocol: ProtocolVersion,
    pub speed: f64,
    pub no_delay: bool,
    pub repeat: bool,
    pub client_id: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
}

/// Replays a recorded JSONL traffic capture against an MQTT broker.
pub async fn run_replay(opts: ReplayOptions) -> Result<usize> {
    if opts.speed <= 0.0 {
        bail!("replay speed multiplier must be positive");
    }

    let records = load_recording(&opts.file)?;
    if records.is_empty() {
        return Ok(0);
    }

    let config = CodecConfig::default();
    let version = opts.protocol;
    let client_id = opts
        .client_id
        .unwrap_or_else(|| format!("mqtt-in-rust-replay-{}", std::process::id()));

    let addr = format!("{}:{}", opts.host, opts.port);
    let mut stream = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("failed to connect to broker at {addr}"))?;
    let _ = stream.set_nodelay(true);

    send_pkt(
        &mut stream,
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: version,
            clean_session: true,
            keep_alive: 60,
            client_id,
            last_will: None,
            username: opts.username,
            password: opts.password.map(|p| Bytes::from(p.into_bytes())),
            properties: Properties::default(),
        })),
        version,
        &config,
    )
    .await?;

    let mut in_buf = BytesMut::with_capacity(4096);
    match recv_pkt(&mut stream, &mut in_buf, version, &config).await? {
        Packet::ConnAck(ack) => {
            let ok = match version {
                ProtocolVersion::V311 => ack.return_code == ConnectReturnCode::Accepted,
                ProtocolVersion::V50 => ack.reason_code == ReasonCode::Success,
            };
            if !ok {
                bail!("broker rejected replay CONNECT: {:?}", ack.reason_code);
            }
        }
        other => bail!("expected CONNACK, got {:?}", other.packet_type()),
    }

    let mut next_pid: u16 = 1;
    let mut sent_total: usize = 0;

    loop {
        let mut prev_ts: Option<u64> = None;

        for rec in &records {
            if !opts.no_delay
                && let Some(prev) = prev_ts
            {
                let delta_ms = rec.ts_ms.saturating_sub(prev);
                if delta_ms > 0 {
                    let scaled_ms = ((delta_ms as f64) / opts.speed).round() as u64;
                    if scaled_ms > 0 {
                        tokio::select! {
                            () = tokio::time::sleep(Duration::from_millis(scaled_ms)) => {}
                            _ = tokio::signal::ctrl_c() => {
                                let _ = send_pkt(
                                    &mut stream,
                                    &Packet::Disconnect(DisconnectPacket::default()),
                                    version,
                                    &config,
                                ).await;
                                return Ok(sent_total);
                            }
                        }
                    }
                }
            }
            prev_ts = Some(rec.ts_ms);

            let qos = QoS::try_from(rec.qos).unwrap_or(QoS::AtMostOnce);
            let payload = rec.decode_payload()?;
            let packet_id = if qos == QoS::AtMostOnce {
                None
            } else {
                let id = next_pid;
                next_pid = if id == u16::MAX { 1 } else { id + 1 };
                Some(id)
            };

            send_pkt(
                &mut stream,
                &Packet::Publish(PublishPacket {
                    dup: false,
                    qos,
                    retain: rec.retain,
                    topic: rec.topic.clone(),
                    packet_id,
                    payload,
                    properties: Properties::default(),
                }),
                version,
                &config,
            )
            .await?;

            match (qos, packet_id) {
                (QoS::AtLeastOnce, Some(pid)) => {
                    wait_for_ack(
                        &mut stream,
                        &mut in_buf,
                        version,
                        &config,
                        |p| matches!(p, Packet::PubAck(a) if a.packet_id == pid),
                    )
                    .await?;
                }
                (QoS::ExactlyOnce, Some(pid)) => {
                    wait_for_ack(
                        &mut stream,
                        &mut in_buf,
                        version,
                        &config,
                        |p| matches!(p, Packet::PubRec(r) if r.packet_id == pid),
                    )
                    .await?;
                    send_pkt(
                        &mut stream,
                        &Packet::PubRel(PubRelPacket::new(pid)),
                        version,
                        &config,
                    )
                    .await?;
                    wait_for_ack(
                        &mut stream,
                        &mut in_buf,
                        version,
                        &config,
                        |p| matches!(p, Packet::PubComp(c) if c.packet_id == pid),
                    )
                    .await?;
                }
                _ => {}
            }

            sent_total += 1;
        }

        if !opts.repeat {
            break;
        }
    }

    let _ = send_pkt(
        &mut stream,
        &Packet::Disconnect(DisconnectPacket::default()),
        version,
        &config,
    )
    .await;
    let _ = stream.shutdown().await;
    Ok(sent_total)
}

async fn send_pkt(
    stream: &mut TcpStream,
    packet: &Packet,
    version: ProtocolVersion,
    config: &CodecConfig,
) -> Result<()> {
    let mut buf = BytesMut::with_capacity(128);
    encode_packet_v(packet, version, &mut buf, config)?;
    stream.write_all(&buf).await?;
    Ok(())
}

async fn recv_pkt(
    stream: &mut TcpStream,
    buf: &mut BytesMut,
    version: ProtocolVersion,
    config: &CodecConfig,
) -> Result<Packet> {
    loop {
        if let Some(pkt) = decode_packet_v(buf, version, config)? {
            return Ok(pkt);
        }
        let n = stream.read_buf(buf).await?;
        if n == 0 {
            bail!("broker closed connection during replay");
        }
    }
}

async fn wait_for_ack<F>(
    stream: &mut TcpStream,
    buf: &mut BytesMut,
    version: ProtocolVersion,
    config: &CodecConfig,
    pred: F,
) -> Result<()>
where
    F: Fn(&Packet) -> bool,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pkt = recv_pkt(stream, buf, version, config).await?;
            if pred(&pkt) {
                return Ok(());
            }
        }
    })
    .await
    .context("timed out waiting for broker acknowledgment during replay")?
}
