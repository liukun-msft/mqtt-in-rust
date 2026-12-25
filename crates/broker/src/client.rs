use crate::tls::{ClientStream, ClientTlsOptions, connect_client_stream};
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use mqtt_codec::{
    CodecConfig, ConnectPacket, ConnectReturnCode, DisconnectPacket, Packet, Properties,
    ProtocolVersion, PubAckPacket, PubCompPacket, PubRecPacket, PubRelPacket, PublishPacket, QoS,
    ReasonCode, SubscribeFilter, SubscribePacket, decode_packet_v, encode_packet_v,
    validate_topic_filter, validate_topic_name,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Options for the built-in `pub` command.
#[derive(Debug, Clone)]
pub struct PubOptions {
    pub host: String,
    pub port: u16,
    pub protocol: ProtocolVersion,
    pub topic: String,
    pub message: String,
    pub qos: QoS,
    pub retain: bool,
    pub client_id: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub tls: ClientTlsOptions,
    pub message_expiry: Option<u32>,
    pub content_type: Option<String>,
    pub user_properties: Vec<(String, String)>,
}

/// Options for the built-in `sub` command.
#[derive(Debug, Clone)]
pub struct SubOptions {
    pub host: String,
    pub port: u16,
    pub protocol: ProtocolVersion,
    pub topic: String,
    pub qos: QoS,
    pub client_id: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub tls: ClientTlsOptions,
    pub keep_alive: u16,
    pub count: Option<usize>,
}

fn default_client_id(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() % 1_000_000)
        .unwrap_or(0);
    format!("mqtt-in-rust-{prefix}-{}-{nanos}", std::process::id())
}

async fn send_packet(
    stream: &mut ClientStream,
    packet: &Packet,
    version: ProtocolVersion,
    config: &CodecConfig,
) -> Result<()> {
    let mut buf = BytesMut::with_capacity(128);
    encode_packet_v(packet, version, &mut buf, config)?;
    stream.write_all(&buf).await?;
    Ok(())
}

async fn recv_packet(
    stream: &mut ClientStream,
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
            bail!("broker closed the connection unexpectedly");
        }
    }
}

struct ConnectParams<'a> {
    host: &'a str,
    port: u16,
    version: ProtocolVersion,
    client_id: String,
    username: Option<String>,
    password: Option<String>,
    tls: &'a ClientTlsOptions,
    keep_alive: u16,
}

async fn connect_client(
    params: ConnectParams<'_>,
    config: &CodecConfig,
) -> Result<(ClientStream, BytesMut)> {
    let mut stream = connect_client_stream(params.host, params.port, params.tls).await?;

    send_packet(
        &mut stream,
        &Packet::Connect(Box::new(ConnectPacket {
            protocol_version: params.version,
            clean_session: true,
            keep_alive: params.keep_alive,
            client_id: params.client_id,
            last_will: None,
            username: params.username,
            password: params.password.map(|p| Bytes::from(p.into_bytes())),
            properties: Properties::default(),
        })),
        params.version,
        config,
    )
    .await?;

    let mut buf = BytesMut::with_capacity(4096);
    match recv_packet(&mut stream, &mut buf, params.version, config).await? {
        Packet::ConnAck(ack) => {
            let ok = match params.version {
                ProtocolVersion::V311 => ack.return_code == ConnectReturnCode::Accepted,
                ProtocolVersion::V50 => ack.reason_code == ReasonCode::Success,
            };
            if ok {
                Ok((stream, buf))
            } else {
                bail!("broker rejected CONNECT: {:?}", ack.reason_code);
            }
        }
        other => bail!("expected CONNACK, got {:?}", other.packet_type()),
    }
}

/// Executes the built-in `pub` command: connects, publishes one message, and disconnects.
pub async fn run_pub(opts: PubOptions) -> Result<()> {
    validate_topic_name(&opts.topic)?;
    let config = CodecConfig::default();
    let client_id = opts.client_id.unwrap_or_else(|| default_client_id("pub"));
    let version = opts.protocol;

    let (mut stream, mut buf) = connect_client(
        ConnectParams {
            host: &opts.host,
            port: opts.port,
            version,
            client_id,
            username: opts.username,
            password: opts.password,
            tls: &opts.tls,
            keep_alive: 30,
        },
        &config,
    )
    .await?;

    let packet_id = if opts.qos == QoS::AtMostOnce {
        None
    } else {
        Some(1)
    };

    let properties = Properties {
        message_expiry_interval: opts.message_expiry,
        content_type: opts.content_type,
        user_properties: opts.user_properties,
        ..Properties::default()
    };

    send_packet(
        &mut stream,
        &Packet::Publish(PublishPacket {
            dup: false,
            qos: opts.qos,
            retain: opts.retain,
            topic: opts.topic.clone(),
            packet_id,
            payload: Bytes::from(opts.message.into_bytes()),
            properties,
        }),
        version,
        &config,
    )
    .await?;

    match opts.qos {
        QoS::AtMostOnce => {}
        QoS::AtLeastOnce => {
            match tokio::time::timeout(
                Duration::from_secs(5),
                recv_packet(&mut stream, &mut buf, version, &config),
            )
            .await
            .context("timed out waiting for PUBACK")??
            {
                Packet::PubAck(ack) if ack.packet_id == 1 => {}
                other => bail!("expected PUBACK(1), got {:?}", other.packet_type()),
            }
        }
        QoS::ExactlyOnce => {
            match tokio::time::timeout(
                Duration::from_secs(5),
                recv_packet(&mut stream, &mut buf, version, &config),
            )
            .await
            .context("timed out waiting for PUBREC")??
            {
                Packet::PubRec(rec) if rec.packet_id == 1 => {}
                other => bail!("expected PUBREC(1), got {:?}", other.packet_type()),
            }
            send_packet(
                &mut stream,
                &Packet::PubRel(PubRelPacket::new(1)),
                version,
                &config,
            )
            .await?;
            match tokio::time::timeout(
                Duration::from_secs(5),
                recv_packet(&mut stream, &mut buf, version, &config),
            )
            .await
            .context("timed out waiting for PUBCOMP")??
            {
                Packet::PubComp(comp) if comp.packet_id == 1 => {}
                other => bail!("expected PUBCOMP(1), got {:?}", other.packet_type()),
            }
        }
    }

    send_packet(
        &mut stream,
        &Packet::Disconnect(DisconnectPacket::default()),
        version,
        &config,
    )
    .await?;
    let _ = stream.shutdown().await;
    Ok(())
}

/// Executes the built-in `sub` command: connects, subscribes, and prints incoming messages.
pub async fn run_sub(opts: SubOptions) -> Result<()> {
    validate_topic_filter(&opts.topic)?;
    let config = CodecConfig::default();
    let client_id = opts.client_id.unwrap_or_else(|| default_client_id("sub"));
    let version = opts.protocol;

    let (mut stream, mut buf) = connect_client(
        ConnectParams {
            host: &opts.host,
            port: opts.port,
            version,
            client_id,
            username: opts.username,
            password: opts.password,
            tls: &opts.tls,
            keep_alive: opts.keep_alive,
        },
        &config,
    )
    .await?;

    send_packet(
        &mut stream,
        &Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new(opts.topic.clone(), opts.qos)],
            properties: Properties::default(),
        }),
        version,
        &config,
    )
    .await?;

    let mut received: usize = 0;

    // Wait for SUBACK.
    loop {
        match recv_packet(&mut stream, &mut buf, version, &config).await? {
            Packet::SubAck(ack) if ack.packet_id == 1 => {
                if let Some(&code) = ack.return_codes.first()
                    && (code as u8) >= 0x80
                {
                    bail!("subscription to {:?} rejected: {:?}", opts.topic, code);
                }
                break;
            }
            Packet::Publish(p) => {
                handle_inbound_publish(&mut stream, &p, version, &config).await?;
                received += 1;
            }
            _ => {}
        }
    }

    let ping_interval = if opts.keep_alive > 0 {
        Duration::from_secs(u64::from(opts.keep_alive).max(2) / 2)
    } else {
        Duration::from_secs(3600)
    };
    let mut ping_timer = tokio::time::interval(ping_interval);
    ping_timer.tick().await;

    loop {
        if let Some(limit) = opts.count
            && received >= limit
        {
            break;
        }

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                break;
            }
            _ = ping_timer.tick(), if opts.keep_alive > 0 => {
                send_packet(&mut stream, &Packet::PingReq, version, &config).await?;
            }
            pkt_res = recv_packet(&mut stream, &mut buf, version, &config) => {
                match pkt_res? {
                    Packet::Publish(p) => {
                        handle_inbound_publish(&mut stream, &p, version, &config).await?;
                        received += 1;
                    }
                    Packet::PubRel(rel) => {
                        send_packet(
                            &mut stream,
                            &Packet::PubComp(PubCompPacket::new(rel.packet_id)),
                            version,
                            &config,
                        )
                        .await?;
                    }
                    Packet::PingResp => {}
                    other => {
                        tracing::debug!(packet = ?other.packet_type(), "ignored packet");
                    }
                }
            }
        }
    }

    let _ = send_packet(
        &mut stream,
        &Packet::Disconnect(DisconnectPacket::default()),
        version,
        &config,
    )
    .await;
    let _ = stream.shutdown().await;
    Ok(())
}

async fn handle_inbound_publish(
    stream: &mut ClientStream,
    p: &PublishPacket,
    version: ProtocolVersion,
    config: &CodecConfig,
) -> Result<()> {
    print_received(p);
    match (p.qos, p.packet_id) {
        (QoS::AtLeastOnce, Some(pid)) => {
            send_packet(
                stream,
                &Packet::PubAck(PubAckPacket::new(pid)),
                version,
                config,
            )
            .await?;
        }
        (QoS::ExactlyOnce, Some(pid)) => {
            send_packet(
                stream,
                &Packet::PubRec(PubRecPacket::new(pid)),
                version,
                config,
            )
            .await?;
        }
        _ => {}
    }
    Ok(())
}

fn print_received(p: &PublishPacket) {
    let payload_str = String::from_utf8_lossy(&p.payload);
    let retain_tag = if p.retain { " [retained]" } else { "" };
    println!(
        "[{} | qos={}{}] {}",
        p.topic,
        p.qos.as_u8(),
        retain_tag,
        payload_str
    );
}
