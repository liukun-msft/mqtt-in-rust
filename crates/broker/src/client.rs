use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use mqtt_codec::{
    CodecConfig, ConnectPacket, ConnectReturnCode, DisconnectPacket, Packet, Properties,
    ProtocolVersion, PubAckPacket, PublishPacket, QoS, SubAckCode, SubscribeFilter,
    SubscribePacket, decode_packet, encode_packet, validate_topic_filter, validate_topic_name,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Options for the built-in `pub` command.
#[derive(Debug, Clone)]
pub struct PubOptions {
    pub host: String,
    pub port: u16,
    pub topic: String,
    pub message: String,
    pub qos: QoS,
    pub retain: bool,
    pub client_id: Option<String>,
}

/// Options for the built-in `sub` command.
#[derive(Debug, Clone)]
pub struct SubOptions {
    pub host: String,
    pub port: u16,
    pub topic: String,
    pub qos: QoS,
    pub client_id: Option<String>,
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

async fn send_packet(stream: &mut TcpStream, packet: &Packet, config: &CodecConfig) -> Result<()> {
    let mut buf = BytesMut::with_capacity(128);
    encode_packet(packet, &mut buf, config)?;
    stream.write_all(&buf).await?;
    Ok(())
}

async fn recv_packet(
    stream: &mut TcpStream,
    buf: &mut BytesMut,
    config: &CodecConfig,
) -> Result<Packet> {
    loop {
        if let Some(pkt) = decode_packet(buf, config)? {
            return Ok(pkt);
        }
        let n = stream.read_buf(buf).await?;
        if n == 0 {
            bail!("broker closed the connection unexpectedly");
        }
    }
}

async fn connect_client(
    host: &str,
    port: u16,
    client_id: String,
    keep_alive: u16,
    config: &CodecConfig,
) -> Result<(TcpStream, BytesMut)> {
    let addr = format!("{host}:{port}");
    let mut stream = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("failed to connect to broker at {addr}"))?;
    let _ = stream.set_nodelay(true);

    send_packet(
        &mut stream,
        &Packet::Connect(ConnectPacket {
            protocol_version: ProtocolVersion::V311,
            clean_session: true,
            keep_alive,
            client_id,
            last_will: None,
            username: None,
            password: None,
            properties: Properties,
        }),
        config,
    )
    .await?;

    let mut buf = BytesMut::with_capacity(4096);
    match recv_packet(&mut stream, &mut buf, config).await? {
        Packet::ConnAck(ack) if ack.return_code == ConnectReturnCode::Accepted => Ok((stream, buf)),
        Packet::ConnAck(ack) => bail!("broker rejected CONNECT: {:?}", ack.return_code),
        other => bail!("expected CONNACK, got {:?}", other.packet_type()),
    }
}

/// Executes the built-in `pub` command: connects, publishes one message, and disconnects.
pub async fn run_pub(opts: PubOptions) -> Result<()> {
    validate_topic_name(&opts.topic)?;
    let config = CodecConfig::default();
    let client_id = opts.client_id.unwrap_or_else(|| default_client_id("pub"));

    let (mut stream, mut buf) =
        connect_client(&opts.host, opts.port, client_id, 30, &config).await?;

    let packet_id = if opts.qos == QoS::AtMostOnce {
        None
    } else {
        Some(1)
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
            properties: Properties,
        }),
        &config,
    )
    .await?;

    if opts.qos == QoS::AtLeastOnce {
        match tokio::time::timeout(
            Duration::from_secs(5),
            recv_packet(&mut stream, &mut buf, &config),
        )
        .await
        .context("timed out waiting for PUBACK")??
        {
            Packet::PubAck(ack) if ack.packet_id == 1 => {}
            other => bail!("expected PUBACK(1), got {:?}", other.packet_type()),
        }
    }

    send_packet(
        &mut stream,
        &Packet::Disconnect(DisconnectPacket::default()),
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

    let (mut stream, mut buf) =
        connect_client(&opts.host, opts.port, client_id, opts.keep_alive, &config).await?;

    send_packet(
        &mut stream,
        &Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter {
                filter: opts.topic.clone(),
                qos: opts.qos,
            }],
            properties: Properties,
        }),
        &config,
    )
    .await?;

    // Wait for SUBACK (handle any packets cleanly).
    loop {
        match recv_packet(&mut stream, &mut buf, &config).await? {
            Packet::SubAck(ack) if ack.packet_id == 1 => {
                if ack.return_codes.first() == Some(&SubAckCode::Failure) {
                    bail!("subscription to {:?} rejected by broker", opts.topic);
                }
                break;
            }
            Packet::Publish(p) => {
                print_received(&p);
                if p.qos == QoS::AtLeastOnce
                    && let Some(pid) = p.packet_id
                {
                    send_packet(
                        &mut stream,
                        &Packet::PubAck(PubAckPacket {
                            packet_id: pid,
                            properties: Properties,
                        }),
                        &config,
                    )
                    .await?;
                }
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
    ping_timer.tick().await; // consume immediate first tick

    let mut received: usize = 0;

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
                send_packet(&mut stream, &Packet::PingReq, &config).await?;
            }
            pkt_res = recv_packet(&mut stream, &mut buf, &config) => {
                match pkt_res? {
                    Packet::Publish(p) => {
                        print_received(&p);
                        received += 1;
                        if p.qos == QoS::AtLeastOnce
                            && let Some(pid) = p.packet_id
                        {
                            send_packet(
                                &mut stream,
                                &Packet::PubAck(PubAckPacket {
                                    packet_id: pid,
                                    properties: Properties,
                                }),
                                &config,
                            )
                            .await?;
                        }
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
        &config,
    )
    .await;
    let _ = stream.shutdown().await;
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
