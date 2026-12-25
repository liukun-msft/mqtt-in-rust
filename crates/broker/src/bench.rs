use crate::tls::{ClientStream, ClientTlsOptions, connect_client_stream};
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use mqtt_codec::{
    CodecConfig, ConnectPacket, ConnectReturnCode, DisconnectPacket, Packet, Properties,
    ProtocolVersion, PubRelPacket, PublishPacket, QoS, ReasonCode, decode_packet_v,
    encode_packet_v, validate_topic_name,
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinSet;

/// Options for the built-in `mqtt-in-rust bench` load generator.
#[derive(Debug, Clone)]
pub struct BenchOptions {
    pub host: String,
    pub port: u16,
    pub protocol: ProtocolVersion,
    pub clients: usize,
    pub messages_per_client: usize,
    pub payload_size: usize,
    pub qos: QoS,
    pub topic_prefix: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub tls: ClientTlsOptions,
}

/// Summary statistics returned by `run_bench`.
#[derive(Debug, Clone)]
pub struct BenchReport {
    pub total_messages: usize,
    pub total_bytes: usize,
    pub elapsed: Duration,
    pub msgs_per_sec: f64,
    pub mib_per_sec: f64,
    pub avg_latency_ms: Option<f64>,
    pub p95_latency_ms: Option<f64>,
}

/// Runs a concurrent MQTT publish benchmark against the target broker.
pub async fn run_bench(opts: BenchOptions) -> Result<BenchReport> {
    if opts.clients == 0 || opts.messages_per_client == 0 {
        bail!("clients and messages_per_client must both be >= 1");
    }
    let sample_topic = format!("{}/0", opts.topic_prefix);
    validate_topic_name(&sample_topic)?;

    let payload = Bytes::from(vec![b'x'; opts.payload_size]);
    let start = Instant::now();
    let mut workers = JoinSet::new();

    for idx in 0..opts.clients {
        let o = opts.clone();
        let pl = payload.clone();
        workers.spawn(async move { run_worker(idx, o, pl).await });
    }

    let mut all_latencies_us: Vec<u64> = Vec::new();
    while let Some(res) = workers.join_next().await {
        let latencies = res.context("bench worker panicked")??;
        all_latencies_us.extend(latencies);
    }

    let elapsed = start.elapsed();
    let secs = elapsed.as_secs_f64().max(1e-6);
    let total_messages = opts.clients * opts.messages_per_client;
    let total_bytes = total_messages * opts.payload_size;
    let msgs_per_sec = total_messages as f64 / secs;
    let mib_per_sec = (total_bytes as f64 / (1024.0 * 1024.0)) / secs;

    let (avg_latency_ms, p95_latency_ms) = if all_latencies_us.is_empty() {
        (None, None)
    } else {
        all_latencies_us.sort_unstable();
        let sum: u64 = all_latencies_us.iter().copied().sum();
        let avg = (sum as f64 / all_latencies_us.len() as f64) / 1000.0;
        let p95_idx = ((all_latencies_us.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(all_latencies_us.len() - 1);
        let p95 = all_latencies_us[p95_idx] as f64 / 1000.0;
        (Some(avg), Some(p95))
    };

    Ok(BenchReport {
        total_messages,
        total_bytes,
        elapsed,
        msgs_per_sec,
        mib_per_sec,
        avg_latency_ms,
        p95_latency_ms,
    })
}

async fn run_worker(idx: usize, opts: BenchOptions, payload: Bytes) -> Result<Vec<u64>> {
    let config = CodecConfig::default();
    let version = opts.protocol;
    let mut stream = connect_client_stream(&opts.host, opts.port, &opts.tls).await?;

    let client_id = format!("mqtt-in-rust-bench-{}-{idx}", std::process::id());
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
                bail!("bench worker {idx} rejected: {:?}", ack.reason_code);
            }
        }
        other => bail!("expected CONNACK, got {:?}", other.packet_type()),
    }

    let topic = format!("{}/{idx}", opts.topic_prefix);
    let mut latencies_us = if opts.qos == QoS::AtMostOnce {
        Vec::new()
    } else {
        Vec::with_capacity(opts.messages_per_client)
    };
    let mut next_pid: u16 = 1;

    for _ in 0..opts.messages_per_client {
        let pid = if opts.qos == QoS::AtMostOnce {
            None
        } else {
            let id = next_pid;
            next_pid = if id == u16::MAX { 1 } else { id + 1 };
            Some(id)
        };

        let t0 = Instant::now();
        send_pkt(
            &mut stream,
            &Packet::Publish(PublishPacket {
                dup: false,
                qos: opts.qos,
                retain: false,
                topic: topic.clone(),
                packet_id: pid,
                payload: payload.clone(),
                properties: Properties::default(),
            }),
            version,
            &config,
        )
        .await?;

        match (opts.qos, pid) {
            (QoS::AtLeastOnce, Some(id)) => {
                wait_for_pkt(
                    &mut stream,
                    &mut in_buf,
                    version,
                    &config,
                    |p| matches!(p, Packet::PubAck(a) if a.packet_id == id),
                )
                .await?;
                latencies_us.push(t0.elapsed().as_micros() as u64);
            }
            (QoS::ExactlyOnce, Some(id)) => {
                wait_for_pkt(
                    &mut stream,
                    &mut in_buf,
                    version,
                    &config,
                    |p| matches!(p, Packet::PubRec(r) if r.packet_id == id),
                )
                .await?;
                send_pkt(
                    &mut stream,
                    &Packet::PubRel(PubRelPacket::new(id)),
                    version,
                    &config,
                )
                .await?;
                wait_for_pkt(
                    &mut stream,
                    &mut in_buf,
                    version,
                    &config,
                    |p| matches!(p, Packet::PubComp(c) if c.packet_id == id),
                )
                .await?;
                latencies_us.push(t0.elapsed().as_micros() as u64);
            }
            _ => {}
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
    Ok(latencies_us)
}

async fn send_pkt(
    stream: &mut ClientStream,
    packet: &Packet,
    version: ProtocolVersion,
    config: &CodecConfig,
) -> Result<()> {
    let mut buf = BytesMut::with_capacity(256);
    encode_packet_v(packet, version, &mut buf, config)?;
    stream.write_all(&buf).await?;
    Ok(())
}

async fn recv_pkt(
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
            bail!("broker closed connection during benchmark");
        }
    }
}

async fn wait_for_pkt<F>(
    stream: &mut ClientStream,
    buf: &mut BytesMut,
    version: ProtocolVersion,
    config: &CodecConfig,
    pred: F,
) -> Result<()>
where
    F: Fn(&Packet) -> bool,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let pkt = recv_pkt(stream, buf, version, config).await?;
            if pred(&pkt) {
                return Ok(());
            }
        }
    })
    .await
    .context("timed out waiting for ACK during benchmark")?
}
