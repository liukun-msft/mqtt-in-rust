use crate::events::DisconnectReason;
use crate::router::{RouterCommand, RouterHandle};
use bytes::BytesMut;
use mqtt_codec::{
    CodecConfig, CodecError, ConnAckPacket, ConnectReturnCode, Packet, Properties, PubCompPacket,
    decode_packet, encode_packet,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot};

/// Configuration passed to each client connection handler.
#[derive(Debug, Clone, Copy)]
pub struct ConnectionConfig {
    pub codec: CodecConfig,
    pub channel_capacity: usize,
    pub connect_timeout: Duration,
}

/// Runs a single MQTT client connection with independent read and write tasks.
pub async fn handle_connection(
    conn_id: u64,
    stream: TcpStream,
    peer_addr: SocketAddr,
    router: RouterHandle,
    config: ConnectionConfig,
) {
    let _ = stream.set_nodelay(true);
    let (mut reader, mut writer) = stream.into_split();
    let mut read_buf = BytesMut::with_capacity(4096);

    // Phase 1: Wait for the initial CONNECT packet within connect_timeout.
    let connect_pkt = match read_initial_connect(&mut reader, &mut read_buf, &config).await {
        Ok(pkt) => pkt,
        Err(InitialConnectError::UnsupportedVersion) => {
            let _ = write_single_packet(
                &mut writer,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    return_code: ConnectReturnCode::UnacceptableProtocolVersion,
                    properties: Properties,
                }),
                &config.codec,
            )
            .await;
            let _ = writer.shutdown().await;
            return;
        }
        Err(InitialConnectError::ClosedOrInvalid) => {
            let _ = writer.shutdown().await;
            return;
        }
    };

    // MQTT 3.1.1 §3.1.3.1: Empty ClientID is allowed ONLY when CleanSession == 1.
    if connect_pkt.client_id.is_empty() && !connect_pkt.clean_session {
        let _ = write_single_packet(
            &mut writer,
            &Packet::ConnAck(ConnAckPacket {
                session_present: false,
                return_code: ConnectReturnCode::IdentifierRejected,
                properties: Properties,
            }),
            &config.codec,
        )
        .await;
        let _ = writer.shutdown().await;
        return;
    }

    let client_id = if connect_pkt.client_id.is_empty() {
        format!("auto-{conn_id}")
    } else {
        connect_pkt.client_id
    };
    let keep_alive = connect_pkt.keep_alive;

    let (out_tx, mut out_rx) = mpsc::channel::<Packet>(config.channel_capacity);
    let (kick_tx, mut kick_rx) = oneshot::channel::<()>();
    let (reply_tx, reply_rx) = oneshot::channel::<ConnAckPacket>();

    if router
        .send(RouterCommand::Connect {
            conn_id,
            client_id: client_id.clone(),
            peer_addr,
            clean_session: connect_pkt.clean_session,
            keep_alive,
            last_will: connect_pkt.last_will,
            tx: out_tx.clone(),
            kick_tx,
            reply: reply_tx,
        })
        .await
        .is_err()
    {
        return;
    }

    let Ok(connack) = reply_rx.await else {
        return;
    };

    if write_single_packet(&mut writer, &Packet::ConnAck(connack), &config.codec)
        .await
        .is_err()
    {
        let _ = router
            .send(RouterCommand::Disconnect {
                conn_id,
                client_id,
                graceful: false,
                reason: DisconnectReason::IoError("failed to write CONNACK".into()),
            })
            .await;
        return;
    }

    // Spawn independent Write Task.
    let kicked_notify = Arc::new(Notify::new());
    let kicked_notify_writer = Arc::clone(&kicked_notify);
    let codec_cfg = config.codec;
    let mut writer_handle = tokio::spawn(async move {
        let mut write_buf = BytesMut::with_capacity(4096);
        loop {
            tokio::select! {
                biased;
                _ = &mut kick_rx => {
                    kicked_notify_writer.notify_one();
                    break;
                }
                maybe_pkt = out_rx.recv() => {
                    let Some(pkt) = maybe_pkt else {
                        break;
                    };
                    write_buf.clear();
                    if encode_packet(&pkt, &mut write_buf, &codec_cfg).is_err() {
                        break;
                    }
                    // Drain any additional immediately queued packets to batch syscalls.
                    while let Ok(next_pkt) = out_rx.try_recv() {
                        if encode_packet(&next_pkt, &mut write_buf, &codec_cfg).is_err() {
                            break;
                        }
                        if write_buf.len() >= 64 * 1024 {
                            break;
                        }
                    }
                    if writer.write_all(&write_buf).await.is_err() {
                        break;
                    }
                }
            }
        }
        let _ = writer.shutdown().await;
    });

    // Run Read Task with 1.5x KeepAlive timeout (MQTT 3.1.1 §3.1.2.10).
    let idle_timeout = if keep_alive > 0 {
        Some(Duration::from_millis(u64::from(keep_alive) * 1500))
    } else {
        None
    };

    let mut graceful = false;
    let mut kicked = false;
    let mut reason = DisconnectReason::Graceful;

    'read_loop: loop {
        // First drain any complete packets already buffered (e.g., pipelined after CONNECT).
        loop {
            match decode_packet(&mut read_buf, &config.codec) {
                Ok(Some(packet)) => {
                    match dispatch_packet(packet, conn_id, &client_id, &router, &out_tx).await {
                        DispatchAction::Continue => {}
                        DispatchAction::GracefulDisconnect => {
                            graceful = true;
                            reason = DisconnectReason::Graceful;
                            break 'read_loop;
                        }
                        DispatchAction::Disconnect(r) => {
                            graceful = false;
                            reason = r;
                            break 'read_loop;
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    graceful = false;
                    reason = DisconnectReason::ProtocolError(err.to_string());
                    break 'read_loop;
                }
            }
        }

        let read_result = tokio::select! {
            biased;
            () = kicked_notify.notified() => {
                kicked = true;
                break 'read_loop;
            }
            res = read_with_optional_timeout(&mut reader, &mut read_buf, idle_timeout) => res,
        };

        match read_result {
            ReadOutcome::Bytes(0) => {
                graceful = false;
                reason = DisconnectReason::IoError("peer closed connection".into());
                break 'read_loop;
            }
            ReadOutcome::Bytes(_) => {}
            ReadOutcome::Timeout => {
                graceful = false;
                reason = DisconnectReason::KeepAliveTimeout;
                break 'read_loop;
            }
            ReadOutcome::IoError(err) => {
                graceful = false;
                reason = DisconnectReason::IoError(err.to_string());
                break 'read_loop;
            }
        }
    }

    // Close writer channel and wait briefly / abort writer so socket closes cleanly.
    drop(out_tx);
    if !kicked {
        let _ = router
            .send(RouterCommand::Disconnect {
                conn_id,
                client_id,
                graceful,
                reason,
            })
            .await;
    }
    if tokio::time::timeout(Duration::from_secs(1), &mut writer_handle)
        .await
        .is_err()
    {
        writer_handle.abort();
    }
}

enum DispatchAction {
    Continue,
    GracefulDisconnect,
    Disconnect(DisconnectReason),
}

async fn dispatch_packet(
    packet: Packet,
    conn_id: u64,
    client_id: &str,
    router: &RouterHandle,
    out_tx: &mpsc::Sender<Packet>,
) -> DispatchAction {
    match packet {
        Packet::Connect(_) => {
            // MQTT 3.1.1 [MQTT-3.1.0-2]: Second CONNECT is a protocol violation.
            DispatchAction::Disconnect(DisconnectReason::ProtocolError(
                "duplicate CONNECT packet".into(),
            ))
        }
        Packet::Publish(p) => {
            if router
                .send(RouterCommand::Publish {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet: p,
                })
                .await
                .is_err()
            {
                return DispatchAction::Disconnect(DisconnectReason::IoError(
                    "router shut down".into(),
                ));
            }
            DispatchAction::Continue
        }
        Packet::PubAck(_) | Packet::PubRec(_) | Packet::PubComp(_) => DispatchAction::Continue,
        Packet::PubRel(p) => {
            match out_tx.try_send(Packet::PubComp(PubCompPacket {
                packet_id: p.packet_id,
                properties: Properties,
            })) {
                Ok(()) => DispatchAction::Continue,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    DispatchAction::Disconnect(DisconnectReason::SlowConsumer)
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    DispatchAction::Disconnect(DisconnectReason::IoError("writer closed".into()))
                }
            }
        }
        Packet::Subscribe(s) => {
            if router
                .send(RouterCommand::Subscribe {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet: s,
                })
                .await
                .is_err()
            {
                return DispatchAction::Disconnect(DisconnectReason::IoError(
                    "router shut down".into(),
                ));
            }
            DispatchAction::Continue
        }
        Packet::Unsubscribe(u) => {
            if router
                .send(RouterCommand::Unsubscribe {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet: u,
                })
                .await
                .is_err()
            {
                return DispatchAction::Disconnect(DisconnectReason::IoError(
                    "router shut down".into(),
                ));
            }
            DispatchAction::Continue
        }
        Packet::PingReq => match out_tx.try_send(Packet::PingResp) {
            Ok(()) => DispatchAction::Continue,
            Err(mpsc::error::TrySendError::Full(_)) => {
                DispatchAction::Disconnect(DisconnectReason::SlowConsumer)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                DispatchAction::Disconnect(DisconnectReason::IoError("writer closed".into()))
            }
        },
        Packet::Disconnect(_) => DispatchAction::GracefulDisconnect,
        Packet::ConnAck(_) | Packet::SubAck(_) | Packet::UnsubAck(_) | Packet::PingResp => {
            DispatchAction::Disconnect(DisconnectReason::ProtocolError(format!(
                "unexpected server-to-client packet {:?}",
                packet.packet_type()
            )))
        }
    }
}

enum InitialConnectError {
    UnsupportedVersion,
    ClosedOrInvalid,
}

async fn read_initial_connect(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    buf: &mut BytesMut,
    config: &ConnectionConfig,
) -> Result<mqtt_codec::ConnectPacket, InitialConnectError> {
    let fut = async {
        loop {
            match decode_packet(buf, &config.codec) {
                Ok(Some(Packet::Connect(c))) => return Ok(c),
                Ok(Some(_)) => return Err(InitialConnectError::ClosedOrInvalid),
                Ok(None) => {
                    let n = reader
                        .read_buf(buf)
                        .await
                        .map_err(|_| InitialConnectError::ClosedOrInvalid)?;
                    if n == 0 {
                        return Err(InitialConnectError::ClosedOrInvalid);
                    }
                }
                Err(CodecError::UnsupportedProtocolVersion(_)) => {
                    return Err(InitialConnectError::UnsupportedVersion);
                }
                Err(_) => return Err(InitialConnectError::ClosedOrInvalid),
            }
        }
    };

    tokio::time::timeout(config.connect_timeout, fut)
        .await
        .map_err(|_| InitialConnectError::ClosedOrInvalid)?
}

enum ReadOutcome {
    Bytes(usize),
    Timeout,
    IoError(std::io::Error),
}

async fn read_with_optional_timeout(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    buf: &mut BytesMut,
    timeout: Option<Duration>,
) -> ReadOutcome {
    match timeout {
        Some(dur) => match tokio::time::timeout(dur, reader.read_buf(buf)).await {
            Ok(Ok(n)) => ReadOutcome::Bytes(n),
            Ok(Err(e)) => ReadOutcome::IoError(e),
            Err(_) => ReadOutcome::Timeout,
        },
        None => match reader.read_buf(buf).await {
            Ok(n) => ReadOutcome::Bytes(n),
            Err(e) => ReadOutcome::IoError(e),
        },
    }
}

async fn write_single_packet(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    packet: &Packet,
    config: &CodecConfig,
) -> Result<(), std::io::Error> {
    let mut buf = BytesMut::with_capacity(64);
    encode_packet(packet, &mut buf, config)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    writer.write_all(&buf).await
}
