use crate::events::DisconnectReason;
use crate::router::{DEFAULT_TOPIC_ALIAS_MAXIMUM, RouterCommand, RouterHandle};
use bytes::BytesMut;
use mqtt_codec::{
    CodecConfig, CodecError, ConnAckPacket, ConnectReturnCode, DisconnectPacket, Packet,
    Properties, ProtocolVersion, ReasonCode, decode_packet, decode_packet_v, encode_packet_v,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, mpsc, oneshot};

/// Configuration passed to each client connection handler.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    pub codec: CodecConfig,
    pub channel_capacity: usize,
    pub connect_timeout: Duration,
    /// Optional username -> password map. Empty means anonymous access is allowed.
    pub users: Arc<HashMap<String, String>>,
}

/// Runs a single MQTT 3.1.1 / 5.0 client connection over any async stream (TCP, TLS, or WebSocket).
pub async fn handle_connection<S>(
    conn_id: u64,
    stream: S,
    peer_addr: SocketAddr,
    router: RouterHandle,
    config: ConnectionConfig,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut read_buf = BytesMut::with_capacity(4096);

    // Phase 1: Wait for the initial CONNECT packet (auto-negotiates 3.1.1 vs 5.0).
    let connect_pkt = match read_initial_connect(&mut reader, &mut read_buf, &config).await {
        Ok(pkt) => pkt,
        Err(InitialConnectError::UnsupportedVersion) => {
            let _ = write_single_packet(
                &mut writer,
                &Packet::ConnAck(ConnAckPacket::from_return_code(
                    false,
                    ConnectReturnCode::UnacceptableProtocolVersion,
                )),
                ProtocolVersion::V311,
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

    let version = connect_pkt.protocol_version;

    // MQTT 3.1.1 §3.1.3.1: Empty ClientID is allowed ONLY when CleanSession == 1.
    if version == ProtocolVersion::V311
        && connect_pkt.client_id.is_empty()
        && !connect_pkt.clean_session
    {
        let _ = write_single_packet(
            &mut writer,
            &Packet::ConnAck(ConnAckPacket::from_return_code(
                false,
                ConnectReturnCode::IdentifierRejected,
            )),
            version,
            &config.codec,
        )
        .await;
        let _ = writer.shutdown().await;
        return;
    }

    // Optional username/password authentication.
    if !config.users.is_empty() {
        let auth_ok = match (&connect_pkt.username, &connect_pkt.password) {
            (Some(user), Some(pass)) => config
                .users
                .get(user)
                .is_some_and(|expected| expected.as_bytes() == pass.as_ref()),
            _ => false,
        };
        if !auth_ok {
            let _ = write_single_packet(
                &mut writer,
                &Packet::ConnAck(ConnAckPacket::from_reason_code(
                    false,
                    ReasonCode::BadUserNameOrPassword,
                )),
                version,
                &config.codec,
            )
            .await;
            let _ = writer.shutdown().await;
            return;
        }
    }

    let assigned_client_id = connect_pkt.client_id.is_empty();
    let client_id = if assigned_client_id {
        format!("auto-{conn_id}")
    } else {
        connect_pkt.client_id
    };
    let keep_alive = connect_pkt.keep_alive;
    let receive_maximum = connect_pkt.properties.receive_maximum.unwrap_or(u16::MAX);
    let client_max_packet_size = connect_pkt.properties.maximum_packet_size;

    let session_expiry_interval = match version {
        ProtocolVersion::V311 => {
            if connect_pkt.clean_session {
                0
            } else {
                u32::MAX
            }
        }
        ProtocolVersion::V50 => connect_pkt.properties.session_expiry_interval.unwrap_or(0),
    };

    let (out_tx, mut out_rx) = mpsc::channel::<Packet>(config.channel_capacity);
    let (kick_tx, kick_rx) = oneshot::channel::<Option<ReasonCode>>();
    let (reply_tx, reply_rx) = oneshot::channel::<ConnAckPacket>();

    if router
        .send(RouterCommand::Connect {
            conn_id,
            client_id: client_id.clone(),
            assigned_client_id,
            username: connect_pkt.username,
            peer_addr,
            protocol_version: version,
            clean_session: connect_pkt.clean_session,
            keep_alive,
            session_expiry_interval,
            receive_maximum,
            client_max_packet_size,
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

    if write_single_packet(
        &mut writer,
        &Packet::ConnAck(connack),
        version,
        &config.codec,
    )
    .await
    .is_err()
    {
        let _ = router
            .send(RouterCommand::Disconnect {
                conn_id,
                client_id,
                graceful: false,
                trigger_will: true,
                session_expiry_override: None,
                reason: DisconnectReason::IoError("failed to write CONNACK".into()),
            })
            .await;
        return;
    }

    let _ = router
        .send(RouterCommand::ConnectionReady {
            conn_id,
            client_id: client_id.clone(),
        })
        .await;

    // Spawn independent Write Task.
    let kicked_notify = Arc::new(Notify::new());
    let kicked_notify_writer = Arc::clone(&kicked_notify);
    let codec_cfg = config.codec;
    let mut kick_rx = Some(kick_rx);
    let mut writer_handle = tokio::spawn(async move {
        let mut write_buf = BytesMut::with_capacity(4096);
        loop {
            tokio::select! {
                biased;
                kick_res = async {
                    match kick_rx.as_mut() {
                        Some(rx) => rx.await,
                        None => std::future::pending().await,
                    }
                } => {
                    match kick_res {
                        Ok(maybe_reason) => {
                            if let Some(reason_code) = maybe_reason
                                && version == ProtocolVersion::V50
                            {
                                let disc = Packet::Disconnect(DisconnectPacket {
                                    reason_code,
                                    properties: Properties::default(),
                                });
                                let _ = write_single_packet(&mut writer, &disc, version, &codec_cfg).await;
                                let _ = writer.flush().await;
                            }
                            kicked_notify_writer.notify_one();
                            break;
                        }
                        Err(_) => {
                            // Router dropped kick_tx while cleaning up a self-initiated disconnect;
                            // continue draining any queued packets (such as DISCONNECT) from out_rx.
                            kick_rx = None;
                        }
                    }
                }
                maybe_pkt = out_rx.recv() => {
                    let Some(pkt) = maybe_pkt else {
                        break;
                    };
                    write_buf.clear();
                    if encode_packet_v(&pkt, version, &mut write_buf, &codec_cfg).is_err() {
                        break;
                    }
                    while let Ok(next_pkt) = out_rx.try_recv() {
                        if encode_packet_v(&next_pkt, version, &mut write_buf, &codec_cfg).is_err() {
                            break;
                        }
                        if write_buf.len() >= 64 * 1024 {
                            break;
                        }
                    }
                    if writer.write_all(&write_buf).await.is_err() {
                        break;
                    }
                    if writer.flush().await.is_err() {
                        break;
                    }
                }
            }
        }
        let _ = writer.shutdown().await;
    });

    // Run Read Task with 1.5x KeepAlive timeout (MQTT §3.1.2.10).
    let idle_timeout = if keep_alive > 0 {
        Some(Duration::from_millis(u64::from(keep_alive) * 1500))
    } else {
        None
    };

    let mut topic_aliases: HashMap<u16, String> = HashMap::new();
    let mut graceful = false;
    let mut trigger_will = true;
    let mut session_expiry_override = None;
    let mut kicked = false;
    let mut reason = DisconnectReason::Graceful;
    let mut server_disconnect_code: Option<ReasonCode> = None;

    'read_loop: loop {
        loop {
            match decode_packet_v(&mut read_buf, version, &config.codec) {
                Ok(Some(packet)) => {
                    match dispatch_packet(
                        packet,
                        version,
                        conn_id,
                        &client_id,
                        &router,
                        &out_tx,
                        &mut topic_aliases,
                    )
                    .await
                    {
                        DispatchAction::Continue => {}
                        DispatchAction::GracefulDisconnect {
                            with_will,
                            session_expiry,
                        } => {
                            graceful = true;
                            trigger_will = with_will;
                            session_expiry_override = session_expiry;
                            reason = if with_will {
                                DisconnectReason::GracefulWithWill
                            } else {
                                DisconnectReason::Graceful
                            };
                            break 'read_loop;
                        }
                        DispatchAction::Disconnect { reason: r, v5_code } => {
                            graceful = false;
                            trigger_will = true;
                            reason = r;
                            server_disconnect_code = v5_code;
                            break 'read_loop;
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    graceful = false;
                    trigger_will = true;
                    server_disconnect_code = Some(codec_error_to_v5_reason(&err));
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
                trigger_will = true;
                reason = DisconnectReason::IoError("peer closed connection".into());
                break 'read_loop;
            }
            ReadOutcome::Bytes(_) => {}
            ReadOutcome::Timeout => {
                graceful = false;
                trigger_will = true;
                server_disconnect_code = Some(ReasonCode::KeepAliveTimeout);
                reason = DisconnectReason::KeepAliveTimeout;
                break 'read_loop;
            }
            ReadOutcome::IoError(err) => {
                graceful = false;
                trigger_will = true;
                reason = DisconnectReason::IoError(err.to_string());
                break 'read_loop;
            }
        }
    }

    // For MQTT 5.0 server-initiated disconnect, enqueue DISCONNECT before closing out_tx.
    if !kicked
        && version == ProtocolVersion::V50
        && let Some(code) = server_disconnect_code
    {
        let _ = out_tx.try_send(Packet::Disconnect(DisconnectPacket {
            reason_code: code,
            properties: Properties::default(),
        }));
    }

    drop(out_tx);
    if !kicked {
        let _ = router
            .send(RouterCommand::Disconnect {
                conn_id,
                client_id,
                graceful,
                trigger_will,
                session_expiry_override,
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

fn codec_error_to_v5_reason(err: &CodecError) -> ReasonCode {
    match err {
        CodecError::PacketTooLarge { .. } => ReasonCode::PacketTooLarge,
        CodecError::InvalidTopicName(_) => ReasonCode::TopicNameInvalid,
        CodecError::InvalidTopicFilter(_) => ReasonCode::TopicFilterInvalid,
        CodecError::MalformedRemainingLength
        | CodecError::TruncatedPacket
        | CodecError::InvalidUtf8 => ReasonCode::MalformedPacket,
        _ => ReasonCode::ProtocolError,
    }
}

enum DispatchAction {
    Continue,
    GracefulDisconnect {
        with_will: bool,
        session_expiry: Option<u32>,
    },
    Disconnect {
        reason: DisconnectReason,
        v5_code: Option<ReasonCode>,
    },
}

async fn dispatch_packet(
    packet: Packet,
    version: ProtocolVersion,
    conn_id: u64,
    client_id: &str,
    router: &RouterHandle,
    out_tx: &mpsc::Sender<Packet>,
    topic_aliases: &mut HashMap<u16, String>,
) -> DispatchAction {
    match packet {
        Packet::Connect(_) => DispatchAction::Disconnect {
            reason: DisconnectReason::ProtocolError("duplicate CONNECT packet".into()),
            v5_code: Some(ReasonCode::ProtocolError),
        },
        Packet::Publish(mut p) => {
            if version == ProtocolVersion::V50
                && let Some(alias) = p.properties.topic_alias
            {
                if alias == 0 || alias > DEFAULT_TOPIC_ALIAS_MAXIMUM {
                    return DispatchAction::Disconnect {
                        reason: DisconnectReason::ProtocolError(format!(
                            "topic alias {alias} exceeds maximum {DEFAULT_TOPIC_ALIAS_MAXIMUM}"
                        )),
                        v5_code: Some(ReasonCode::TopicAliasInvalid),
                    };
                }
                if p.topic.is_empty() {
                    let Some(mapped) = topic_aliases.get(&alias) else {
                        return DispatchAction::Disconnect {
                            reason: DisconnectReason::ProtocolError(format!(
                                "unknown topic alias {alias}"
                            )),
                            v5_code: Some(ReasonCode::ProtocolError),
                        };
                    };
                    p.topic = mapped.clone();
                } else {
                    topic_aliases.insert(alias, p.topic.clone());
                }
            }

            if router
                .send(RouterCommand::Publish {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet: p,
                })
                .await
                .is_err()
            {
                return DispatchAction::Disconnect {
                    reason: DisconnectReason::IoError("router shut down".into()),
                    v5_code: Some(ReasonCode::ServerShuttingDown),
                };
            }
            DispatchAction::Continue
        }
        Packet::PubAck(p) => {
            let _ = router
                .send(RouterCommand::PubAck {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet_id: p.packet_id,
                })
                .await;
            DispatchAction::Continue
        }
        Packet::PubRec(p) => {
            let _ = router
                .send(RouterCommand::PubRec {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet_id: p.packet_id,
                })
                .await;
            DispatchAction::Continue
        }
        Packet::PubRel(p) => {
            let _ = router
                .send(RouterCommand::PubRel {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet_id: p.packet_id,
                })
                .await;
            DispatchAction::Continue
        }
        Packet::PubComp(p) => {
            let _ = router
                .send(RouterCommand::PubComp {
                    conn_id,
                    client_id: client_id.to_owned(),
                    packet_id: p.packet_id,
                })
                .await;
            DispatchAction::Continue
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
                return DispatchAction::Disconnect {
                    reason: DisconnectReason::IoError("router shut down".into()),
                    v5_code: Some(ReasonCode::ServerShuttingDown),
                };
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
                return DispatchAction::Disconnect {
                    reason: DisconnectReason::IoError("router shut down".into()),
                    v5_code: Some(ReasonCode::ServerShuttingDown),
                };
            }
            DispatchAction::Continue
        }
        Packet::PingReq => match out_tx.try_send(Packet::PingResp) {
            Ok(()) => DispatchAction::Continue,
            Err(mpsc::error::TrySendError::Full(_)) => DispatchAction::Disconnect {
                reason: DisconnectReason::SlowConsumer,
                v5_code: Some(ReasonCode::QuotaExceeded),
            },
            Err(mpsc::error::TrySendError::Closed(_)) => DispatchAction::Disconnect {
                reason: DisconnectReason::IoError("writer closed".into()),
                v5_code: None,
            },
        },
        Packet::Disconnect(d) => DispatchAction::GracefulDisconnect {
            with_will: version == ProtocolVersion::V50
                && d.reason_code == ReasonCode::DisconnectWithWillMessage,
            session_expiry: d.properties.session_expiry_interval,
        },
        Packet::Auth(_) => DispatchAction::Disconnect {
            reason: DisconnectReason::ProtocolError(
                "enhanced authentication not configured".into(),
            ),
            v5_code: Some(ReasonCode::BadAuthenticationMethod),
        },
        Packet::ConnAck(_) | Packet::SubAck(_) | Packet::UnsubAck(_) | Packet::PingResp => {
            DispatchAction::Disconnect {
                reason: DisconnectReason::ProtocolError(format!(
                    "unexpected server-to-client packet {:?}",
                    packet.packet_type()
                )),
                v5_code: Some(ReasonCode::ProtocolError),
            }
        }
    }
}

enum InitialConnectError {
    UnsupportedVersion,
    ClosedOrInvalid,
}

async fn read_initial_connect<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    config: &ConnectionConfig,
) -> Result<mqtt_codec::ConnectPacket, InitialConnectError> {
    let fut = async {
        loop {
            match decode_packet(buf, &config.codec) {
                Ok(Some(Packet::Connect(c))) => return Ok(*c),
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

async fn read_with_optional_timeout<R: AsyncRead + Unpin>(
    reader: &mut R,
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

async fn write_single_packet<W: AsyncWrite + Unpin>(
    writer: &mut W,
    packet: &Packet,
    version: ProtocolVersion,
    config: &CodecConfig,
) -> Result<(), std::io::Error> {
    let mut buf = BytesMut::with_capacity(64);
    encode_packet_v(packet, version, &mut buf, config)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    writer.write_all(&buf).await
}
