use anyhow::{Context, Result, bail};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, ServerConfig, SignatureScheme};
use std::io::{self, BufReader};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// TLS server configuration using PEM-encoded certificate chain and private key.
#[derive(Debug, Clone)]
pub struct TlsConfig {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

impl TlsConfig {
    /// Loads certificate and private key PEM files from disk.
    pub fn from_pem_files(cert_path: &PathBuf, key_path: &PathBuf) -> Result<Self> {
        let cert_pem = std::fs::read(cert_path)
            .with_context(|| format!("failed to read TLS cert file: {}", cert_path.display()))?;
        let key_pem = std::fs::read(key_path)
            .with_context(|| format!("failed to read TLS key file: {}", key_path.display()))?;
        Ok(Self { cert_pem, key_pem })
    }

    /// Builds a `tokio_rustls::TlsAcceptor` from the configured PEM data.
    pub fn build_acceptor(&self) -> Result<TlsAcceptor> {
        let mut cert_reader = BufReader::new(self.cert_pem.as_slice());
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("failed to parse PEM certificate chain")?;
        if certs.is_empty() {
            bail!("TLS certificate PEM contains no certificates");
        }

        let mut key_reader = BufReader::new(self.key_pem.as_slice());
        let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
            .context("failed to parse PEM private key")?
            .context("TLS key PEM contains no private key")?;

        let provider = rustls::crypto::ring::default_provider();
        let server_config = ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .context("failed to configure TLS protocol versions")?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("invalid TLS certificate / private key pair")?;

        Ok(TlsAcceptor::from(Arc::new(server_config)))
    }
}

/// Optional client-side TLS configuration for `pub`, `sub`, `replay`, and `bench`.
#[derive(Debug, Clone, Default)]
pub struct ClientTlsOptions {
    pub enabled: bool,
    pub ca_cert: Option<PathBuf>,
    pub insecure: bool,
}

impl ClientTlsOptions {
    #[must_use]
    pub fn is_tls(&self) -> bool {
        self.enabled || self.ca_cert.is_some() || self.insecure
    }
}

/// Unified client transport supporting plain TCP and TLS.
pub enum ClientStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for ClientStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Connects a TCP or TLS stream to `host:port`.
pub async fn connect_client_stream(
    host: &str,
    port: u16,
    tls: &ClientTlsOptions,
) -> Result<ClientStream> {
    let addr = format!("{host}:{port}");
    let tcp = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("failed to connect to broker at {addr}"))?;
    let _ = tcp.set_nodelay(true);

    if !tls.is_tls() {
        return Ok(ClientStream::Plain(tcp));
    }

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_cfg = if tls.insecure {
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .context("failed to configure TLS versions")?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
            .with_no_client_auth()
    } else {
        let mut roots = rustls::RootCertStore::empty();
        if let Some(ca_path) = &tls.ca_cert {
            let pem = std::fs::read(ca_path)
                .with_context(|| format!("failed to read CA cert: {}", ca_path.display()))?;
            let mut reader = BufReader::new(pem.as_slice());
            let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
                .collect::<std::result::Result<Vec<_>, _>>()
                .context("failed to parse CA PEM certificate")?;
            if certs.is_empty() {
                bail!("CA cert file contains no certificates");
            }
            for c in certs {
                roots.add(c).context("invalid CA certificate")?;
            }
        } else {
            let native = rustls_native_certs::load_native_certs()
                .context("failed to load OS root certificates")?;
            for c in native {
                let _ = roots.add(c);
            }
        }

        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .context("failed to configure TLS versions")?
            .with_root_certificates(roots)
            .with_no_client_auth()
    };

    let connector = TlsConnector::from(Arc::new(client_cfg));
    let server_name = ServerName::try_from(host.to_owned())
        .with_context(|| format!("invalid TLS server name: {host:?}"))?;
    let tls_stream = connector
        .connect(server_name, tcp)
        .await
        .context("TLS handshake with broker failed")?;
    Ok(ClientStream::Tls(Box::new(tls_stream)))
}

#[derive(Debug)]
struct NoCertificateVerification;

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
