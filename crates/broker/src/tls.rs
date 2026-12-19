use anyhow::{Context, Result, bail};
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;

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
