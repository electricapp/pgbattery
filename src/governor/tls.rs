//! TLS support for Raft inter-node communication.
//!
//! Provides mutual TLS (mTLS) for secure Raft RPC transport.
//! Each node presents its certificate and verifies peer certificates.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::CertificateDer;
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pemfile::{certs, private_key};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::error::{Error, Result};

/// TLS configuration for Raft communication.
#[derive(Clone)]
pub struct RaftTlsConfig {
    /// TLS acceptor for incoming connections
    pub acceptor: TlsAcceptor,
    /// TLS connector for outgoing connections
    pub connector: TlsConnector,
}

impl std::fmt::Debug for RaftTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftTlsConfig")
            .field("acceptor", &"TlsAcceptor")
            .field("connector", &"TlsConnector")
            .finish()
    }
}

impl RaftTlsConfig {
    /// Create a new Raft TLS configuration from certificate paths.
    ///
    /// Requires mutual TLS (mTLS) - all three paths are mandatory.
    /// Each node must present a valid certificate signed by the CA.
    ///
    /// # Arguments
    /// * `cert_path` - Path to the node's certificate (PEM format)
    /// * `key_path` - Path to the node's private key (PEM format)
    /// * `ca_path` - Path to CA certificate for verifying peers (required for mTLS)
    ///
    /// # Errors
    /// Returns an error if any of the cert, key, or CA files cannot be opened
    /// or parsed, or the client/server TLS configs cannot be built.
    pub fn new(cert_path: &Path, key_path: &Path, ca_path: &Path) -> Result<Self> {
        // Load certificate chain
        let cert_file = File::open(cert_path).map_err(|e| {
            Error::Tls(format!(
                "Failed to open Raft TLS cert {}: {}",
                cert_path.display(),
                e
            ))
        })?;
        let mut cert_reader = BufReader::new(cert_file);
        let certs: Vec<CertificateDer<'static>> = certs(&mut cert_reader)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::Tls(format!("Failed to parse Raft TLS certs: {e}")))?;

        if certs.is_empty() {
            return Err(Error::Tls(
                "No certificates found in Raft TLS cert file".into(),
            ));
        }

        // Load private key
        let key_file = File::open(key_path).map_err(|e| {
            Error::Tls(format!(
                "Failed to open Raft TLS key {}: {}",
                key_path.display(),
                e
            ))
        })?;
        let mut key_reader = BufReader::new(key_file);
        let key = private_key(&mut key_reader)
            .map_err(|e| Error::Tls(format!("Failed to parse Raft TLS key: {e}")))?
            .ok_or_else(|| Error::Tls("No private key found in Raft TLS key file".into()))?;

        // Build root certificate store from CA
        let root_store = Self::build_root_store(ca_path)?;

        // Build server config with mTLS - verify client certificates against our CA
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let client_verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(root_store.clone()),
            Arc::clone(&provider),
        )
        .build()
        .map_err(|e| Error::Tls(format!("Failed to build client cert verifier: {e}")))?;

        // Pin TLS 1.3 — Raft RPC is an internal control-plane channel
        // between our own nodes, so we have no compatibility reason to
        // accept TLS 1.2 here. TLS 1.3 removes all the legacy ciphers
        // (RSA key transport, CBC modes, renegotiation) and is the only
        // version we want a wire-protocol attacker to be allowed to
        // negotiate against the cluster.
        let server_config = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .and_then(|config| {
                config
                    .with_client_cert_verifier(client_verifier)
                    .with_single_cert(certs.clone(), key.clone_key())
            })
            .map_err(|e| Error::Tls(format!("Failed to build Raft TLS server config: {e}")))?;

        // Build client config (for connecting to peers) — same TLS 1.3 floor.
        let client_config = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .and_then(|config| {
                config
                    .with_root_certificates(root_store)
                    .with_client_auth_cert(certs, key)
            })
            .map_err(|e| Error::Tls(format!("Failed to build Raft TLS client config: {e}")))?;

        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let connector = TlsConnector::from(Arc::new(client_config));

        tracing::info!(
            cert_path = %cert_path.display(),
            "Raft TLS configured"
        );

        Ok(Self {
            acceptor,
            connector,
        })
    }

    /// Build root certificate store from CA file.
    fn build_root_store(ca_path: &Path) -> Result<RootCertStore> {
        let mut root_store = RootCertStore::empty();

        let ca_file = File::open(ca_path).map_err(|e| {
            Error::Tls(format!(
                "Failed to open Raft TLS CA {}: {}",
                ca_path.display(),
                e
            ))
        })?;
        let mut ca_reader = BufReader::new(ca_file);
        let ca_certs: Vec<CertificateDer<'static>> = certs(&mut ca_reader)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::Tls(format!("Failed to parse Raft TLS CA certs: {e}")))?;

        for cert in ca_certs {
            root_store
                .add(cert)
                .map_err(|e| Error::Tls(format!("Failed to add CA cert to root store: {e}")))?;
        }

        tracing::debug!(
            ca_path = %ca_path.display(),
            cert_count = root_store.len(),
            "Loaded CA certificates for Raft mTLS"
        );

        Ok(root_store)
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::net::Ipv4Addr;
    use std::path::PathBuf;

    use rustls::pki_types::ServerName;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    /// Whom the certificates name: peers are dialled by address.
    const PEER: Ipv4Addr = Ipv4Addr::new(172, 28, 0, 12);

    /// What a node starts with that has these files of
    /// `tests/fixtures/raft_tls`.
    fn node(ca: &str, certificate: &str) -> RaftTlsConfig {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/raft_tls");
        let file = |name: &str| -> PathBuf { dir.join(name) };
        let [certificate, key] = ["pem", "key"].map(|kind| file(&format!("{certificate}.{kind}")));
        RaftTlsConfig::new(&certificate, &key, &file(&format!("{ca}.pem"))).unwrap()
    }

    /// Whether `client` gets a byte through to `server` and back.
    async fn hears(client: &RaftTlsConfig, server: &RaftTlsConfig) -> bool {
        let (near, far) = tokio::io::duplex(16 * 1_024);
        let answers = async {
            let mut stream = server.acceptor.accept(far).await?;
            let byte = stream.read_u8().await?;
            stream.write_u8(byte).await
        };
        let asks = async {
            let name = ServerName::IpAddress(PEER.into());
            let mut stream = client.connector.connect(name, near).await?;
            stream.write_u8(7).await?;
            stream.read_u8().await
        };
        let (answered, asked) = tokio::join!(answers, asks);
        answered.is_ok() && matches!(asked, Ok(7))
    }

    /// A node starts again with its next certificate while the others still
    /// have their first.
    #[tokio::test]
    async fn a_certificate_is_replaced_one_node_at_a_time() {
        let [first, next] = ["first", "next"].map(|certificate| node("ca", certificate));
        for (client, server) in [(&first, &next), (&next, &first), (&next, &next)] {
            assert!(hears(client, server).await);
        }
    }

    #[tokio::test]
    async fn a_node_of_another_authority_is_neither_heard_nor_believed() {
        let ours = node("ca", "first");
        // One that trusts us, so that only we can refuse.
        let stranger = node("ca", "stranger");
        assert!(!hears(&stranger, &ours).await);
        assert!(!hears(&ours, &stranger).await);
    }

    #[test]
    fn files_that_hold_no_certificate_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("not-a-certificate");
        let missing = RaftTlsConfig::new(&file, &file, &file).unwrap_err();
        assert!(missing.to_string().contains("Failed to open"));
        std::fs::write(&file, "not a certificate").unwrap();
        RaftTlsConfig::new(&file, &file, &file).unwrap_err();
    }
}
