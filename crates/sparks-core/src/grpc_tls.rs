use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use anyhow::{Context, bail};
use rustls::ServerConfig;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::{Connected, TcpConnectInfo};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONCURRENT_HANDSHAKES: usize = 64;
const ACCEPTED_QUEUE: usize = 128;
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);

/// Configuration for native hot-reloading rustls TLS on the gRPC NodeControl listener.
#[derive(Debug, Clone)]
pub struct GrpcTlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub reload_interval: Duration,
}

fn non_empty_path(path: Option<PathBuf>) -> Option<PathBuf> {
    path.filter(|p| !p.as_os_str().is_empty() && p.to_str().is_none_or(|s| !s.trim().is_empty()))
}

/// Validates `--grpc-tls-cert` / `--grpc-tls-key` CLI/env arguments. Both must be set to enable
/// TLS, or both omitted/blank to serve plaintext gRPC.
pub fn parse_tls_args(
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    reload_secs: u64,
) -> anyhow::Result<Option<GrpcTlsConfig>> {
    match (non_empty_path(cert), non_empty_path(key)) {
        (Some(cert_path), Some(key_path)) => Ok(Some(GrpcTlsConfig {
            cert_path,
            key_path,
            reload_interval: Duration::from_secs(reload_secs.max(5)),
        })),
        (None, None) => Ok(None),
        _ => bail!(
            "--grpc-tls-cert / SPARKS_GRPC_TLS_CERT and --grpc-tls-key / SPARKS_GRPC_TLS_KEY \
             must either both be set or both be omitted"
        ),
    }
}

fn load_certified_key(
    cert_bytes: &[u8],
    key_bytes: &[u8],
    cert_path: &Path,
    key_path: &Path,
) -> anyhow::Result<Arc<CertifiedKey>> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_bytes)
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing PEM certificates from {}", cert_path.display()))?;
    if certs.is_empty() {
        bail!("no PEM certificates found in {}", cert_path.display());
    }
    let key = PrivateKeyDer::from_pem_slice(key_bytes)
        .with_context(|| format!("parsing PEM private key from {}", key_path.display()))?;
    let signing_key = rustls::crypto::ring::sign::any_supported_type(&key)
        .with_context(|| format!("loading private key from {}", key_path.display()))?;
    let certified = CertifiedKey::new(certs, signing_key);
    certified.keys_match().with_context(|| {
        format!(
            "certificate {} does not match private key {}",
            cert_path.display(),
            key_path.display()
        )
    })?;
    Ok(Arc::new(certified))
}

struct LoadedCert {
    certified: Arc<CertifiedKey>,
    cert_bytes: Vec<u8>,
    key_bytes: Vec<u8>,
}

/// Rustls `ResolvesServerCert` backed by PEM files on disk, reloadable in-place so Kubernetes
/// cert-manager Secret rotations take effect without restarting `sparks-core`.
pub struct ReloadableCertResolver {
    cert_path: PathBuf,
    key_path: PathBuf,
    current: RwLock<LoadedCert>,
}

impl fmt::Debug for ReloadableCertResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReloadableCertResolver")
            .field("cert_path", &self.cert_path)
            .field("key_path", &self.key_path)
            .finish()
    }
}

impl ReloadableCertResolver {
    /// Loads and validates the initial certificate chain and private key synchronously so startup
    /// fails fast on missing, corrupt, or mismatched files.
    pub fn load(cert_path: PathBuf, key_path: PathBuf) -> anyhow::Result<Self> {
        let cert_bytes = std::fs::read(&cert_path)
            .with_context(|| format!("reading gRPC TLS certificate {}", cert_path.display()))?;
        let key_bytes = std::fs::read(&key_path)
            .with_context(|| format!("reading gRPC TLS private key {}", key_path.display()))?;
        let certified = load_certified_key(&cert_bytes, &key_bytes, &cert_path, &key_path)?;
        Ok(Self {
            cert_path,
            key_path,
            current: RwLock::new(LoadedCert {
                certified,
                cert_bytes,
                key_bytes,
            }),
        })
    }

    /// Re-reads the certificate and key files and atomically swaps the active `CertifiedKey` when
    /// their bytes have changed. On any read, parse, or key-mismatch error, keeps the previously
    /// loaded certificate active and returns the error for logging.
    pub fn reload_if_changed(&self) -> anyhow::Result<bool> {
        let cert_bytes = std::fs::read(&self.cert_path).with_context(|| {
            format!("reading gRPC TLS certificate {}", self.cert_path.display())
        })?;
        let key_bytes = std::fs::read(&self.key_path)
            .with_context(|| format!("reading gRPC TLS private key {}", self.key_path.display()))?;
        {
            let guard = self.current.read().unwrap_or_else(|e| e.into_inner());
            if guard.cert_bytes == cert_bytes && guard.key_bytes == key_bytes {
                return Ok(false);
            }
        }
        let certified =
            load_certified_key(&cert_bytes, &key_bytes, &self.cert_path, &self.key_path)?;
        let mut guard = self.current.write().unwrap_or_else(|e| e.into_inner());
        *guard = LoadedCert {
            certified,
            cert_bytes,
            key_bytes,
        };
        Ok(true)
    }
}

impl ResolvesServerCert for ReloadableCertResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let guard = self.current.read().unwrap_or_else(|e| e.into_inner());
        Some(Arc::clone(&guard.certified))
    }
}

/// Tonic-compatible TLS stream carrying peer/local `TcpConnectInfo`.
pub struct GrpcTlsStream {
    inner: TlsStream<TcpStream>,
    connect_info: TcpConnectInfo,
}

impl Connected for GrpcTlsStream {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.connect_info.clone()
    }
}

impl AsyncRead for GrpcTlsStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for GrpcTlsStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn configure_tcp(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let keepalive = TcpKeepalive::new().with_time(TCP_KEEPALIVE);
    let _ = SockRef::from(stream).set_tcp_keepalive(&keepalive);
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|&stopped| stopped).await;
}

/// Validates the TLS certificate/key pair, binds a TCP listener on `addr`, spawns a periodic
/// certificate reload task and non-blocking TLS handshake acceptor, and returns the bound socket
/// address alongside an incoming stream ready for `tonic::transport::Server::serve_with_incoming_shutdown`.
pub async fn bind_tls_incoming(
    addr: SocketAddr,
    config: GrpcTlsConfig,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<(SocketAddr, ReceiverStream<io::Result<GrpcTlsStream>>)> {
    let resolver = Arc::new(ReloadableCertResolver::load(
        config.cert_path.clone(),
        config.key_path.clone(),
    )?);
    let mut server_config = ServerConfig::builder()
        .with_no_client_auth()
        .with_cert_resolver(resolver.clone());
    server_config.alpn_protocols = vec![b"h2".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(server_config));

    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding gRPC TLS listener on {addr}"))?;
    let local_addr = listener.local_addr().context("reading gRPC local_addr")?;

    let reload_interval = config.reload_interval.max(Duration::from_millis(50));
    let mut reload_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(reload_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // skip immediate tick; initial load just succeeded
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let res = resolver.clone();
                    match tokio::task::spawn_blocking(move || res.reload_if_changed()).await {
                        Ok(Ok(true)) => {
                            tracing::info!(
                                cert = %config.cert_path.display(),
                                "reloaded gRPC TLS certificate"
                            );
                        }
                        Ok(Ok(false)) => {}
                        Ok(Err(err)) => {
                            tracing::warn!(
                                error = %err,
                                cert = %config.cert_path.display(),
                                "failed to reload gRPC TLS certificate; keeping previous certificate"
                            );
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "gRPC TLS reload task panicked");
                        }
                    }
                }
                _ = wait_shutdown(&mut reload_shutdown) => break,
            }
        }
    });

    let (tx, rx) = mpsc::channel(ACCEPTED_QUEUE);
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_HANDSHAKES));
    let mut accept_shutdown = shutdown;
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                res = listener.accept() => res,
                _ = wait_shutdown(&mut accept_shutdown) => break,
            };
            let (tcp, remote_addr) = match accepted {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(error = %err, "gRPC TLS accept error");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            configure_tcp(&tcp);
            let connect_info = TcpConnectInfo {
                local_addr: tcp.local_addr().ok(),
                remote_addr: Some(remote_addr),
            };
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                tracing::warn!(%remote_addr, "dropping gRPC TLS connection: handshake concurrency limit reached");
                continue;
            };
            let acceptor = acceptor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let _permit = permit;
                match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                    Ok(Ok(tls)) => {
                        let _ = tx
                            .send(Ok(GrpcTlsStream {
                                inner: tls,
                                connect_info,
                            }))
                            .await;
                    }
                    Ok(Err(err)) => {
                        tracing::debug!(%remote_addr, error = %err, "gRPC TLS handshake failed");
                    }
                    Err(_) => {
                        tracing::debug!(%remote_addr, "gRPC TLS handshake timed out");
                    }
                }
            });
        }
    });

    Ok((local_addr, ReceiverStream::new(rx)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{CertificateParams, KeyPair};
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

    fn self_signed(cn: &str) -> (String, String) {
        let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        let key_pair = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();
        (cert.pem(), key_pair.serialize_pem())
    }

    #[test]
    fn parse_tls_args_requires_both_or_neither() {
        assert!(parse_tls_args(None, None, 300).unwrap().is_none());
        assert!(
            parse_tls_args(Some(PathBuf::from("")), Some(PathBuf::from("  ")), 300)
                .unwrap()
                .is_none()
        );
        assert!(parse_tls_args(Some(PathBuf::from("/a")), None, 300).is_err());
        assert!(parse_tls_args(None, Some(PathBuf::from("/b")), 300).is_err());
        let cfg = parse_tls_args(Some(PathBuf::from("/a")), Some(PathBuf::from("/b")), 1)
            .unwrap()
            .unwrap();
        assert_eq!(cfg.reload_interval, Duration::from_secs(5));
    }

    #[test]
    fn resolver_fails_fast_on_mismatch_and_hot_reloads_cleanly() {
        let dir = std::env::temp_dir().join(format!("sparks-tls-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let cert_path = dir.join("tls.crt");
        let key_path = dir.join("tls.key");

        let (cert_a, key_a) = self_signed("sparks-cert-a");
        let (cert_b, key_b) = self_signed("sparks-cert-b");

        // Mismatched initial pair fails fast.
        std::fs::write(&cert_path, &cert_a).unwrap();
        std::fs::write(&key_path, &key_b).unwrap();
        assert!(ReloadableCertResolver::load(cert_path.clone(), key_path.clone()).is_err());

        // Valid pair loads and records initial leaf DER.
        std::fs::write(&key_path, &key_a).unwrap();
        let resolver = ReloadableCertResolver::load(cert_path.clone(), key_path.clone()).unwrap();
        let der_a = resolver.current.read().unwrap().certified.cert[0].clone();
        assert!(!resolver.reload_if_changed().unwrap());

        // Transient mismatch during rotation returns Err and preserves cert A.
        std::fs::write(&cert_path, &cert_b).unwrap();
        assert!(resolver.reload_if_changed().is_err());
        assert_eq!(resolver.current.read().unwrap().certified.cert[0], der_a);

        // Once matching key B lands, reload swaps atomically to cert B.
        std::fs::write(&key_path, &key_b).unwrap();
        assert!(resolver.reload_if_changed().unwrap());
        let der_b = resolver.current.read().unwrap().certified.cert[0].clone();
        assert_ne!(der_a, der_b);
        assert!(!resolver.reload_if_changed().unwrap());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn grpc_tls_listener_serves_h2_and_rotates_live_cert() {
        let dir = std::env::temp_dir().join(format!("sparks-tls-live-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let cert_path = dir.join("tls.crt");
        let key_path = dir.join("tls.key");

        let (cert_a, key_a) = self_signed("sparks-live-a");
        let (cert_b, key_b) = self_signed("sparks-live-b");
        std::fs::write(&cert_path, &cert_a).unwrap();
        std::fs::write(&key_path, &key_a).unwrap();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (addr, incoming) = bind_tls_incoming(
            "127.0.0.1:0".parse().unwrap(),
            GrpcTlsConfig {
                cert_path: cert_path.clone(),
                key_path: key_path.clone(),
                reload_interval: Duration::from_millis(100),
            },
            shutdown_rx.clone(),
        )
        .await
        .unwrap();

        let mut srv_shutdown = shutdown_rx;
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = srv_shutdown.wait_for(|&stopped| stopped).await;
                })
                .await
        });

        // Client trusting cert A connects with HTTP/2 over TLS (mirroring sparks-node build_endpoint)
        // and completes a real gRPC frame exchange (receiving Unimplemented from empty routes).
        let url = format!("https://localhost:{}", addr.port());
        let ch_a = Endpoint::from_shared(url.clone())
            .unwrap()
            .tls_config(
                ClientTlsConfig::new()
                    .with_enabled_roots()
                    .ca_certificate(Certificate::from_pem(cert_a.as_bytes())),
            )
            .unwrap()
            .connect()
            .await
            .expect("connect with cert A");
        let mut client_a = sparks_proto::pb::node_control_client::NodeControlClient::new(ch_a);
        let (_, empty_rx) = mpsc::channel(1);
        let status = client_a
            .control_stream(ReceiverStream::new(empty_rx))
            .await
            .expect_err("empty router returns Unimplemented over gRPC/HTTP2");
        assert_eq!(status.code(), tonic::Code::Unimplemented);

        // Rotate cert + key on disk without restarting server.
        std::fs::write(&cert_path, &cert_b).unwrap();
        std::fs::write(&key_path, &key_b).unwrap();

        // Wait until fresh connection trusting ONLY cert B succeeds and speaks gRPC/h2.
        let ep_b = Endpoint::from_shared(url)
            .unwrap()
            .tls_config(
                ClientTlsConfig::new()
                    .with_enabled_roots()
                    .ca_certificate(Certificate::from_pem(cert_b.as_bytes())),
            )
            .unwrap();
        let mut rotated = false;
        for _ in 0..40 {
            if let Ok(ch_b) = ep_b.connect().await {
                let mut client_b =
                    sparks_proto::pb::node_control_client::NodeControlClient::new(ch_b);
                let (_, rx_b) = mpsc::channel(1);
                if let Err(st) = client_b.control_stream(ReceiverStream::new(rx_b)).await
                    && st.code() == tonic::Code::Unimplemented
                {
                    rotated = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(rotated, "server did not hot-reload rotated TLS certificate");

        let _ = shutdown_tx.send(true);
        let _ = server.await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
