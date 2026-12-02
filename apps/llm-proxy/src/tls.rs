//! Listener TLS, behind the daemon's `tls` feature: `[server.tls]` gives
//! every socket the daemon binds the same certificate and key.

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::Context as _;
use axum::serve::Listener;
use llm_proxy_core::provider_config::TlsConfig;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::ring::default_provider;
use tokio_rustls::rustls::pki_types::pem::{self, PemObject};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::server::TlsStream;
use tracing::{debug, trace};

pub(crate) use tokio_rustls::TlsAcceptor;

/// How long one TLS handshake may take. A connection that gets no further
/// is dropped after it.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Builds the acceptor every daemon socket shares from `[server.tls]`.
///
/// # Errors
///
/// `anyhow` naming the file when the certificate chain or the key cannot be
/// read or parsed, when the chain holds no certificate, or when the key
/// does not match the chain's leaf. The key's bytes never reach the error.
pub(crate) fn tls_acceptor(tls: &TlsConfig) -> anyhow::Result<TlsAcceptor> {
    let chain = CertificateDer::pem_file_iter(&tls.cert)
        .with_context(|| format!("reading the TLS certificate chain {}", tls.cert.display()))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing the TLS certificate chain {}", tls.cert.display()))?;
    anyhow::ensure!(
        !chain.is_empty(),
        "the TLS certificate chain {} holds no certificate",
        tls.cert.display()
    );
    let key =
        PrivateKeyDer::from_pem_file(&tls.key).map_err(|error| key_pem_error(&tls.key, error))?;
    let config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .context("choosing the TLS protocol versions")?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .with_context(|| {
            format!(
                "matching the TLS private key {} with the leaf of {}",
                tls.key.display(),
                tls.cert.display()
            )
        })?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Translates a private-key PEM failure without chaining `pem::Error`, whose
/// syntax variants carry raw bytes from the key file.
fn key_pem_error(path: &Path, error: pem::Error) -> anyhow::Error {
    match error {
        pem::Error::Io(io_err) => anyhow::Error::new(io_err)
            .context(format!("reading the TLS private key {}", path.display())),
        pem::Error::NoItemsFound => anyhow::anyhow!(
            "parsing the TLS private key {}: holds no private key",
            path.display()
        ),
        pem::Error::IllegalSectionStart { .. } => anyhow::anyhow!(
            "parsing the TLS private key {}: malformed PEM BEGIN header",
            path.display()
        ),
        pem::Error::MissingSectionEnd { .. } => anyhow::anyhow!(
            "parsing the TLS private key {}: missing PEM END marker",
            path.display()
        ),
        pem::Error::Base64Decode(_) => anyhow::anyhow!(
            "parsing the TLS private key {}: invalid base64 in PEM section",
            path.display()
        ),
        pem::Error::SectionTooLarge => anyhow::anyhow!(
            "parsing the TLS private key {}: PEM section exceeds size limit",
            path.display()
        ),
        _ => anyhow::anyhow!(
            "parsing the TLS private key {}: invalid PEM",
            path.display()
        ),
    }
}

/// One connection a daemon socket accepted: TLS, or plain TCP when
/// `[server.tls]` is not set.
pub(crate) enum Conn {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

/// The listener each daemon socket binds: TLS on every connection when an
/// acceptor is given, plain TCP without one. Either way the connection's
/// address is the TCP peer.
pub(crate) struct DaemonListener {
    tcp: TcpListener,
    /// The acceptor and the handshakes in flight, each on its own task so
    /// a stalled one holds up no other connection; `None` without
    /// `[server.tls]`.
    tls: Option<(
        TlsAcceptor,
        JoinSet<Option<(TlsStream<TcpStream>, SocketAddr)>>,
    )>,
    /// How long one handshake may take.
    handshake_timeout: Duration,
}

impl DaemonListener {
    /// Serves TLS on `tcp` with `acceptor`, or plain TCP when it is `None`.
    pub(crate) fn new(tcp: TcpListener, acceptor: Option<&TlsAcceptor>) -> Self {
        Self {
            tcp,
            tls: acceptor.cloned().map(|acceptor| (acceptor, JoinSet::new())),
            handshake_timeout: HANDSHAKE_TIMEOUT,
        }
    }
}

impl Listener for DaemonListener {
    type Io = Conn;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Conn, SocketAddr) {
        let Some((acceptor, handshakes)) = self.tls.as_mut() else {
            let (stream, peer) = Listener::accept(&mut self.tcp).await;
            return (Conn::Plain(nodelay(stream)), peer);
        };
        loop {
            tokio::select! {
                biased;
                finished = handshakes.join_next(), if !handshakes.is_empty() => match finished {
                    Some(Ok(Some((stream, peer)))) => {
                        return (Conn::Tls(Box::new(stream)), peer);
                    }
                    // A failed handshake was logged with its peer address.
                    Some(Ok(None)) => {}
                    Some(Err(error)) => debug!(%error, "a TLS handshake task ended early"),
                    None => {}
                },
                accepted = Listener::accept(&mut self.tcp) => {
                    let (stream, peer) = accepted;
                    let bound = self.handshake_timeout;
                    handshakes.spawn(handshake(acceptor.clone(), nodelay(stream), peer, bound));
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.tcp.local_addr()
    }
}

/// Runs one handshake under `bound`. `None` when it fails or does not
/// finish in time; the failure is logged with the peer address.
async fn handshake(
    acceptor: TlsAcceptor,
    stream: TcpStream,
    peer: SocketAddr,
    bound: Duration,
) -> Option<(TlsStream<TcpStream>, SocketAddr)> {
    match timeout(bound, acceptor.accept(stream)).await {
        Ok(Ok(stream)) => Some((stream, peer)),
        Ok(Err(error)) => {
            debug!(%peer, %error, "TLS handshake failed");
            None
        }
        Err(_) => {
            debug!(%peer, "TLS handshake did not finish in time");
            None
        }
    }
}

/// Sets TCP_NODELAY before any handshake runs, as the plain listener does
/// when it accepts.
fn nodelay(stream: TcpStream) -> TcpStream {
    if let Err(error) = stream.set_nodelay(true) {
        trace!(%error, "failed to set TCP_NODELAY on accepted connection");
    }
    stream
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::ConnectInfo;
    use axum::routing::get;
    use axum::serve::ListenerExt;
    use std::io::Read as _;
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};

    const WAIT_LIMIT: Duration = Duration::from_secs(5);

    /// `[server.tls]` over a self-signed certificate for loopback, with
    /// that certificate to trust as a client.
    struct LoopbackCert {
        dir: tempfile::TempDir,
        config: TlsConfig,
        der: CertificateDer<'static>,
    }

    fn loopback_cert() -> LoopbackCert {
        let key = rcgen::KeyPair::generate().expect("key pair");
        let cert =
            rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
                .expect("certificate parameters")
                .self_signed(&key)
                .expect("certificate");
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("cert.pem"), cert.pem()).expect("certificate file");
        std::fs::write(dir.path().join("key.pem"), key.serialize_pem()).expect("key file");
        LoopbackCert {
            config: TlsConfig {
                cert: dir.path().join("cert.pem"),
                key: dir.path().join("key.pem"),
            },
            der: cert.der().clone(),
            dir,
        }
    }

    /// A TLS client configuration that trusts `roots` and nothing else.
    fn trusting(roots: Vec<CertificateDer<'static>>) -> Arc<ClientConfig> {
        let mut store = RootCertStore::empty();
        for der in roots {
            store.add(der).expect("trust anchor");
        }
        Arc::new(
            ClientConfig::builder_with_provider(Arc::new(default_provider()))
                .with_safe_default_protocol_versions()
                .expect("protocol versions")
                .with_root_certificates(store)
                .with_no_client_auth(),
        )
    }

    /// A `/` route answering with the address the router sees the
    /// connection come from, served with `acceptor`; its address.
    async fn bound_peer_echo(acceptor: Option<&TlsAcceptor>) -> SocketAddr {
        let router = Router::new().route(
            "/",
            get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() }),
        );
        let tcp = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let listener = DaemonListener::new(tcp, acceptor);
        let addr = listener.local_addr().expect("address");
        tokio::spawn(async move {
            let listener = listener.tap_io(|_| {});
            let service = router.into_make_service_with_connect_info::<SocketAddr>();
            if let Err(error) = axum::serve(listener, service).await {
                eprintln!("the test server stopped: {error}");
            }
        });
        addr
    }

    /// `GET target` over TLS on a fresh connection, with the client's own
    /// address. `Err` when the handshake fails.
    async fn https_get(
        addr: SocketAddr,
        client: &Arc<ClientConfig>,
        target: &str,
    ) -> io::Result<(String, SocketAddr)> {
        let tcp = TcpStream::connect(addr).await?;
        let local = tcp.local_addr()?;
        let server = ServerName::try_from("localhost").expect("a server name");
        let mut tls = TlsConnector::from(Arc::clone(client))
            .connect(server, tcp)
            .await?;
        let request = format!("GET {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        tls.write_all(request.as_bytes()).await?;
        let mut reply = String::new();
        match tls.read_to_string(&mut reply).await {
            // The server closes the connection after its answer without a
            // close_notify alert.
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {}
            other => {
                other?;
            }
        }
        Ok((reply, local))
    }

    /// A connection to `addr` that never starts a handshake, readable
    /// without blocking.
    fn stalled_connection(addr: SocketAddr) -> std::net::TcpStream {
        let stream = std::net::TcpStream::connect(addr).expect("connect");
        stream.set_nonblocking(true).expect("nonblocking");
        stream
    }

    /// Waits until the server closes `stream`.
    async fn closed(stream: &mut std::net::TcpStream) {
        let started = Instant::now();
        loop {
            match stream.read(&mut [0]) {
                Ok(0) => return,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(
                        started.elapsed() < WAIT_LIMIT,
                        "the server never closed the connection"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                outcome => {
                    panic!("the server wrote to a connection with no handshake: {outcome:?}")
                }
            }
        }
    }

    #[tokio::test]
    async fn a_stalled_handshake_does_not_hold_up_the_next_connection() {
        let cert = loopback_cert();
        let acceptor = tls_acceptor(&cert.config).expect("acceptor");
        let addr = bound_peer_echo(Some(&acceptor)).await;

        let mut stalled = stalled_connection(addr);
        let (reply, local) = https_get(addr, &trusting(vec![cert.der.clone()]), "/")
            .await
            .expect("the connection behind the stalled one is served");
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        assert!(
            reply.ends_with(&local.to_string()),
            "the router sees the TCP peer of a TLS connection: {reply}"
        );
        assert!(
            matches!(stalled.read(&mut [0]), Err(error) if error.kind() == io::ErrorKind::WouldBlock),
            "the stalled connection was still open while the next one was served"
        );
    }

    #[tokio::test]
    async fn a_stalled_handshake_is_closed_at_the_bound_and_the_listener_goes_on() {
        let cert = loopback_cert();
        let acceptor = tls_acceptor(&cert.config).expect("acceptor");
        let tcp = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let mut listener = DaemonListener::new(tcp, Some(&acceptor));
        listener.handshake_timeout = Duration::from_millis(200);
        let addr = listener.local_addr().expect("address");
        let router = Router::new().route("/", get(|| async { "still serving" }));
        tokio::spawn(async move {
            let listener = listener.tap_io(|_| {});
            let service = router.into_make_service_with_connect_info::<SocketAddr>();
            if let Err(error) = axum::serve(listener, service).await {
                eprintln!("the test server stopped: {error}");
            }
        });

        let mut stalled = stalled_connection(addr);
        closed(&mut stalled).await;

        let client = trusting(vec![cert.der]);
        let (reply, _) = https_get(addr, &client, "/")
            .await
            .expect("the listener serves after a handshake ran out of time");
        assert!(reply.ends_with("still serving"), "{reply}");
    }

    #[tokio::test]
    async fn a_failed_handshake_costs_the_next_connection_nothing() {
        let cert = loopback_cert();
        let acceptor = tls_acceptor(&cert.config).expect("acceptor");
        let addr = bound_peer_echo(Some(&acceptor)).await;

        // An HTTP request is not a TLS ClientHello.
        let mut plain = TcpStream::connect(addr).await.expect("connect");
        plain
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .expect("plaintext request");
        let mut bytes = Vec::new();
        tokio::time::timeout(WAIT_LIMIT, plain.read_to_end(&mut bytes))
            .await
            .expect("the server closes the connection")
            .expect("read to end");
        assert!(
            !bytes.windows(5).any(|window| window == b"HTTP/"),
            "a plaintext request is refused with an alert, never answered: {}",
            String::from_utf8_lossy(&bytes)
        );

        let (reply, _) = https_get(addr, &trusting(vec![cert.der]), "/")
            .await
            .expect("the listener serves after a failed handshake");
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    }

    #[test]
    fn a_key_that_does_not_match_the_certificate_is_refused_naming_both_files() {
        let cert = loopback_cert();
        let other = rcgen::KeyPair::generate().expect("key pair");
        let other_pem = other.serialize_pem();
        let key = cert.dir.path().join("other-key.pem");
        std::fs::write(&key, &other_pem).expect("key file");
        let mut config = cert.config.clone();
        config.key = key.clone();

        let message = format!(
            "{:#}",
            tls_acceptor(&config).err().expect("a mismatched key")
        );
        assert!(
            message.contains(&key.display().to_string())
                && message.contains(&cert.config.cert.display().to_string()),
            "the refusal names both files: {message}"
        );
        for line in other_pem.lines().skip(1) {
            assert!(
                !message.contains(line),
                "key bytes reached the error: {message}"
            );
        }
    }

    #[test]
    fn a_key_file_with_a_malformed_header_is_refused_without_its_bytes() {
        let cert = loopback_cert();
        let key = cert.config.key.clone();
        let pem = std::fs::read_to_string(&key).expect("key file");
        // The header and the key's first line on one line: the PEM decoder
        // refuses that whole line, which then holds key material.
        let fused = pem.replacen(
            "-----BEGIN PRIVATE KEY-----\n",
            "-----BEGIN PRIVATE KEY-----",
            1,
        );
        std::fs::write(&key, &fused).expect("key file");

        let error = tls_acceptor(&cert.config).err().expect("a malformed key");
        for message in [format!("{error:#}"), format!("{error:?}")] {
            assert!(
                message.contains(&key.display().to_string()) && message.contains("BEGIN"),
                "the refusal names the file and what is wrong with it: {message}"
            );
            for line in pem.lines().skip(1) {
                let quoted = format!("{:?}", line.as_bytes());
                let quoted = quoted.trim_matches(['[', ']']);
                assert!(
                    !message.contains(line) && !message.contains(quoted),
                    "key bytes reached the error: {message}"
                );
            }
        }
    }

    #[test]
    fn a_certificate_file_that_cannot_be_read_is_refused_naming_its_path() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = TlsConfig {
            cert: dir.path().join("absent.pem"),
            key: dir.path().join("absent-key.pem"),
        };

        let message = format!("{:#}", tls_acceptor(&config).err().expect("no certificate"));
        assert!(
            message.contains(&config.cert.display().to_string()),
            "the refusal names the certificate file: {message}"
        );
    }

    #[test]
    fn a_chain_without_a_certificate_is_refused() {
        let cert = loopback_cert();
        std::fs::write(&cert.config.cert, "not a certificate\n").expect("empty chain");

        let message = format!(
            "{:#}",
            tls_acceptor(&cert.config).err().expect("no certificate")
        );
        assert!(
            message.contains("holds no certificate")
                && message.contains(&cert.config.cert.display().to_string()),
            "the refusal says what is wrong and where: {message}"
        );
    }
}
