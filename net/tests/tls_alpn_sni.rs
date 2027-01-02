//! TLS ALPN/SNI capture, slot hot-reload and transport dehydration round-trip tests.

use std::{convert::Infallible, io, net::Ipv4Addr, time::Duration};

use anydb_net::{
  CoreHook, CoreServer, Error, IdleConnPool, IdleParkReq, IdleTake, IdleTls, IdleTransport,
  NetConn, NetListener, NetTcpStream, NetUdsStream, Shutdown, SpiTlsConv, TlsAcceptorSlot,
};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleParkReq as SpiIdleParkReq, IdleSessionSpi,
  IdleTls as SpiIdleTls, IdleTlsMode, InlineOutcome, NetErr, NetResult, ProtocolServerSpi, RawConn,
  RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use hio::{
  current_net_core, spawn_local,
  tcp::TcpStream,
  tls::{TlsAcceptor, TlsConnector},
};
use hio_buf::WriteRentExt;
use hio_cert::{bundle::server_config_builder, client::client_config_builder};
use hio_chan::oneshot;
use hio_conn::{CoreCfg, IdleWake, IoStream, ListenerCfg, TlsSource};
use hio_exec::timeout;
use hio_sync::{AbortSource, AbortToken};
use hio_trait::{AsyncReadRent, AsyncWriteRent};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{
  ClientConfig, RootCertStore,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct CertMaterial {
  cert_der: Vec<u8>,
  key_der: Vec<u8>,
  cert: CertificateDer<'static>,
  host: String,
}

impl CertMaterial {
  fn new(host: &str) -> io::Result<Self> {
    let CertifiedKey { cert, signing_key } = generate_simple_self_signed(vec![host.to_owned()])
      .map_err(|_| io::Error::other("certificate generation"))?;
    let cert_der = cert.der().to_vec();
    Ok(Self {
      cert_der: cert_der.clone(),
      key_der: signing_key.serialize_der(),
      cert: CertificateDer::from(cert_der),
      host: host.to_owned(),
    })
  }

  fn source(&self) -> TlsSource {
    TlsSource::der(self.cert_der.clone(), self.key_der.clone())
  }
}

fn client_cfg(material: &CertMaterial, alpn_li: Vec<Vec<u8>>) -> ClientConfig {
  let mut root = RootCertStore::empty();
  let _ = root.add(material.cert.clone());
  let mut cfg = client_config_builder()
    .expect("client TLS configuration")
    .with_root_certificates(root)
    .with_no_client_auth();
  cfg.alpn_protocols = alpn_li;
  cfg
}

struct MockSession;

impl IdleSessionSpi for MockSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

/// Accepts one userspace TLS connection and consumes its first plaintext byte.
///
/// The rest of the application record stays inside the detached TLS state, so
/// every caller exercises a genuinely buffered record.
async fn accept_buffered_userspace_tls(
  listener: &NetListener,
  acceptor: &TlsAcceptor,
) -> io::Result<NetConn> {
  let conn = listener.accept_plain().await.map_err(io::Error::other)?;
  let IoStream::Tcp(io) = conn.io else {
    return Err(io::Error::other("expected plain TCP"));
  };
  let (tls, _sni) = acceptor
    .accept_with_sni(io)
    .await
    .map_err(io::Error::other)?;
  assert!(!tls.is_ktls_offloaded());
  let mut conn = NetConn::new(conn.peer, IoStream::Tls(tls), conn.pool);
  let (res, buf) = conn.io.read(vec![0u8; 1]).await;
  if res? != 1 || buf[0] != b'p' {
    return Err(io::Error::other("unexpected first plaintext byte"));
  }
  let IoStream::Tls(tls) = &conn.io else {
    return Err(io::Error::other("expected userspace TLS"));
  };
  assert!(tls.has_buffered_read());
  Ok(conn)
}

#[hio::test]
async fn captures_alpn_sni_and_rehydrates_tls_transport() -> io::Result<()> {
  let mat = CertMaterial::new("db.org.local")?;
  let alpn_li = vec![b"valkey".to_vec()];
  let slot = TlsAcceptorSlot::with_alpn(mat.source(), alpn_li).map_err(io::Error::other)?;
  assert_eq!(slot.alpn_li(), &[b"valkey".to_vec()]);

  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let (parked_tx, parked_rx) = oneshot::channel::<()>();
  let server_slot = slot.clone();
  let server = async move {
    let mut conn = listener
      .accept_plain()
      .await
      .map_err(io::Error::other)?
      .upgrade_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    assert!(conn.is_tls());
    assert_eq!(conn.sni_host(), Some("db.org.local"));
    // `hio_tls` keeps the negotiated protocol across a kTLS offload, so the
    // driver reports the value the transport actually observed.
    assert_eq!(conn.alpn(), Some(b"valkey".as_slice()));
    assert_eq!(conn.take_sni().as_deref(), Some("db.org.local"));
    assert_eq!(conn.sni_host(), None);

    let peer = conn.peer;
    let IdleTransport { io, tls, pool } = conn.into_idle_transport().map_err(io::Error::other)?;
    if tls.mode() == IdleTlsMode::UserTls {
      assert!(matches!(tls, IdleTls::UserTls(_)));
    }
    let mut idle_pool = IdleConnPool::new(16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park_settled(
        101,
        IdleParkReq {
          io,
          tls,
          abort: abort.token(),
          session: MockSession,
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .await
      .map_err(io::Error::other)?;
    assert_eq!(idle_pool.len(), 1);
    // A TLS 1.3 handshake read can capture application data that arrives before
    // the server reaches its idle boundary. The client therefore waits until
    // the transport is parked, keeping the strict buffered-read guard satisfied.
    parked_tx
      .send(())
      .map_err(|_| io::Error::other("client gone"))?;

    let event = loop {
      match idle_pool.next_event().await.map_err(io::Error::other)? {
        IdleWake::Ready(cnt) => {
          break idle_pool
            .event_slice(cnt)
            .first()
            .copied()
            .ok_or_else(|| io::Error::other("missing ready event"))?;
        }
        IdleWake::Sweep => {}
      }
    };
    let outcome = idle_pool.resume_event(event);
    if let Some(err) = outcome.err {
      return Err(io::Error::other(err));
    }
    let Some(IdleTake::Resumed(resumed)) = outcome.take else {
      return Err(io::Error::other("expected resumed connection"));
    };
    let mut restored = NetConn::from_idle_transport(
      peer,
      IdleTransport {
        io: resumed.io,
        tls: resumed.tls,
        pool,
      },
    );
    let (res, buf) = restored.io.read(vec![0u8; 4]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ping");
    restored.io.write_all(b"pong".to_vec()).await.0?;
    restored.io.flush().await?;
    Ok(())
  };

  let client_cfg = client_cfg(&mat, vec![b"valkey".to_vec()]);
  let host = mat.host.clone();
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());
    let mut tls = connector
      .connect(&host, tcp)
      .await
      .map_err(io::Error::other)?;
    parked_rx
      .await
      .map_err(|_| io::Error::other("server did not park"))?;
    tls.write_all(b"ping".to_vec()).await.0?;
    tls.flush().await?;
    let (res, buf) = tls.read(vec![0u8; 4]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"pong");
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn rejects_userspace_tls_dehydration_with_buffered_plaintext() -> io::Result<()> {
  let mat = CertMaterial::new("user.tls.local")?;
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  // Traffic-secret extraction is what lets kTLS take record protection over,
  // so a configuration without it keeps every platform on userspace TLS.
  let mut server_cfg = server_config_builder()
    .expect("server TLS configuration")
    .with_no_client_auth()
    .with_single_cert(
      vec![CertificateDer::from(mat.cert_der.clone())],
      PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(mat.key_der.clone())),
    )
    .map_err(io::Error::other)?;
  server_cfg.alpn_protocols = vec![b"valkey".to_vec()];
  let acceptor = TlsAcceptor::new(server_cfg.into(), current_net_core().shared_pool());

  let server = async move {
    // Buffered decrypted plaintext must block the transport-level dehydration.
    let conn = accept_buffered_userspace_tls(&listener, &acceptor).await?;
    let err = conn
      .into_idle_transport()
      .err()
      .ok_or_else(|| io::Error::other("buffered userspace TLS must not dehydrate"))?;
    assert!(matches!(err, Error::IdleWouldBlock));

    // The idle pool enforces the same guard at its parking boundary.
    let conn = accept_buffered_userspace_tls(&listener, &acceptor).await?;
    let IoStream::Tls(tls) = conn.io else {
      return Err(io::Error::other("expected userspace TLS"));
    };
    assert!(tls.has_buffered_read());
    let (io, state) = tls.into_parts();
    let mut pool = IdleConnPool::new(16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    let err = pool
      .park(
        702,
        IdleParkReq {
          io,
          tls: IdleTls::UserTls(Box::new(state)),
          abort: abort.token(),
          session: MockSession,
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .err()
      .ok_or_else(|| io::Error::other("buffered userspace TLS must not park"))?;
    assert!(matches!(err, Error::IdleWouldBlock));
    assert!(pool.is_empty());
    Ok(())
  };

  let client_cfg = client_cfg(&mat, vec![b"valkey".to_vec()]);
  let host = mat.host.clone();
  let client = async move {
    let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());
    for _ in 0..2 {
      let tcp = TcpStream::connect(current_net_core(), addr).await?;
      let mut tls = connector
        .connect(&host, tcp)
        .await
        .map_err(io::Error::other)?;
      tls.write_all(b"ping".to_vec()).await.0?;
      tls.flush().await?;
    }
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn ktls_never_fabricates_an_unnegotiated_alpn() -> io::Result<()> {
  let mat = CertMaterial::new("no.alpn.local")?;
  // The server is configured with one protocol, but the client offers none, so
  // the handshake negotiates nothing. The driver must report that absence even
  // when a kernel offload dropped the userspace record instead of guessing the
  // configured protocol.
  let slot =
    TlsAcceptorSlot::with_alpn(mat.source(), vec![b"valkey".to_vec()]).map_err(io::Error::other)?;
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server_slot = slot.clone();
  let server = async move {
    let mut conn = listener
      .accept_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    assert_eq!(conn.alpn(), None, "an unnegotiated ALPN must stay unknown");
    let (res, buf) = conn.io.read(vec![0_u8; 2]).await;
    let n = res?;
    conn.io.write_all(buf[..n].to_vec()).await.0?;
    conn.io.flush().await?;
    Ok(())
  };

  let client_cfg = client_cfg(&mat, Vec::new());
  let host = mat.host.clone();
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());
    let mut tls = connector
      .connect(&host, tcp)
      .await
      .map_err(io::Error::other)?;
    tls.write_all(b"ok".to_vec()).await.0?;
    tls.flush().await?;
    let (res, buf) = tls.read(vec![0_u8; 2]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ok");
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn slot_reload_and_install_preserve_alpn() -> io::Result<()> {
  let mat_old = CertMaterial::new("old.org.local")?;
  let mat_new = CertMaterial::new("new.org.local")?;
  let slot = TlsAcceptorSlot::with_alpn(mat_old.source(), vec![b"postgresql".to_vec()])
    .map_err(io::Error::other)?;
  slot.reload().await.map_err(io::Error::other)?;
  slot
    .install(mat_new.source())
    .await
    .map_err(io::Error::other)?;

  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server_slot = slot.clone();
  let server = async move {
    let mut conn = listener
      .accept_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    assert_eq!(conn.sni_host(), Some("new.org.local"));
    assert_eq!(conn.alpn(), Some(b"postgresql".as_slice()));
    let (res, buf) = conn.io.read(vec![0u8; 2]).await;
    let n = res?;
    conn.io.write_all(buf[..n].to_vec()).await.0?;
    conn.io.flush().await?;
    Ok(())
  };

  let client_cfg = client_cfg(&mat_new, vec![b"postgresql".to_vec()]);
  let host = mat_new.host.clone();
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());
    let mut tls = connector
      .connect(&host, tcp)
      .await
      .map_err(io::Error::other)?;
    tls.write_all(b"ok".to_vec()).await.0?;
    tls.flush().await?;
    let (res, buf) = tls.read(vec![0u8; 2]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ok");
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn custom_alpn_survives_split() -> io::Result<()> {
  let mat = CertMaterial::new("split.alpn.local")?;
  let alpn = b"anydb.custom".to_vec();
  let slot =
    TlsAcceptorSlot::with_alpn(mat.source(), vec![alpn.clone()]).map_err(io::Error::other)?;
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let acceptor = slot.get();
  let expected = alpn.clone();
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let IoStream::Tcp(io) = conn.io else {
      return Err(io::Error::other("expected plain TCP"));
    };
    let (tls, _sni) = acceptor
      .accept_with_sni(io)
      .await
      .map_err(io::Error::other)?;
    assert_eq!(tls.alpn_protocol(), Some(expected.as_slice()));
    let (mut rd, mut wr) = tls.into_split_with(TcpStream::into_split);
    // Both halves read the copy extracted at split time, so a custom protocol
    // survives even when kernel offload dropped the userspace TLS machine.
    assert_eq!(rd.alpn_protocol(), Some(expected.as_slice()));
    assert_eq!(wr.alpn_protocol(), Some(expected.as_slice()));
    let (res, buf) = rd.read(vec![0u8; 4]).await;
    let n = res?;
    wr.write_all(buf[..n].to_vec()).await.0?;
    wr.flush().await?;
    Ok(())
  };

  let client_cfg = client_cfg(&mat, vec![alpn]);
  let host = mat.host.clone();
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());
    let mut tls = connector
      .connect(&host, tcp)
      .await
      .map_err(io::Error::other)?;
    tls.write_all(b"ping".to_vec()).await.0?;
    tls.flush().await?;
    let (res, buf) = tls.read(vec![0u8; 4]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ping");
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

struct InfallibleSession;

impl IdleSessionSpi for InfallibleSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

struct InfalliblePlainProto;

impl ProtocolServerSpi for InfalliblePlainProto {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type UserTls = Infallible;
  type Conn = NetTcpStream;
  type Session = InfallibleSession;

  async fn handshake(
    &self,
    raw: RawConn<Self::TcpStream, Self::UdsStream>,
    _abort: AbortToken,
  ) -> NetResult<HandshakeOutcome<Self::Conn>> {
    let RawConn::Tcp(mut io, _peer) = raw else {
      return Err(NetErr::Protocol("unexpected non-TCP connection".into()));
    };
    let (res, hdr) = io.read(vec![0u8; 4]).await;
    let n = res.map_err(|err| NetErr::Io(err.into()))?;
    if n < 4 || &hdr[..4] != b"PING" {
      return Err(NetErr::Protocol(
        "unexpected non-plaintext handshake".into(),
      ));
    }
    io.write_all(b"PONG".to_vec())
      .await
      .0
      .map_err(|err| NetErr::Io(err.into()))?;
    io.flush().await.map_err(|err| NetErr::Io(err.into()))?;
    Ok(HandshakeOutcome::Conn(io))
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    RunOutcome::Idle(Box::new(SpiIdleParkReq {
      io: conn,
      tls: SpiIdleTls::Plain,
      abort,
      session: InfallibleSession,
      idle_timeout_ms: 0,
      deep_delay_ms: 0,
      tenant_id: None,
      deadline_ms: None,
    }))
  }

  async fn resume(&self, _idle: SpiResumedConn<Self>, _abort: AbortToken) -> NetResult<Self::Conn> {
    Err(NetErr::Closed)
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Session,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    InlineOutcome::Unpark
  }
}

struct NoopHook;

impl CoreHook<InfalliblePlainProto> for NoopHook {
  fn conn_started(&self, _id: u64, _conn: &mut NetTcpStream) {}

  async fn conn_closed(&self, _id: u64) {}
}

#[hio::test]
async fn rv42_01_infallible_core_server_rejects_userspace_tls_state() -> io::Result<()> {
  // 1. Live CoreServer with UserTls = Infallible accepts plaintext and rejects unexpected TLS ClientHello bytes.
  let plain_listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let srv_addr = plain_listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let server = CoreServer::build(
    plain_listener,
    InfalliblePlainProto,
    NoopHook,
    CoreCfg::default(),
    stop.clone(),
  )
  .map_err(io::Error::other)?;
  let srv_task = spawn_local(async move { server.run().await });

  let mat = CertMaterial::new("rv42.local")?;
  let client_cfg = client_cfg(&mat, Vec::new());
  let host = mat.host.clone();

  let mut plain_cli = TcpStream::connect(current_net_core(), srv_addr).await?;
  plain_cli.write_all(b"PING".to_vec()).await.0?;
  plain_cli.flush().await?;
  let (res, pong) = plain_cli.read(vec![0u8; 4]).await;
  assert_eq!(res?, 4);
  assert_eq!(&pong[..4], b"PONG");
  drop(plain_cli);

  let tls_probe_tcp = TcpStream::connect(current_net_core(), srv_addr).await?;
  let probe_connector =
    TlsConnector::new(client_cfg.clone().into(), current_net_core().shared_pool());
  assert!(
    probe_connector.connect(&host, tls_probe_tcp).await.is_err(),
    "CoreServer with UserTls = Infallible must reject unexpected TLS handshake"
  );
  stop.trigger();
  srv_task
    .await
    .map_err(|_| io::Error::other("core server panicked"))?
    .map_err(io::Error::other)?;

  // 2. SpiTlsConv for UserTls = Infallible accepts Plain/Ktls and rejects UserTls(TlsState) as Protocol error.
  let slot = TlsAcceptorSlot::new(mat.source()).map_err(io::Error::other)?;
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server_check = async move {
    let conn = listener.accept_tls(&slot).await.map_err(io::Error::other)?;
    let IoStream::Tls(tls) = conn.io else {
      return Err(io::Error::other("expected userspace TLS"));
    };
    let (_io, state) = tls.into_parts();
    assert!(matches!(
      <Infallible as SpiTlsConv>::from_hio_tls(hio_conn::IdleTls::Plain),
      Ok(SpiIdleTls::Plain)
    ));
    assert!(matches!(
      <Infallible as SpiTlsConv>::from_hio_tls(hio_conn::IdleTls::Ktls),
      Ok(SpiIdleTls::Ktls)
    ));
    let err = <Infallible as SpiTlsConv>::from_hio_tls(hio_conn::IdleTls::UserTls(Box::new(state)))
      .err()
      .ok_or_else(|| io::Error::other("Infallible SpiTlsConv must reject UserTls state"))?;
    assert!(matches!(err, hio_conn::Error::Protocol(_)));
    Ok(())
  };

  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());
    let _tls = connector
      .connect(&host, tcp)
      .await
      .map_err(io::Error::other)?;
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server_check, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}
