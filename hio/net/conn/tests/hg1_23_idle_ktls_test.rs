//! Regression tests for `HG1_23`: `IoStream::into_idle` and `from_idle`
//! preserve kTLS offload state, negotiated ALPN, `IdleTlsMode::Ktls`, and Linux
//! `EIO` -> TLS `close_notify` EOF translation (without downgrading kTLS to
//! plain TCP or dropping ALPN/offload flags).

use core::{cell::Cell, time::Duration};
use std::{io, net::SocketAddr, rc::Rc};

use hio_buf::{BufPool, WriteRentExt};
use hio_cert::{
  CertStoreCfg,
  client::{ClientVerifyMode, client_config},
};
use hio_conn::{
  DehydratedOverlay, IdleConnPool, IdleParkReq, IdleSession, IdleTake, IdleTls, IdleTlsMode,
  IdleTransport, IoStream, ManagedFrameRead, NetConn, Result as ConnResult, TlsAcceptorSlot,
  TlsSource, TlsSourceTable,
};
use hio_exec::{Executor, join};
use hio_mock::{MockDriver, MockSock};
use hio_net::NetCore;
use hio_sync::AbortSource;
use hio_tcp::TcpStream;
use hio_tls::{SecretExtract, TlsConnector, ktls_compiled};
use hio_trait::{
  AsKtlsFd, AsyncReadRent, BufResult, Cap, Domain, DriverCfg, IdleEvent, IoBuf, IoBufMut, IoDriver,
  IoError, IoResult, IoVecBuf, IoVecBufMut, KtlsKey, NetDriver, PathView, Shutdown, SockCfg,
  SockType, TcpDriver, UdsDriver,
};

const CERT_DER: &[u8] = include_bytes!("../../../core/test/fixture/certs/localhost.der");
const KEY_DER: &[u8] = include_bytes!("../../../core/test/fixture/certs/key.der");
const LINUX_EIO: i32 = 5;

struct SteadySession;

impl IdleSession for SteadySession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> ConnResult<()> {
    Ok(())
  }
}

struct KtlsSock {
  inner: MockSock,
  ktls_installed: Cell<bool>,
  close_notify_pending: Rc<Cell<bool>>,
}

impl AsKtlsFd for KtlsSock {
  fn ktls_supported(&self) -> bool {
    true
  }

  fn ktls_raw_fd(&self) -> Option<i32> {
    Some(1)
  }

  fn install_ktls(&self, _tx: &KtlsKey, _rx: &KtlsKey) -> IoResult<()> {
    self.ktls_installed.set(true);
    Ok(())
  }

  fn ktls_consume_close_notify(&self) -> bool {
    self.close_notify_pending.replace(false)
  }
}

struct KtlsMockDriver {
  inner: Rc<MockDriver>,
  next_recv_eio: Rc<Cell<bool>>,
  close_notify_pending: Rc<Cell<bool>>,
}

impl KtlsMockDriver {
  fn new(inner: Rc<MockDriver>) -> Rc<Self> {
    Rc::new(Self {
      inner,
      next_recv_eio: Rc::new(Cell::new(false)),
      close_notify_pending: Rc::new(Cell::new(false)),
    })
  }

  fn wrap_sock(&self, inner: MockSock) -> KtlsSock {
    KtlsSock {
      inner,
      ktls_installed: Cell::new(false),
      close_notify_pending: Rc::clone(&self.close_notify_pending),
    }
  }
}

impl IoDriver for KtlsMockDriver {
  type Wake = <MockDriver as IoDriver>::Wake;

  const CAP: Cap = <MockDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }
}

impl NetDriver for KtlsMockDriver {
  type UnboundSock = <MockDriver as NetDriver>::UnboundSock;
  type Sock = KtlsSock;
  type BufPool = <MockDriver as NetDriver>::BufPool;
  type ManagedBuf = <MockDriver as NetDriver>::ManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    self.inner.sock_open(domain, ty, cfg)
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    self.inner.sock_adopt(unbound).map(|s| self.wrap_sock(s))
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    self.inner.buf_pool_new(buf_cap, buf_len)
  }

  fn buf_acquire(&self, pool: &Self::BufPool) -> IoResult<Self::ManagedBuf> {
    self.inner.buf_acquire(pool)
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.sock_close(sock.inner)
  }

  fn sock_drop(&self, sock: Self::Sock) {
    self.inner.sock_drop(sock.inner);
  }
}

impl TcpDriver for KtlsMockDriver {
  fn tcp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.tcp_bind(&sock.inner, addr)
  }

  fn tcp_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    self.inner.tcp_listen(&sock.inner, backlog)
  }

  fn tcp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.tcp_local_addr(&sock.inner)
  }

  fn tcp_peer_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.tcp_peer_addr(&sock.inner)
  }

  fn tcp_set_nodelay(&self, sock: &Self::Sock, nodelay: bool) -> IoResult<()> {
    self.inner.tcp_set_nodelay(&sock.inner, nodelay)
  }

  fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<(Self::UnboundSock, SocketAddr)>> + use<'a> {
    self.inner.tcp_accept_unbound(&listener.inner)
  }

  fn tcp_connect<'a>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.tcp_connect(&sock.inner, addr)
  }

  fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_connect_with(&sock.inner, addr, buf)
  }

  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let eio = self.next_recv_eio.replace(false);
    async move {
      if eio {
        return (
          Err(IoError::from(io::Error::from_raw_os_error(LINUX_EIO))),
          buf,
        );
      }
      self.inner.tcp_recv(&sock.inner, buf).await
    }
  }

  fn tcp_recv_managed<'a>(
    &'a self,
    sock: &'a Self::Sock,
    pool: &'a Self::BufPool,
  ) -> impl Future<Output = IoResult<Self::ManagedBuf>> + use<'a> {
    self.inner.tcp_recv_managed(&sock.inner, pool)
  }

  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_recv_vec(&sock.inner, buf)
  }

  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send(&sock.inner, buf)
  }

  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send_vec(&sock.inner, buf)
  }

  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send_zc(&sock.inner, buf)
  }

  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.tcp_shutdown(&sock.inner, how)
  }
}

impl UdsDriver for KtlsMockDriver {
  fn uds_bind(&self, path: PathView<'_>) -> IoResult<Self::Sock> {
    self.inner.uds_bind(path).map(|s| self.wrap_sock(s))
  }

  fn uds_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    self.inner.uds_listen(&sock.inner, backlog)
  }

  fn uds_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<Self::UnboundSock>> + use<'a> {
    self.inner.uds_accept_unbound(&listener.inner)
  }

  async fn uds_connect(&self, path: PathView<'_>) -> IoResult<Self::Sock> {
    self
      .inner
      .uds_connect(path)
      .await
      .map(|s| self.wrap_sock(s))
  }

  fn uds_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.uds_recv(&sock.inner, buf)
  }

  fn uds_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.uds_send(&sock.inner, buf)
  }

  fn uds_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.uds_shutdown(&sock.inner, how)
  }
}

fn build_tls_slot(
  alpn_li: Vec<Vec<u8>>,
  ktls: bool,
) -> (TlsAcceptorSlot, TlsConnector, Rc<BufPool>) {
  let pool = Rc::new(BufPool::new());
  let table = TlsSourceTable::new();
  table.insert(
    "localhost",
    TlsSource::der(CERT_DER.to_vec(), KEY_DER.to_vec()),
  );
  let slot = TlsAcceptorSlot::with_pool_table(
    table,
    Rc::clone(&pool),
    alpn_li.clone(),
    CertStoreCfg::new().with_ktls(ktls),
  )
  .expect("tls slot");
  let mut cli_cfg = client_config(ClientVerifyMode::NoVerify).expect("client cfg");
  cli_cfg.alpn_protocols = alpn_li;
  if ktls && ktls_compiled() {
    cli_cfg.enable_secret_extraction();
  }
  let connector = TlsConnector::new(cli_cfg.into(), Rc::clone(&pool));
  (slot, connector, pool)
}

/// Parked TLS mode expected for a stream whose offload state is `offloaded`.
const fn expected_mode(offloaded: bool) -> IdleTlsMode {
  if offloaded {
    IdleTlsMode::Ktls
  } else {
    IdleTlsMode::UserTls
  }
}

#[test]
fn ktls_offloaded_iostream_roundtrip_preserves_mode_alpn_and_close_notify() {
  let (raw, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let driver = KtlsMockDriver::new(Rc::clone(&raw));
  let exec = Executor::with_driver_clock(raw);
  exec.block_on(Box::pin(async move {
    let core = NetCore::new(Rc::clone(&driver));
    let (slot, connector, pool) = build_tls_slot(vec![b"h2".to_vec()], true);
    let (c, s) = driver.inner.tcp_pair().expect("tcp_pair");
    let c_tcp = TcpStream::from_raw_sock(core.clone(), driver.wrap_sock(c));
    let s_conn = NetConn::new(
      None,
      IoStream::Tcp(TcpStream::from_raw_sock(core, driver.wrap_sock(s))),
      Rc::clone(&pool),
    );
    let (cli_res, srv_res) = join(
      connector.connect("localhost", c_tcp),
      s_conn.upgrade_tls(&slot),
    )
    .await;
    let mut cli_tls = cli_res.expect("client handshake");
    let mut srv_conn = srv_res.expect("server upgrade");
    cli_tls.write_all(b"hi".to_vec()).await.0.expect("write");
    let (rres, rbuf) = srv_conn.io.read(vec![0u8; 2]).await;
    assert_eq!(rres.expect("read after handshake"), 2);
    assert_eq!(&rbuf[..2], b"hi");

    assert!(srv_conn.is_tls());
    assert_eq!(srv_conn.alpn(), Some(b"h2".as_slice()));
    assert!(
      matches!(srv_conn.io, IoStream::Tls(_)),
      "expected IoStream::Tls"
    );
    if let IoStream::Tls(ref tls) = srv_conn.io {
      assert_eq!(tls.is_ktls_offloaded(), ktls_compiled());
    }

    let idle = srv_conn.into_idle_transport().expect("dehydrate ktls");
    assert_eq!(idle.tls.mode(), expected_mode(ktls_compiled()));
    assert!(!idle.tls.has_buffered_read());

    let mut restored = NetConn::from_idle_transport(None, idle);
    assert!(restored.is_tls());
    assert_eq!(restored.alpn(), Some(b"h2".as_slice()));
    assert!(!restored.io.supports_managed_read());
    assert!(
      matches!(restored.io, IoStream::Tls(_)),
      "expected restored IoStream::Tls"
    );
    if let IoStream::Tls(ref restored_tls) = restored.io {
      assert_eq!(restored_tls.is_ktls_offloaded(), ktls_compiled());
    }

    // A second dehydration roundtrip must keep the negotiated ALPN, the kTLS
    // offload stage, and the TLS identity of the stream.
    let idle_again = restored.into_idle_transport().expect("re-dehydrate ktls");
    assert_eq!(idle_again.tls.mode(), expected_mode(ktls_compiled()));
    assert!(!idle_again.tls.has_buffered_read());
    let mut restored = NetConn::from_idle_transport(None, idle_again);
    assert!(restored.is_tls());
    assert_eq!(restored.alpn(), Some(b"h2".as_slice()));
    assert!(!restored.io.supports_managed_read());
    if let IoStream::Tls(ref restored_tls) = restored.io {
      assert_eq!(restored_tls.is_ktls_offloaded(), ktls_compiled());
    }

    let (w_res, r_res) = join(
      cli_tls.write_all(b"ok".to_vec()),
      restored.io.read(vec![0u8; 2]),
    )
    .await;
    w_res.0.expect("write");
    let (cnt, buf) = r_res;
    assert_eq!(cnt.expect("read"), 2);
    assert_eq!(&buf[..2], b"ok");

    if ktls_compiled() {
      // Genuine transport EIO (without close_notify control record) propagates.
      driver.close_notify_pending.set(false);
      driver.next_recv_eio.set(true);
      let (err_res, _) = restored.io.read(vec![0u8; 8]).await;
      assert!(err_res.is_err());

      // EIO paired with a kernel TLS close_notify translates cleanly to EOF Ok(0).
      driver.close_notify_pending.set(true);
      driver.next_recv_eio.set(true);
      let (eof_res, _) = restored.io.read(vec![0u8; 8]).await;
      assert_eq!(eof_res.expect("close_notify translates EIO to Ok(0)"), 0);

      // The consumed close_notify marker lives inside the parked TLS state, so a
      // peer-closed kTLS connection must refuse another idle roundtrip.
      assert!(
        matches!(
          restored.into_idle_transport(),
          Err(hio_conn::Error::IdleWouldBlock)
        ),
        "peer-closed kTLS connection must not park again"
      );
    }
  }));
}

#[test]
fn idle_tls_ktls_unit_variant_preserves_tls_identity_and_eio_close_notify() {
  let (raw, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let driver = KtlsMockDriver::new(Rc::clone(&raw));
  let exec = Executor::with_driver_clock(raw);
  exec.block_on(Box::pin(async move {
    let core = NetCore::new(Rc::clone(&driver));
    let pool = Rc::new(BufPool::new());
    let (_c, s) = driver.inner.tcp_pair().expect("tcp_pair");
    let tcp = TcpStream::from_raw_sock(core, driver.wrap_sock(s));

    let parked = IdleTls::Ktls;
    assert_eq!(parked.mode(), IdleTlsMode::Ktls);
    assert!(!parked.has_buffered_read());
    let mut conn = NetConn::from_idle_transport(
      None,
      IdleTransport {
        io: tcp,
        tls: parked,
        pool,
      },
    );
    assert!(
      conn.is_tls(),
      "IdleTls::Ktls must never downgrade to plain Tcp"
    );
    assert!(!conn.io.supports_managed_read());

    // Genuine transport EIO without close_notify still surfaces an error.
    driver.close_notify_pending.set(false);
    driver.next_recv_eio.set(true);
    let (err_res, _) = conn.io.read(vec![0u8; 8]).await;
    let err = err_res.expect_err("genuine EIO must propagate");
    assert_eq!(err.raw_os_error(), Some(LINUX_EIO));

    // Peer TLS close_notify delivered as EIO maps cleanly to EOF on Linux kTLS
    // and caches peer_closed.
    if cfg!(target_os = "linux") {
      driver.close_notify_pending.set(true);
      driver.next_recv_eio.set(true);
      let (eof_res, _) = conn.io.read(vec![0u8; 8]).await;
      assert_eq!(eof_res.expect("close_notify EIO maps to Ok(0)"), 0);
      driver.next_recv_eio.set(true);
      let (cached_eof, _) = conn.io.read(vec![0u8; 8]).await;
      assert_eq!(cached_eof.expect("cached EOF after close_notify"), 0);
    }

    // Non-closed Ktls stream re-dehydrates back to IdleTls::Ktls.
    let (_c2, s2) = driver.inner.tcp_pair().expect("tcp_pair 2");
    let tcp2 = TcpStream::from_raw_sock(NetCore::new(Rc::clone(&driver)), driver.wrap_sock(s2));
    let idle = IoStream::from_idle(IdleTransport {
      io: tcp2,
      tls: IdleTls::Ktls,
      pool: Rc::new(BufPool::new()),
    })
    .into_idle(Rc::new(BufPool::new()))
    .expect("into_idle on IoStream::Ktls");
    assert_eq!(idle.tls.mode(), IdleTlsMode::Ktls);
    assert!(matches!(idle.tls, IdleTls::Ktls));
  }));
}

#[test]
fn userspace_tls_idle_pool_roundtrip_preserves_alpn_and_payload() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let core = NetCore::new(Rc::clone(&driver));
    let (slot, connector, pool) = build_tls_slot(vec![b"http/1.1".to_vec()], false);
    let (c, s) = driver.tcp_pair().expect("tcp_pair");
    let c_tcp = TcpStream::from_raw_sock(core.clone(), c);
    let s_conn = NetConn::new(
      None,
      IoStream::Tcp(TcpStream::from_raw_sock(core.clone(), s)),
      Rc::clone(&pool),
    );
    let (cli_res, srv_res) = join(
      connector.connect("localhost", c_tcp),
      s_conn.upgrade_tls(&slot),
    )
    .await;
    let mut cli_tls = cli_res.expect("client handshake");
    let srv_conn = srv_res.expect("server upgrade");
    assert_eq!(srv_conn.alpn(), Some(b"http/1.1".as_slice()));

    let idle = srv_conn.into_idle_transport().expect("into_idle");
    assert_eq!(idle.tls.mode(), IdleTlsMode::UserTls);

    let mut idle_pool = IdleConnPool::<MockDriver, SteadySession>::new(core, 8).expect("pool");
    let abort = AbortSource::new();
    let key = idle_pool
      .park_keyed(
        1,
        IdleParkReq {
          io: idle.io,
          tls: idle.tls,
          abort: abort.token(),
          session: SteadySession,
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .expect("park user tls");
    let outcome = idle_pool.resume_event(IdleEvent { key, hup: false });
    assert!(
      matches!(outcome.take, Some(IdleTake::Resumed(_))),
      "expected Resumed"
    );
    if let Some(IdleTake::Resumed(resumed)) = outcome.take {
      let mut restored = NetConn::from_idle_transport(
        None,
        IdleTransport {
          io: resumed.io,
          tls: resumed.tls,
          pool,
        },
      );
      assert!(restored.is_tls());
      assert_eq!(restored.alpn(), Some(b"http/1.1".as_slice()));

      let (w_res, r_res) = join(
        cli_tls.write_all(b"pong".to_vec()),
        restored.io.read(vec![0u8; 4]),
      )
      .await;
      w_res.0.expect("write");
      let (cnt, buf) = r_res;
      assert_eq!(cnt.expect("read"), 4);
      assert_eq!(&buf[..4], b"pong");
    }
  }));
}
