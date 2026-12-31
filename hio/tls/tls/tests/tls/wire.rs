#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
pub(super) use std::sync::Arc;
pub(super) use std::{
  cell::RefCell,
  future::Future,
  io,
  mem::size_of,
  net::SocketAddr,
  pin::{Pin, pin},
  ptr,
  rc::Rc,
  task::{Context, Poll, Waker},
};

pub(super) use hio_buf::{BufPool, ReadRentExt, SizeClass, WriteRentExt};
pub(super) use hio_exec::Executor;
pub(super) use hio_mock::MockDriver;
pub(super) use hio_net::{NetCore, Unbound};
pub(super) use hio_tcp::TcpStream;
pub(super) use hio_tls::{
  SecretExtract, SniResolve, TlsAcceptor, TlsConnector, TlsError as HioTlsTlsError, TlsStream,
};
pub(super) use hio_trait::{
  AsDriverSock, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncReadable, AsyncWriteRent,
  AsyncWriteRentVec, Domain, DriverCfg, IoError, IoResult, NetDriver, SockCfg, SockType, TcpDriver,
};
pub(super) use rustls::{
  ClientConfig, RootCertStore, ServerConfig,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};
pub(super) use rustls_graviola_quic::default_provider;

pub(super) use crate::{CLASS_LI, IDLE_MAX, USER_TLS_SIZE};

/// Listener backlog of every mock listener.
pub(super) const BACKLOG: i32 = 128;

/// Loop steps one driven future may spend before the test fails.
pub(super) const STEP_MAX: usize = 8_000_000;

/// Bytes one full-duplex direction moves.
pub(super) const BULK_LEN: usize = 1024 * 1024;

/// Bytes per record in the full-duplex transfer.
pub(super) const CHUNK_LEN: usize = 8 * 1024;

/// Plaintext one `write` call batches at most: four records capped so their
/// sealed ciphertext fills one 64 KiB block exactly.
pub(super) const WRITE_BATCH_MAX: usize = 4 * (16 * 1024 - (5 + 8 + 16));

/// Payload sizes one batched write must carry.
pub(super) const BATCH_LEN_LI: [usize; 4] = [32 * 1024, 48 * 1024, 64 * 1024, 128 * 1024];

/// Empty leading entries used to push a vector past the stack table.
pub(super) const EMPTY_LEAD_CNT: usize = 16;

/// Server name the self-signed certificate carries.
pub(super) const SERVER_NAME: &str = "localhost";

/// One TLS stream over the mock TCP transport.
pub(super) type MockTls = TlsStream<TcpStream<MockDriver>>;

/// Fresh pool for a test that does not inspect its block counts.
pub(super) fn test_pool() -> Rc<BufPool> {
  Rc::new(BufPool::new())
}

/// Builds one client and one server configuration trusting a fresh
/// self-signed certificate.
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
pub(super) fn pair_cfg() -> (Arc<ClientConfig>, Arc<ServerConfig>) {
  pair_cfg_with(true)
}

/// Builds a pair whose configurations include traffic-secret extraction only
/// when `extract` is set.
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for the crypto provider"
)]
pub(super) fn base_cfg(extract: bool) -> (ClientConfig, ServerConfig) {
  let cert_der = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
  let mut root_store = RootCertStore::empty();
  root_store.add(cert_der.clone()).expect("trust anchor");
  let mut client = ClientConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_root_certificates(root_store)
    .with_no_client_auth();
  let mut server = ServerConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_no_client_auth()
    .with_single_cert(vec![cert_der], key)
    .expect("server configuration");
  if extract {
    client.enable_secret_extraction();
    server.enable_secret_extraction();
  }
  (client, server)
}

/// Wraps a fresh pair in shared handles.
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
pub(super) fn pair_cfg_with(extract: bool) -> (Arc<ClientConfig>, Arc<ServerConfig>) {
  let (client, server) = base_cfg(extract);
  (Arc::new(client), Arc::new(server))
}

/// Builds a pair that offers the given application protocols.
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
pub(super) fn pair_cfg_alpn(
  client_proto: &[&[u8]],
  server_proto: &[&[u8]],
) -> (Arc<ClientConfig>, Arc<ServerConfig>) {
  let (mut client, mut server) = base_cfg(true);
  client.alpn_protocols = client_proto.iter().map(|proto| proto.to_vec()).collect();
  server.alpn_protocols = server_proto.iter().map(|proto| proto.to_vec()).collect();
  (Arc::new(client), Arc::new(server))
}

/// Wildcard loopback address of the mock fabric.
pub(super) fn any_addr() -> SocketAddr {
  "127.0.0.1:0".parse().expect("wildcard address")
}

/// Opens and adopts one listening mock socket.
pub(super) fn open_listener(driver: &Rc<MockDriver>) -> (hio_mock::MockSock, SocketAddr) {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open listener handle");
  let listener = driver.sock_adopt(unbound).expect("adopt listener");
  driver
    .tcp_bind(&listener, any_addr())
    .expect("bind listener");
  driver.tcp_listen(&listener, BACKLOG).expect("listen");
  let addr = driver.tcp_local_addr(&listener).expect("listener address");
  (listener, addr)
}

/// Creates one connected client/server pair over the mock fabric.
pub(super) fn open_pair(driver: &Rc<MockDriver>) -> (TcpStream<MockDriver>, TcpStream<MockDriver>) {
  let (listener, addr) = open_listener(driver);
  let core = NetCore::new(Rc::clone(driver));
  let client = block_on(driver, TcpStream::connect(core.clone(), addr)).expect("connect client");
  let (raw, _peer) =
    block_on(driver, driver.tcp_accept_unbound(&listener)).expect("accept connection");
  let unbound = Unbound::from_raw(raw);
  let server = TcpStream::from_unbound(core, unbound).expect("adopt accepted handle");
  (client, server)
}

/// Drives one future to completion between loop steps.
pub(super) fn block_on<F: Future>(driver: &MockDriver, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..STEP_MAX {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    let _ = driver.tick();
  }
  panic!("mock TLS operation did not finish");
}

/// Polls one future once and reports the outcome.
pub(super) fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  let mut cx = Context::from_waker(Waker::noop());
  fut.poll(&mut cx)
}

/// Polls both handshakes side by side on the same loop.
pub(super) fn block_on2<A, B>(driver: &MockDriver, first: A, second: B) -> (A::Output, B::Output)
where
  A: Future,
  B: Future,
{
  let mut first = pin!(first);
  let mut second = pin!(second);
  let mut first_out = None;
  let mut second_out = None;
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..STEP_MAX {
    if first_out.is_none()
      && let Poll::Ready(out) = first.as_mut().poll(&mut cx)
    {
      first_out = Some(out);
    }
    if second_out.is_none()
      && let Poll::Ready(out) = second.as_mut().poll(&mut cx)
    {
      second_out = Some(out);
    }
    if let (Some(_), Some(_)) = (&first_out, &second_out) {
      return (
        first_out.take().expect("first handshake completed"),
        second_out.take().expect("second handshake completed"),
      );
    }
    let _ = driver.tick();
  }
  panic!("mock TLS handshake did not finish");
}

/// Runs both handshakes of one mock pair and returns the TLS streams.
#[expect(
  clippy::type_complexity,
  reason = "the two streams are the pair the mock handshake hands back"
)]
pub(super) fn handshake(
  driver: &MockDriver,
  connector: &TlsConnector,
  acceptor: &TlsAcceptor,
  client: TcpStream<MockDriver>,
  server: TcpStream<MockDriver>,
) -> (
  TlsStream<TcpStream<MockDriver>>,
  TlsStream<TcpStream<MockDriver>>,
) {
  let (client, server) = block_on2(
    driver,
    connector.connect(SERVER_NAME, client),
    acceptor.accept(server),
  );
  (
    client.expect("client handshake"),
    server.expect("server handshake"),
  )
}

/// Sends `data` in records of at most one chunk.
pub(super) async fn send<S: AsyncWriteRent>(stream: &mut S, data: &[u8]) -> IoResult<()> {
  let mut off = 0;
  while off < data.len() {
    let end = (off + CHUNK_LEN).min(data.len());
    let mut buf = data[off..end].to_vec();
    while !buf.is_empty() {
      let (res, back) = stream.write(buf).await;
      let cnt = res?;
      buf = back;
      if cnt == 0 {
        return Err(io::ErrorKind::WriteZero.into());
      }
      buf.drain(..cnt);
      off += cnt;
    }
  }
  Ok(())
}

/// Reads exactly `dst.len()` bytes.
pub(super) async fn recv<S: AsyncReadRent>(stream: &mut S, dst: &mut [u8]) -> IoResult<()> {
  let mut off = 0;
  while off < dst.len() {
    let mut buf = vec![0u8; dst.len() - off];
    let (res, back) = stream.read(buf).await;
    let cnt = res?;
    buf = back;
    if cnt == 0 {
      return Err(io::ErrorKind::UnexpectedEof.into());
    }
    dst[off..off + cnt].copy_from_slice(&buf[..cnt]);
    off += cnt;
  }
  Ok(())
}

/// Sends `data` with one `write` call and drains any remainder afterwards.
pub(super) async fn write_batched<S: AsyncWriteRent>(
  stream: &mut S,
  data: &[u8],
) -> IoResult<usize> {
  let (res, back) = stream.write(data.to_vec()).await;
  let cnt = res?;
  drop(back);
  if cnt < data.len() {
    let (res, back) = stream.write_all(data[cnt..].to_vec()).await;
    res?;
    drop(back);
  }
  Ok(cnt)
}

/// Reads exactly `dst.len()` bytes into `dst`.
pub(super) async fn read_filled<S: AsyncReadRent>(stream: &mut S, dst: &mut [u8]) -> IoResult<()> {
  let (res, back) = stream.read_exact(dst.to_vec()).await;
  res?;
  dst.copy_from_slice(&back[..dst.len()]);
  Ok(())
}

/// Sends one payload through a single `write` and verifies it end to end.
pub(super) fn assert_batched_write<W: AsyncWriteRent, R: AsyncReadRent>(
  driver: &MockDriver,
  wr: &mut W,
  rd: &mut R,
  pool: &BufPool,
  len: usize,
) {
  let data = payload(len, 0x5d);
  let cnt = block_on(driver, write_batched(wr, &data)).expect("batched write");
  assert_eq!(
    cnt,
    len.min(WRITE_BATCH_MAX),
    "one write must batch up to {WRITE_BATCH_MAX} bytes"
  );
  let mut got = vec![0u8; data.len()];
  block_on(driver, read_filled(rd, &mut got)).expect("exact read");
  assert_eq!(got, data, "the peer must observe every byte in order");
  for class in CLASS_LI {
    assert_eq!(pool.live_block_cnt(class), 0, "no idle block may remain");
  }
}

/// Payload byte at `idx`, distinct per direction.
pub(super) fn byte_of(idx: usize, seed: u8) -> u8 {
  (idx as u8).wrapping_mul(31).wrapping_add(seed)
}

/// Builds `len` bytes of deterministic payload.
pub(super) fn payload(len: usize, seed: u8) -> Vec<u8> {
  (0..len).map(|idx| byte_of(idx, seed)).collect()
}

#[test]
fn a_round_trip_carries_data_and_closes_cleanly() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
  let (client, server) = open_pair(&driver);
  let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  assert!(!client.is_ktls_offloaded());
  assert_eq!(client.user_tls_size(), USER_TLS_SIZE);

  let request = b"GET / HTTP/1.1\r\n\r\n";
  block_on(&driver, send(&mut client, request)).expect("send request");
  let mut got = vec![0u8; request.len()];
  block_on(&driver, recv(&mut server, &mut got)).expect("receive request");
  assert_eq!(got, request);

  let reply = b"HTTP/1.1 200 OK\r\n\r\n";
  block_on(&driver, send(&mut server, reply)).expect("send reply");
  let mut got = vec![0u8; reply.len()];
  block_on(&driver, recv(&mut client, &mut got)).expect("receive reply");
  assert_eq!(got, reply);

  // Each side announces end of input; the peer reports it as a clean end.
  block_on(&driver, client.shutdown()).expect("client shutdown");
  let (res, eof) = block_on(&driver, server.read(vec![0u8; 8]));
  assert_eq!(res.expect("read after close"), 0, "close_notify ends input");
  let (res, _back) = block_on(&driver, server.read(eof));
  assert_eq!(res.expect("second read after close"), 0);

  block_on(&driver, server.shutdown()).expect("server shutdown");
  drop((client, server));

  // Every record window went back to the pool.
  for class in CLASS_LI {
    assert_eq!(pool.live_block_cnt(class), 0, "no idle block may remain");
  }
}

#[test]
fn idle_connection_fits_the_memory_budget() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  let budget = size_of::<TlsStream<TcpStream<MockDriver>>>() + client.user_tls_size();
  assert!(
    budget < IDLE_MAX,
    "one idle TLS stream occupies {budget} bytes"
  );
  assert_eq!(server.user_tls_size(), USER_TLS_SIZE);
}

#[test]
fn a_cancelled_read_breaks_the_stream_instead_of_losing_bytes() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  block_on(&driver, send(&mut client, &payload(100, 0x44))).expect("send payload");
  {
    // The transfer is still in flight when the future is dropped.
    let mut fut = pin!(server.read(vec![0u8; 16]));
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the read is in flight"
    );
  }
  let (res, _buf) = block_on(&driver, server.read(vec![0u8; 16]));
  assert_eq!(
    res
      .expect_err("a cancelled read desynchronises the stream")
      .kind(),
    io::ErrorKind::ConnectionAborted
  );
}

#[test]
fn readable_fails_fast_on_a_poisoned_stream() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  block_on(&driver, send(&mut client, &payload(64, 0x55))).expect("send payload");
  {
    // Dropping the parked read desynchronises the record stream.
    let mut fut = pin!(server.read(vec![0u8; 16]));
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the read is in flight"
    );
  }

  let err = block_on(&driver, server.readable())
    .expect_err("a poisoned stream must not park on the transport");
  assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted);
}

#[test]
fn a_scattered_read_never_overruns_its_entry() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  let body = payload(4096, 0x33);
  block_on(&driver, send(&mut client, &body)).expect("send payload");
  // The vector holds 200 bytes while one record carries 4096; the read must
  // stop at the vector and leave the rest for the next call.
  let (res, entry_li) = block_on(&driver, server.read_vec([vec![0u8; 100], vec![0u8; 100]]));
  let cnt = res.expect("scattered read");
  assert_eq!(cnt, 200, "the count may not exceed the entries");
  assert_eq!(entry_li[0], body[..100]);
  assert_eq!(entry_li[1], body[100..200]);

  let mut rest = vec![0u8; body.len() - 200];
  block_on(&driver, recv(&mut server, &mut rest)).expect("receive the remainder");
  assert_eq!(rest, body[200..], "no byte may be skipped");
}

#[test]
fn shutdown_sends_close_notify_after_peer_close() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  let body = payload(64, 0x6d);
  block_on(&driver, send(&mut client, &body)).expect("send payload");
  block_on(&driver, client.shutdown()).expect("client shutdown");

  // A one-byte read parks the rest of the record and leaves the peer close
  // notification inside the ciphertext window.
  let (res, back) = block_on(&driver, server.read(vec![0u8; 1]));
  assert_eq!(res.expect("partial read"), 1);
  assert_eq!(back[0], body[0]);

  // The pending notification must not stop our own from being sent.
  block_on(&driver, server.shutdown()).expect("server shutdown");
  let (res, _buf) = block_on(&driver, client.read(vec![0u8; 8]));
  assert_eq!(res.expect("client reads the close notification"), 0);
}

#[test]
fn an_unexpected_eof_releases_the_ciphertext_window() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
  let (client, server) = open_pair(&driver);
  let (client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  // Dropping the transport without a close notification truncates the stream.
  drop(client);
  let (res, _buf) = block_on(&driver, server.read(vec![0u8; 8]));
  assert_eq!(
    res.expect_err("truncation is an error").kind(),
    io::ErrorKind::UnexpectedEof
  );
  assert_eq!(
    pool.live_block_cnt(SizeClass::K4),
    0,
    "the ciphertext window returned to the pool"
  );
}

#[test]
fn a_vector_beyond_the_stack_table_carries_every_entry() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  let body = payload(100, 0x3e);
  let mut write_li: Vec<Vec<u8>> = (0..EMPTY_LEAD_CNT).map(|_| Vec::new()).collect();
  write_li.push(body[..10].to_vec());
  write_li.push(body[10..30].to_vec());
  write_li.push(body[30..60].to_vec());
  write_li.push(body[60..].to_vec());
  let (res, _back) = block_on(&driver, client.write_vec(write_li));
  assert_eq!(res.expect("scattered write"), body.len());

  let mut read_li: Vec<Vec<u8>> = (0..EMPTY_LEAD_CNT).map(|_| Vec::new()).collect();
  read_li.extend([vec![0u8; 10], vec![0u8; 20], vec![0u8; 30], vec![0u8; 40]]);
  let (res, read_li) = block_on(&driver, server.read_vec(read_li));
  assert_eq!(res.expect("scattered read"), body.len());
  let got: Vec<u8> = read_li.iter().flatten().copied().collect();
  assert_eq!(got, body);
}

#[test]
fn offload_is_skipped_without_secret_extraction() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg_with(false);
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  assert!(!client.is_ktls_offloaded());
  assert_eq!(client.user_tls_size(), USER_TLS_SIZE);
  assert_eq!(server.user_tls_size(), USER_TLS_SIZE);
}

#[test]
fn offload_is_skipped_without_a_kernel_fd() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  // The mock fabric exposes no kernel descriptor, so extraction alone cannot
  // move record protection out of userspace.
  assert!(!client.is_ktls_offloaded());
  assert_eq!(client.user_tls_size(), USER_TLS_SIZE);
  assert_eq!(server.user_tls_size(), USER_TLS_SIZE);
}

#[test]
fn a_tls_stream_forwards_the_driver_handle() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, _server) = handshake(&driver, &connector, &acceptor, client, server);

  assert!(Rc::ptr_eq(client.driver(), client.get_ref().driver()));
  assert!(ptr::eq(
    client.driver_sock(),
    client.get_ref().driver_sock()
  ));
}

#[test]
fn a_small_buffer_receives_a_large_record_in_order() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

  let body = payload(3000, 0x5a);
  block_on(&driver, send(&mut client, &body)).expect("send payload");
  let mut got = vec![0u8; body.len()];
  for slot in got.chunks_mut(1000) {
    let (res, back) = block_on(&driver, server.read(vec![0u8; slot.len()]));
    let cnt = res.expect("partial read");
    assert_eq!(cnt, slot.len(), "a partial read fills the caller buffer");
    slot.copy_from_slice(&back[..cnt]);
  }
  assert_eq!(got, body, "parked bytes keep their order");
}

#[test]
fn full_duplex_transfer_moves_a_megabyte_each_way() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  let up = payload(BULK_LEN, 0x11);
  let down = payload(BULK_LEN, 0x77);

  let client_task = exec.spawn({
    let mut stream = client;
    let up = up.clone();
    let down = down.clone();
    async move {
      let mut got = vec![0u8; down.len()];
      for (chunk_idx, chunk) in up.chunks(CHUNK_LEN).enumerate() {
        send(&mut stream, chunk).await?;
        let off = chunk_idx * CHUNK_LEN;
        let end = (off + chunk.len()).min(down.len());
        recv(&mut stream, &mut got[off..end]).await?;
      }
      stream.shutdown().await?;
      Ok::<_, IoError>(got)
    }
  });
  let server_task = exec.spawn({
    let mut stream = server;
    let up = up.clone();
    let down = down.clone();
    async move {
      let mut got = vec![0u8; up.len()];
      for (chunk_idx, chunk) in down.chunks(CHUNK_LEN).enumerate() {
        send(&mut stream, chunk).await?;
        let off = chunk_idx * CHUNK_LEN;
        let end = (off + chunk.len()).min(up.len());
        recv(&mut stream, &mut got[off..end]).await?;
      }
      stream.shutdown().await?;
      Ok::<_, IoError>(got)
    }
  });

  let (client_got, server_got) = exec
    .block_on(async {
      let client_got = client_task.await.expect("client task")?;
      let server_got = server_task.await.expect("server task")?;
      Ok::<_, IoError>((client_got, server_got))
    })
    .expect("full-duplex transfer");

  assert_eq!(client_got, down);
  assert_eq!(server_got, up);
  for class in CLASS_LI {
    assert_eq!(pool.live_block_cnt(class), 0, "no idle block may remain");
  }
}

mod part2;
