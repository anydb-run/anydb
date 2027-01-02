#![cfg(all(target_os = "windows", feature = "tcp"))]

//! Integration tests of the Windows TCP layer.
//!
//! Each test runs one driver on one thread and drives it with a real waker: the
//! future parks inside `submit_wait`, and the completion harvested from the
//! completion port wakes the very task that is waiting. No test polls in a loop
//! without a matching wait.
//!
//! The suite pins the observable contracts: the extension cache performs each
//! `WSAIoctl` once, an adopted socket reports the skip-completion mode, the
//! managed receive rents exactly the class `FIONREAD` announced and nothing
//! while idle, an accepted handle survives a hand-off to another loop, a
//! cancelled future leaves neither a slot nor an orphan behind, and
//! `TransmitFile` moves a whole file range from a non-zero offset.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real peer threads and a std channel across cores"
)]
#[cfg(feature = "fs")]
use std::{
  env, fs,
  os::windows::io::AsRawHandle,
  path::PathBuf,
  process,
  sync::atomic::{AtomicU64, Ordering},
};
use std::{
  future::{Future, poll_fn},
  io::{self, Read, Write},
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, TcpStream, UdpSocket},
  pin::pin,
  rc::Rc,
  sync::{Arc, mpsc},
  task::{Context, Poll, Wake as TaskWake, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_buf::SizeClass;
use hio_queue::{SpinMutex as Mutex, SpinMutexGuard as MutexGuard};
use hio_trait::{
  Domain, DriverCfg, ErrorKind, IoBuf, IoDriver, IoError, IoResult, NetDriver, NetStdDriver,
  RemoteWake, Shutdown, SockCfg, SockType, TcpDriver,
};
use hio_win::{WinDriver, WinWake, ZeroRecvProbe};

/// Socket handle of the Windows driver.
type Sock = <WinDriver as NetDriver>::Sock;

/// Unbound handle produced by an accept.
type Unbound = <WinDriver as NetDriver>::UnboundSock;

/// Managed buffer pool of the Windows driver.
type BufPool = <WinDriver as NetDriver>::BufPool;

/// Wall-clock bound of one asynchronous step.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Listener backlog used by every test.
const BACKLOG: i32 = 128;

/// Loopback address the IPv4 listeners bind.
const LOOPBACK_V4: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

/// Loopback address the IPv6 listener binds.
const LOOPBACK_V6: SocketAddr = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0));

/// Payload bytes moved over the backpressured socket in the half-close test.
const BIG_LEN: usize = 512 * 1024;

/// Socket buffer size that forces backpressure in the transfer tests.
const TIGHT_BUF: usize = 8 * 1024;

/// Largest chunk one plain receive offers the kernel.
const RECV_CHUNK: usize = 64 * 1024;

/// Payload written by a single send while the send buffer is filled.
const FILL_CHUNK: usize = 32 * 1024;

/// Rounds of a stream call cancelled after its first pending poll.
const CANCEL_ROUND: usize = 32;

/// Bound on the sends used to fill a socket buffer.
const FILL_ITER: usize = 4096;

/// First payload handed to `ConnectEx` in its large-payload edge test.
const CONNECT_LEN: usize = 256 * 1024;

/// Payload streamed through managed receives above the largest pool block.
const STREAM_LEN: usize = 128 * 1024;

/// Segments of the vector tests, above the stack table of the driver.
const SEG_CNT: usize = 24;

/// Segments that stay inside the inline table of the driver.
const INLINE_SEG_CNT: usize = 8;

/// Payload bytes carried by each segment of the vector tests.
const SEG_LEN: usize = 128;

/// Size of the file transferred by the `TransmitFile` test.
#[cfg(feature = "fs")]
const FILE_LEN: usize = 512 * 1024;

/// Offset the `TransmitFile` test starts from.
#[cfg(feature = "fs")]
const FILE_OFF: u64 = 4096;

/// Trailing bytes a past-EOF transfer must still deliver.
#[cfg(feature = "fs")]
const TAIL_LEN: usize = 1024;

/// Range requested past the file tail; the file ends first.
#[cfg(feature = "fs")]
const TAIL_REQ: u64 = 16 * 1024;

/// Offset of the trailing range; only the last [`TAIL_LEN`] bytes remain.
#[cfg(feature = "fs")]
const TAIL_OFF: u64 = (FILE_LEN - TAIL_LEN) as u64;

/// Serializes the tests that rely on a quiet completion port.
///
/// A slot table counts only the operations of its own driver, so the lock is
/// not needed for correctness; it keeps a busy sibling from stretching the
/// bounded waits of the cancellation tests.
static PROCESS_LOCK: Mutex<()> = Mutex::new(());

/// Counter that keeps temporary file names unique.
#[cfg(feature = "fs")]
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Takes the process-wide test lock, ignoring poisoning by a failed sibling.
fn process_guard() -> MutexGuard<'static, ()> {
  PROCESS_LOCK.lock()
}

/// Creates one loop and its wake handle.
fn new_driver() -> (Rc<WinDriver>, WinWake) {
  let (driver, wake) = WinDriver::new(&DriverCfg::new()).expect("create the windows driver");
  (driver, wake)
}

/// Wakes the loop that owns the task instead of spinning.
struct LoopWake {
  /// Handle that interrupts the driver's completion port.
  wake: WinWake,
}

impl LoopWake {
  /// Raises the loop wake handle.
  #[inline]
  fn raise(&self) {
    self.wake.wake().expect("wake the windows loop");
  }
}

impl TaskWake for LoopWake {
  #[inline]
  fn wake(self: Arc<Self>) {
    self.raise();
  }

  #[inline]
  fn wake_by_ref(self: &Arc<Self>) {
    self.raise();
  }
}

/// Polls `future` once with a waker that interrupts `wake`'s loop.
fn poll_once<F: Future>(wake: &WinWake, future: F) -> Poll<F::Output> {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let mut future = pin!(future);
  future.as_mut().poll(&mut cx)
}

/// Runs `future` to completion on the calling thread.
///
/// Every `Pending` turn parks inside [`IoDriver::submit_wait`], whose timeout is
/// the remaining test budget; a completion harvested from the port raises the
/// [`LoopWake`] waker, which ends the sleep and lets the future make progress.
fn block_on<F: Future>(driver: &WinDriver, wake: &WinWake, future: F) -> F::Output {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "a TCP future exceeded the test deadline");
    driver
      .submit_wait(Some(remain))
      .expect("drive the windows loop");
  }
}

/// Drives the loop until every cancelled operation reported back.
fn drain_orphan(driver: &WinDriver) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.orphan_cnt() > 0 {
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(
      !remain.is_zero(),
      "a cancelled operation never reported back"
    );
    driver
      .submit_wait(Some(remain))
      .expect("drive the windows loop");
  }
  assert_eq!(driver.live_slot_cnt(), 0, "every slot must be released");
}

/// Polls two futures side by side on the same driver.
///
/// The send and receive halves of a backpressured transfer have to make
/// progress together; polling them from one task keeps the whole test on a
/// single core without a helper socket thread.
async fn join2<A, B>(first: impl Future<Output = A>, second: impl Future<Output = B>) -> (A, B) {
  let mut first = pin!(first);
  let mut second = pin!(second);
  let mut first_out = None;
  let mut second_out = None;
  poll_fn(|cx| {
    if first_out.is_none()
      && let Poll::Ready(out) = first.as_mut().poll(cx)
    {
      first_out = Some(out);
    }
    if second_out.is_none()
      && let Poll::Ready(out) = second.as_mut().poll(cx)
    {
      second_out = Some(out);
    }
    match (first_out.is_some(), second_out.is_some()) {
      (true, true) => {
        let Some(first) = first_out.take() else {
          unreachable!("the first half was just observed as complete");
        };
        let Some(second) = second_out.take() else {
          unreachable!("the second half was just observed as complete");
        };
        Poll::Ready((first, second))
      }
      _ => Poll::Pending,
    }
  })
  .await
}

/// Blocks rented by `pool`.
fn rented_block_cnt(pool: &BufPool) -> usize {
  pool.live_buf_cnt()
}

/// Opens, binds and listens on `bind`, reporting the address the kernel chose.
fn try_listen(
  driver: &WinDriver,
  domain: Domain,
  bind: SocketAddr,
  cfg: SockCfg,
) -> IoResult<(Sock, SocketAddr)> {
  let unbound = driver.sock_open(domain, SockType::Stream, &cfg)?;
  let sock = driver.sock_adopt(unbound)?;
  driver.tcp_bind(&sock, bind)?;
  driver.tcp_listen(&sock, BACKLOG)?;
  let addr = driver.tcp_local_addr(&sock)?;
  Ok((sock, addr))
}

/// Opens, binds and listens on a loopback socket.
fn listen(driver: &WinDriver, cfg: SockCfg) -> (Sock, SocketAddr) {
  try_listen(driver, Domain::V4, LOOPBACK_V4, cfg).expect("bind the loopback listener")
}

/// Sends every byte of `data`, honouring partial writes.
async fn send_all(driver: &WinDriver, sock: &Sock, data: &[u8]) -> IoResult<usize> {
  let mut sent = 0;
  while sent < data.len() {
    let (res, _buf) = driver.tcp_send(sock, data[sent..].to_vec()).await;
    let n = res?;
    if n == 0 {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::WriteZero,
        "the peer accepted no byte",
      )));
    }
    sent += n;
  }
  Ok(sent)
}

/// Reads until `len` bytes arrived or the peer closed the stream.
async fn read_exact_len(driver: &WinDriver, sock: &Sock, len: usize) -> IoResult<Vec<u8>> {
  let mut out = Vec::with_capacity(len);
  while out.len() < len {
    let chunk = vec![0u8; (len - out.len()).min(RECV_CHUNK)];
    let (res, buf) = driver.tcp_recv(sock, chunk).await;
    let n = res?;
    if n == 0 {
      break;
    }
    out.extend_from_slice(&buf[..n]);
  }
  Ok(out)
}

/// Reads managed blocks until `len` bytes arrived or the peer closed.
async fn read_managed_len(
  driver: &WinDriver,
  sock: &Sock,
  pool: &BufPool,
  len: usize,
) -> IoResult<Vec<u8>> {
  let mut out = Vec::with_capacity(len);
  while out.len() < len {
    let buf = driver.tcp_recv_managed(sock, pool).await?;
    if buf.is_empty() {
      break;
    }
    out.extend_from_slice(buf.as_slice());
  }
  Ok(out)
}

/// Connects a fresh loopback socket to `addr` on the calling loop.
fn connect(driver: &WinDriver, wake: &WinWake, addr: SocketAddr, cfg: SockCfg) -> Sock {
  let domain = if addr.is_ipv6() {
    Domain::V6
  } else {
    Domain::V4
  };
  let client = driver
    .sock_adopt(
      driver
        .sock_open(domain, SockType::Stream, &cfg)
        .expect("open the client"),
    )
    .expect("adopt the client");
  block_on(driver, wake, driver.tcp_connect(&client, addr)).expect("connect the client");
  client
}

/// Accepts one connection on `listener` and adopts the accepted handle.
fn accept(driver: &WinDriver, wake: &WinWake, listener: &Sock) -> Sock {
  let (unbound, _) =
    block_on(driver, wake, driver.tcp_accept_unbound(listener)).expect("accept the client");
  driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket")
}

/// Fills the send buffer of `sock` and reports whether a send finally parked.
///
/// The caller never drains the peer during the fill, so the writer reaches
/// backpressure once the kernel send buffer holds no more room.
fn fill_send_buf(driver: &WinDriver, wake: &WinWake, sock: &Sock) -> bool {
  let chunk = vec![0x5au8; FILL_CHUNK];
  for _ in 0..FILL_ITER {
    match poll_once(wake, driver.tcp_send(sock, chunk.clone())) {
      Poll::Ready((Ok(n), _buf)) => assert!(n > 0, "a partial send must move bytes"),
      Poll::Ready((Err(err), _buf)) => panic!("send failed while filling: {err}"),
      Poll::Pending => return true,
    }
  }
  false
}

#[test]
fn tcp_loopback_echo_and_unbound_handoff() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  assert!(
    listener.skip_iocp_on_success(),
    "an IFS socket must skip the completion record of an inline success"
  );

  let (slot_tx, slot_rx) = mpsc::channel::<Unbound>();
  let (addr_tx, addr_rx) = mpsc::channel::<SocketAddr>();
  let payload = b"cross-thread-handoff".to_vec();

  let client_payload = payload.clone();
  let client = thread::spawn(move || {
    let mut stream = TcpStream::connect(addr).expect("connect the loopback listener");
    stream
      .set_nodelay(true)
      .expect("disable nagle on the client");
    addr_tx
      .send(stream.local_addr().expect("read the client address"))
      .expect("report the client address");
    stream.write_all(&client_payload).expect("send the ping");
    let mut echo = vec![0u8; client_payload.len()];
    stream.read_exact(&mut echo).expect("read the echo");
    assert_eq!(echo, client_payload, "the echo must be byte exact");
  });

  let worker_payload = payload.clone();
  let worker = thread::spawn(move || {
    let (worker_driver, worker_wake) = new_driver();
    let unbound = slot_rx.recv().expect("receive the accepted socket");
    let sock = worker_driver
      .sock_adopt(unbound)
      .expect("adopt the handed-off socket");
    assert!(
      sock.skip_iocp_on_success(),
      "the adopted socket must keep the skip mode"
    );
    assert_eq!(
      worker_driver
        .tcp_local_addr(&sock)
        .expect("read the handoff local address"),
      addr,
      "the adopted socket must keep the listener address"
    );
    let (res, buf) = block_on(
      &worker_driver,
      &worker_wake,
      worker_driver.tcp_recv(&sock, vec![0u8; 64]),
    );
    let n = res.expect("receive the ping");
    assert_eq!(&buf[..n], worker_payload.as_slice());
    let (res, _) = block_on(
      &worker_driver,
      &worker_wake,
      worker_driver.tcp_send(&sock, worker_payload),
    );
    assert_eq!(res.expect("send the echo"), n);
    block_on(&worker_driver, &worker_wake, worker_driver.sock_close(sock))
      .expect("close the adopted socket");
    assert_eq!(worker_driver.live_slot_cnt(), 0, "no slot may leak");
    drop(worker_driver);
    drop(worker_wake);
  });

  let (unbound, peer) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  let client_addr = addr_rx.recv().expect("receive the client address");
  assert_eq!(peer, client_addr, "the accept must report the peer address");
  slot_tx
    .send(unbound)
    .expect("hand the accepted socket over");

  client
    .join()
    .expect("the client thread must finish cleanly");
  worker
    .join()
    .expect("the worker thread must finish cleanly");

  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_ipv6_loopback_and_v6_only() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let listener_cfg = SockCfg::new().with_v6_only(Some(true));
  let (listener, addr) = match try_listen(&driver, Domain::V6, LOOPBACK_V6, listener_cfg) {
    Ok(bound) => bound,
    // A host with IPv6 disabled cannot reach its own v6 loopback.
    Err(err) if matches!(err.kind(), ErrorKind::AddrNotAvailable | ErrorKind::Other) => {
      return;
    }
    Err(err) => panic!("bind the IPv6 loopback listener: {err}"),
  };
  assert!(
    addr.is_ipv6(),
    "an IPv6 listener must report an IPv6 address"
  );

  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);
  let client_addr = driver
    .tcp_local_addr(&client)
    .expect("read the client local address");
  assert!(
    client_addr.is_ipv6(),
    "the client must stay on the IPv6 family"
  );
  assert_eq!(
    driver
      .tcp_local_addr(&server)
      .expect("read the accepted local address"),
    addr,
    "the accepted socket must keep the listener address"
  );
  assert_eq!(
    driver
      .tcp_peer_addr(&server)
      .expect("read the accepted peer address"),
    client_addr,
    "the accepted socket must report the client address"
  );
  assert_eq!(
    driver
      .tcp_peer_addr(&client)
      .expect("read the client peer address"),
    addr,
    "the client must report the v6 listener address"
  );

  // The echo crosses the v6 loopback in both directions, byte exact.
  let ping = b"ipv6-loopback-ping".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, ping.clone()));
  assert_eq!(res.expect("send over the IPv6 loopback"), ping.len());
  let got = block_on(&driver, &wake, read_exact_len(&driver, &server, ping.len()))
    .expect("read over the IPv6 loopback");
  assert_eq!(got, ping, "the IPv6 echo must be byte exact");
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&server, got));
  assert_eq!(res.expect("echo over the IPv6 loopback"), ping.len());
  let back = block_on(&driver, &wake, read_exact_len(&driver, &client, ping.len()))
    .expect("read the IPv6 echo");
  assert_eq!(back, ping, "the IPv6 echo must return intact");

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the IPv6 server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the IPv6 client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the IPv6 listener");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_ext_query_cached_once() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let before = driver.wsa_ext_query_cnt();

  let first = TcpStream::connect(addr).expect("connect the first client");
  let server = accept(&driver, &wake, &listener);
  let after_accept = driver.wsa_ext_query_cnt();
  assert_eq!(
    after_accept,
    before + 2,
    "the first accept must resolve both accept entry points once"
  );

  let second = TcpStream::connect(addr).expect("connect the second client");
  let server2 = accept(&driver, &wake, &listener);
  assert_eq!(
    driver.wsa_ext_query_cnt(),
    after_accept,
    "a repeated accept must perform no ioctl"
  );

  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the client"),
    )
    .expect("adopt the client");
  block_on(&driver, &wake, driver.tcp_connect(&client, addr)).expect("connect through ConnectEx");
  let after_connect = driver.wsa_ext_query_cnt();
  assert_eq!(
    after_connect,
    after_accept + 1,
    "the first connect must resolve ConnectEx once"
  );

  let client2 = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the second client"),
    )
    .expect("adopt the second client");
  block_on(&driver, &wake, driver.tcp_connect(&client2, addr)).expect("connect the second client");
  assert_eq!(
    driver.wsa_ext_query_cnt(),
    after_connect,
    "a repeated connect must perform no ioctl"
  );

  drop(first);
  drop(second);
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the first server");
  block_on(&driver, &wake, driver.sock_close(server2)).expect("close the second server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(client2)).expect("close the second client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_recv_managed_tier_and_idle() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let pool = driver
    .buf_pool_new(16, 65_536)
    .expect("create the managed pool");
  assert_eq!(
    rented_block_cnt(&pool),
    0,
    "an idle connection must rent no block"
  );

  let tier_li = [
    (512usize, SizeClass::K1),
    (3 * 1024, SizeClass::K4),
    (12 * 1024, SizeClass::K16),
    (24 * 1024, SizeClass::K64),
  ];
  for (size, class) in tier_li {
    let client = connect(&driver, &wake, addr, SockCfg::new());
    let payload: Vec<u8> = (0..size).map(|idx| (idx % 251) as u8).collect();
    let sent = block_on(&driver, &wake, send_all(&driver, &client, &payload))
      .expect("send the tier payload");
    assert_eq!(sent, size);

    let server = accept(&driver, &wake, &listener);
    assert_eq!(
      rented_block_cnt(&pool),
      0,
      "the pool must stay empty until the receive runs"
    );
    let buf = block_on(&driver, &wake, driver.tcp_recv_managed(&server, &pool))
      .expect("receive one managed block");
    assert_eq!(
      buf.class(),
      class,
      "a {size}-byte announcement must rent {class:?}, not {:?}",
      buf.class()
    );
    assert_eq!(buf.cap(), class.block_size(), "the block size must match");
    assert_eq!(buf.buf_len(), size, "the whole payload must be visible");
    assert_eq!(buf.as_init(), payload.as_slice());
    drop(buf);
    assert_eq!(
      rented_block_cnt(&pool),
      0,
      "returning the block must empty the pool"
    );

    block_on(&driver, &wake, driver.sock_close(server)).expect("close the tier server");
    block_on(&driver, &wake, driver.sock_close(client)).expect("close the tier client");
  }

  // A stream above the largest block reassembles from several managed chunks.
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);
  let stream: Vec<u8> = (0..STREAM_LEN).map(|idx| (idx % 251) as u8).collect();
  let (sent, received) = block_on(
    &driver,
    &wake,
    join2(
      send_all(&driver, &client, &stream),
      read_managed_len(&driver, &server, &pool, STREAM_LEN),
    ),
  );
  assert_eq!(sent.expect("stream the payload"), STREAM_LEN);
  assert_eq!(
    received.expect("read the managed stream"),
    stream,
    "the managed blocks must reassemble the whole stream"
  );
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the stream server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the stream client");

  // A silent peer parks the managed receive without renting a block; dropping
  // the future releases the zero-byte probe's slot.
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);
  assert!(
    poll_once(&wake, driver.tcp_recv_managed(&server, &pool)).is_pending(),
    "an idle peer must park the managed receive"
  );
  assert_eq!(
    rented_block_cnt(&pool),
    0,
    "a parked managed receive must rent no block"
  );
  drain_orphan(&driver);

  // A half-close surfaces as a zero-length block and releases its rental.
  block_on(
    &driver,
    &wake,
    driver.tcp_shutdown(&client, Shutdown::Write),
  )
  .expect("half-close the managed client");
  let eof = block_on(&driver, &wake, driver.tcp_recv_managed(&server, &pool))
    .expect("read the end of the managed stream");
  assert_eq!(
    eof.buf_len(),
    0,
    "a write half-close must surface as an empty block"
  );
  drop(eof);
  assert_eq!(rented_block_cnt(&pool), 0, "the EOF block must return");

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the managed server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the managed client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(pool);
  drop(driver);
  drop(wake);
}

#[path = "tcp/ext.rs"]
mod ext;
#[path = "tcp/mid.rs"]
mod mid;
