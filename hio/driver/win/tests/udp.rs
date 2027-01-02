#![cfg(all(target_os = "windows", feature = "udp"))]

//! Integration tests of the Windows UDP layer.
//!
//! Each test runs one driver on one thread and drives it with a real waker: a
//! future parks inside `submit_wait`, and the completion harvested from the
//! completion port wakes the very task that is waiting. The non-blocking paths
//! are exercised on the same sockets, including both batch addressing modes.
//!
//! The suite pins the observable contracts: an empty socket reports `None`
//! rather than a hard error, a zero-byte datagram is a datagram, a coalesced
//! send delivers exactly its segments, the `SIO_UDP_CONNRESET` setting keeps an
//! ICMP port-unreachable from aborting a healthy socket, and a cancelled
//! receive leaves neither a slot nor an orphan behind.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
use std::{
  future::Future,
  io,
  mem::take,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
  pin::{Pin, pin},
  rc::Rc,
  sync::Arc,
  task::{Context, Poll, Wake as TaskWake, Waker},
  time::{Duration, Instant},
};

use hio_buf::IoPair;
use hio_queue::{SpinMutex as Mutex, SpinMutexGuard as MutexGuard};
use hio_trait::{
  Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoResult, IoSliceMutRaw, IoSliceRaw,
  NetDriver, NetExtDriver, RemoteWake, SetLen, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver,
  UdpPktMeta,
};
use hio_win::{WinDriver, WinWake};

/// Socket handle of the Windows driver.
type Sock = <WinDriver as NetDriver>::Sock;

/// Wall-clock bound of one asynchronous step.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Loopback address the IPv4 sockets bind.
const LOOPBACK_V4: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

/// Loopback address the IPv6 sockets bind.
const LOOPBACK_V6: SocketAddr = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0));

/// Largest datagram a test slot offers the kernel.
const RECV_CAP: usize = 65_536;

/// Slots one test batch holds.
const SLOT_CNT: usize = 8;

/// Metadata value used to fill unused batch slots.
const EMPTY_META: UdpPktMeta = UdpPktMeta {
  addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};

/// Segment size every coalesced send of the tests uses.
const SEG_SIZE: u16 = 1200;

/// Segments carried by one coalesced send of the tests.
const SEG_CNT: usize = 4;

/// Rounds of a datagram send cancelled after its first pending poll.
const CANCEL_ROUND: usize = 32;

/// Payload bytes of the last, short segment of a coalesced send.
const TAIL_LEN: usize = 300;

/// Address family value of the ECN code point that fits in a traffic class.
const ECN_MASK: u8 = 0x03;

/// Serializes the tests that rely on a quiet completion port.
static PROCESS_LOCK: Mutex<()> = Mutex::new(());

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

impl TaskWake for LoopWake {
  #[inline]
  fn wake(self: Arc<Self>) {
    self.wake.wake().expect("wake the windows loop");
  }

  #[inline]
  fn wake_by_ref(self: &Arc<Self>) {
    self.wake.wake().expect("wake the windows loop");
  }
}

/// Polls `future` once with a waker that interrupts `wake`'s loop.
fn poll_once<F: Future>(wake: &WinWake, future: F) -> Poll<F::Output> {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let mut future = pin!(future);
  future.as_mut().poll(&mut cx)
}

/// Polls an already pinned future once with the loop waker.
fn poll_step<F: Future>(wake: &WinWake, mut future: Pin<&mut F>) -> Poll<F::Output> {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  future.as_mut().poll(&mut Context::from_waker(&waker))
}

/// Runs `future` to completion on the calling thread.
///
/// Every `Pending` turn parks inside [`IoDriver::submit_wait`], whose timeout is
/// the remaining test budget; a completion harvested from the port raises the
/// [`LoopWake`] waker, which ends the sleep and lets the future make progress.
fn block_on<F: Future>(driver: &WinDriver, wake: &WinWake, future: F) -> F::Output {
  let mut future = pin!(future);
  drive(driver, wake, future.as_mut())
}

/// Drives an already started future to completion on the calling thread.
fn drive<F: Future>(driver: &WinDriver, wake: &WinWake, mut future: Pin<&mut F>) -> F::Output {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "a UDP future exceeded the test deadline");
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

/// Lets the loop serve one millisecond, which also advances a bounded retry.
fn wait_slice(driver: &WinDriver) {
  driver
    .submit_wait(Some(Duration::from_millis(1)))
    .expect("drive the windows loop");
}

/// Opens, binds and reports one datagram socket of `domain`.
fn try_bound(
  driver: &WinDriver,
  domain: Domain,
  bind: SocketAddr,
  cfg: SockCfg,
) -> IoResult<(Sock, SocketAddr)> {
  let unbound = driver.sock_open(domain, SockType::Dgram, &cfg)?;
  let sock = driver.sock_adopt(unbound)?;
  driver.udp_bind(&sock, bind)?;
  let addr = driver.udp_local_addr(&sock)?;
  Ok((sock, addr))
}

/// Binds one IPv4 datagram socket to an ephemeral loopback port.
fn bound_v4(driver: &WinDriver) -> (Sock, SocketAddr) {
  try_bound(driver, Domain::V4, LOOPBACK_V4, SockCfg::new()).expect("bind the IPv4 socket")
}

/// Binds one IPv6 datagram socket, or reports that loopback is unavailable.
fn bound_v6(driver: &WinDriver) -> Option<(Sock, SocketAddr)> {
  let cfg = SockCfg::new().with_v6_only(Some(true));
  match try_bound(driver, Domain::V6, LOOPBACK_V6, cfg) {
    Ok(pair) => Some(pair),
    Err(err) => {
      eprintln!("skipping IPv6 case: {err}");
      None
    }
  }
}

/// Sends one datagram and reports the accepted byte count.
fn send_one(
  driver: &WinDriver,
  wake: &WinWake,
  sock: &Sock,
  data: &[u8],
  addr: SocketAddr,
) -> usize {
  let (res, _buf) = block_on(driver, wake, driver.udp_send_to(sock, data.to_vec(), addr));
  res.expect("send failed")
}

/// Receives one datagram and reports its payload and source address.
fn recv_one(driver: &WinDriver, wake: &WinWake, sock: &Sock) -> (Vec<u8>, SocketAddr) {
  let (res, buf) = block_on(
    driver,
    wake,
    driver.udp_recv_from(sock, vec![0u8; RECV_CAP]),
  );
  let (len, addr) = res.expect("receive failed");
  (buf[..len].to_vec(), addr)
}

/// Receives datagrams until at least `want` payload bytes arrived.
fn recv_until(driver: &WinDriver, wake: &WinWake, sock: &Sock, want: usize) -> Vec<Vec<u8>> {
  let mut out = Vec::new();
  let mut total = 0usize;
  while total < want {
    let (data, _) = recv_one(driver, wake, sock);
    total += data.len();
    out.push(data);
  }
  out
}

/// Retries one non-blocking receive until a datagram arrives.
fn try_recv_until(driver: &WinDriver, sock: &Sock, want: usize) -> Vec<(Vec<u8>, SocketAddr)> {
  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut out = Vec::new();
  let mut buf = vec![0u8; RECV_CAP];
  while out.len() < want {
    match driver.try_recv_from(sock, &mut buf) {
      Some(Ok((len, addr))) => out.push((buf[..len].to_vec(), addr)),
      Some(Err(err)) => panic!("a fast receive failed: {err}"),
      None => {
        assert!(Instant::now() < deadline, "datagrams never arrived");
        wait_slice(driver);
      }
    }
  }
  out
}

/// Retries one non-blocking batch send until every datagram is accepted.
fn try_send_batch_all(
  driver: &WinDriver,
  sock: &Sock,
  pkt_li: &[&[u8]],
  addr_li: &[SocketAddr],
) -> usize {
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    match driver.try_send_batch(sock, pkt_li, addr_li) {
      Some(Ok(cnt)) => return cnt,
      Some(Err(err)) => panic!("a fast batch send failed: {err}"),
      None => {
        assert!(Instant::now() < deadline, "the send buffer never drained");
        wait_slice(driver);
      }
    }
  }
}

/// Issues one non-blocking batch receive over `slot_li`.
fn try_recv_batch_once(
  driver: &WinDriver,
  sock: &Sock,
  slot_li: &mut [Vec<u8>],
  meta_li: &mut [UdpPktMeta],
) -> Option<IoResult<usize>> {
  let mut ref_li: Vec<&mut [u8]> = slot_li.iter_mut().map(Vec::as_mut_slice).collect();
  driver.try_recv_batch(sock, &mut ref_li, meta_li)
}

/// Receives `want` datagrams through the asynchronous batch path.
fn recv_batch(
  driver: &WinDriver,
  wake: &WinWake,
  sock: &Sock,
  want: usize,
) -> Vec<(Vec<u8>, UdpPktMeta)> {
  let mut out = Vec::new();
  while out.len() < want {
    let batch = TestBatchMut {
      slot_li: (0..SLOT_CNT).map(|_| vec![0u8; RECV_CAP]).collect(),
      meta_li: Vec::new(),
    };
    let (res, batch) = block_on(driver, wake, driver.udp_recv_batch(sock, batch));
    let cnt = res.expect("batch receive failed");
    assert!(cnt > 0, "batch receive made no progress");
    for i in 0..cnt {
      let meta = batch.meta_li[i];
      out.push((batch.slot_li[i][..meta.len].to_vec(), meta));
    }
  }
  out
}

/// Batch of datagrams sent together, one destination per datagram.
struct TestBatch {
  /// Payloads in send order.
  pkt_li: Vec<Vec<u8>>,
  /// Destinations paired with the payloads.
  addr_li: Vec<SocketAddr>,
}

// SAFETY: every datagram is decomposed with `IoBuf::into_raw`, its token stays in
// `Raw`, exactly `limit` entries are written into both destination slices, and
// `from_raw_batch` rebuilds the container from exactly those tokens.
unsafe impl UdpBatch for TestBatch {
  type Raw = Vec<(<Vec<u8> as IoBuf>::Raw, SocketAddr)>;

  fn batch_len(&self) -> usize {
    self.pkt_li.len().min(self.addr_li.len())
  }

  fn batch_cap(&self) -> usize {
    self.pkt_li.capacity()
  }

  fn into_raw_batch(
    mut self,
    slice_li: &mut [IoSliceRaw],
    addr_li: &mut [SocketAddr],
  ) -> (Self::Raw, usize) {
    let limit = self.batch_len().min(slice_li.len()).min(addr_li.len());
    let addr_src = take(&mut self.addr_li);
    let mut raw_li = Vec::with_capacity(limit);
    for (slot, (buf, addr)) in self.pkt_li.drain(..).zip(addr_src).enumerate() {
      if slot >= limit {
        drop(buf);
        continue;
      }
      let (raw, ptr, len) = buf.into_raw();
      raw_li.push((raw, addr));
      slice_li[slot] = IoSliceRaw { ptr, len };
      addr_li[slot] = addr;
    }
    (raw_li, limit)
  }

  unsafe fn from_raw_batch(raw: Self::Raw) -> Self {
    let (pkt_li, addr_li) = raw
      .into_iter()
      .map(|(item, addr)| {
        // SAFETY: `item` came from one un-restored `into_raw` call.
        (unsafe { <Vec<u8> as IoBuf>::from_raw(item) }, addr)
      })
      .unzip();
    Self { pkt_li, addr_li }
  }
}

/// Batch of datagram slots filled by one receive.
struct TestBatchMut {
  /// Writable slots in receive order.
  slot_li: Vec<Vec<u8>>,
  /// Metadata of the datagrams actually received.
  meta_li: Vec<UdpPktMeta>,
}

// SAFETY: every slot is decomposed with `IoBufMut::into_raw_mut`, its token
// stays in `Raw`, `set_batch_len` keeps every reported length inside the
// matching capacity, and `from_raw_mut_batch` rebuilds the container from
// exactly those tokens.
unsafe impl UdpBatchMut for TestBatchMut {
  type Raw = Vec<<Vec<u8> as IoBuf>::Raw>;

  fn batch_len(&self) -> usize {
    self.slot_li.len()
  }

  fn batch_cap(&self) -> usize {
    self.slot_li.capacity()
  }

  fn into_raw_mut_batch(mut self, slice_li: &mut [IoSliceMutRaw]) -> (Self::Raw, usize) {
    let limit = self.slot_li.len().min(slice_li.len());
    let mut raw_li = Vec::with_capacity(limit);
    for (slot, buf) in self.slot_li.drain(..).enumerate() {
      if slot >= limit {
        drop(buf);
        continue;
      }
      let (raw, ptr, len) = buf.into_raw_mut();
      raw_li.push(raw);
      slice_li[slot] = IoSliceMutRaw { ptr, len };
    }
    (raw_li, limit)
  }

  unsafe fn from_raw_mut_batch(raw: Self::Raw) -> Self {
    let slot_li = raw
      .into_iter()
      .map(|item| {
        // SAFETY: `item` came from one un-restored `into_raw_mut` call.
        unsafe { <Vec<u8> as IoBuf>::from_raw(item) }
      })
      .collect();
    Self {
      slot_li,
      meta_li: Vec::new(),
    }
  }

  unsafe fn set_batch_len(&mut self, meta_li: &[UdpPktMeta]) {
    for (slot, buf) in self.slot_li.iter_mut().enumerate() {
      let len = meta_li.get(slot).map_or(0, |meta| meta.len);
      // SAFETY: the caller guarantees each reported length fits the matching
      // slot capacity and that the bytes below it are initialized.
      unsafe { <Vec<u8> as SetLen>::set_len(buf, len) };
    }
    self.meta_li.clear();
    self.meta_li.extend_from_slice(meta_li);
  }
}

#[test]
fn udp_async_roundtrip_v4_and_v6() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  assert!(server_addr.ip().is_loopback() && server_addr.port() != 0);

  assert_eq!(send_one(&driver, &wake, &client, b"hello", server_addr), 5);
  let (data, peer) = recv_one(&driver, &wake, &server);
  assert_eq!(data, b"hello");
  assert_eq!(peer, client_addr, "receive reported the wrong source");

  // A zero-byte datagram is a valid datagram, not end of stream.
  assert_eq!(send_one(&driver, &wake, &client, &[], server_addr), 0);
  let (data, peer) = recv_one(&driver, &wake, &server);
  assert!(data.is_empty());
  assert_eq!(peer, client_addr);

  // A connected socket keeps its local address readable and its sends working.
  driver
    .udp_connect(&client, server_addr)
    .expect("connect failed");
  assert_eq!(
    driver
      .udp_local_addr(&client)
      .expect("local address failed"),
    client_addr
  );
  assert_eq!(send_one(&driver, &wake, &client, b"after", server_addr), 5);
  let (data, _) = recv_one(&driver, &wake, &server);
  assert_eq!(data, b"after");

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");

  let Some((server6, server6_addr)) = bound_v6(&driver) else {
    return;
  };
  let (client6, client6_addr) = bound_v6(&driver).expect("IPv6 loopback became unavailable");
  assert_eq!(send_one(&driver, &wake, &client6, b"v6", server6_addr), 2);
  let (data, peer) = recv_one(&driver, &wake, &server6);
  assert_eq!(data, b"v6");
  assert_eq!(peer, client6_addr);
  block_on(&driver, &wake, driver.sock_close(client6)).expect("v6 client close failed");
  block_on(&driver, &wake, driver.sock_close(server6)).expect("v6 server close failed");
}

#[test]
fn udp_fast_path_batches_both_modes() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  // An empty socket must report `None`, never a hard error.
  let mut buf = [0u8; RECV_CAP];
  assert!(
    driver.try_recv_from(&server, &mut buf).is_none(),
    "an empty socket must report would-block"
  );
  let mut slot_li = vec![vec![0u8; RECV_CAP]; SLOT_CNT];
  let mut meta_li = vec![EMPTY_META; SLOT_CNT];
  assert!(
    try_recv_batch_once(&driver, &server, &mut slot_li, &mut meta_li).is_none(),
    "an empty socket must report would-block"
  );

  // One destination per datagram.
  let pkt_li: [&[u8]; 3] = [b"one", b"two", b"three"];
  let addr_li = [server_addr; 3];
  assert_eq!(
    try_send_batch_all(&driver, &client, &pkt_li, &addr_li),
    3,
    "every datagram of a one-to-one batch must be accepted"
  );
  let got = try_recv_until(&driver, &server, 3);
  for (slot, (data, _)) in got.iter().enumerate() {
    assert_eq!(data, pkt_li[slot], "datagram order changed");
    assert_eq!(got[slot].1, client_addr);
  }

  // Broadcast mode: one address serves every packet.
  let pkt_li: [&[u8]; 2] = [b"a", b"b"];
  assert_eq!(
    try_send_batch_all(&driver, &client, &pkt_li, &[server_addr]),
    2,
    "broadcast mode must accept every packet"
  );
  let got = try_recv_until(&driver, &server, 2);
  assert_eq!(got[0].0, b"a");
  assert_eq!(got[1].0, b"b");

  // Empty addressing with queued packets is rejected before any datagram is
  // submitted; only an empty packet table reports zero.
  let err = match driver.try_send_batch(&client, &pkt_li, &[]) {
    Some(Err(err)) => err,
    other => panic!("empty addressing must fail, got {other:?}"),
  };
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert!(
    try_recv_batch_once(&driver, &server, &mut slot_li, &mut meta_li).is_none(),
    "a rejected batch must not deliver any datagram"
  );
  assert!(matches!(
    driver.try_send_batch(&client, &[], &[server_addr]),
    Some(Ok(0))
  ));

  // Batch receive carries the metadata of every datagram it reports.
  let pkt_li: [&[u8]; 2] = [b"c", b"d"];
  assert_eq!(
    try_send_batch_all(&driver, &client, &pkt_li, &[server_addr]),
    2
  );
  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut got_li: Vec<(Vec<u8>, SocketAddr)> = Vec::new();
  while got_li.len() < 2 {
    let mut slot_li = vec![vec![0u8; RECV_CAP]; SLOT_CNT];
    let mut meta_li = vec![EMPTY_META; SLOT_CNT];
    match try_recv_batch_once(&driver, &server, &mut slot_li, &mut meta_li) {
      Some(Ok(cnt)) => {
        assert!(cnt > 0, "batch receive made no progress");
        for i in 0..cnt {
          let meta = meta_li[i];
          got_li.push((slot_li[i][..meta.len].to_vec(), meta.addr));
        }
      }
      Some(Err(err)) => panic!("a fast batch receive failed: {err}"),
      None => {
        assert!(Instant::now() < deadline, "batched datagrams never arrived");
        wait_slice(&driver);
      }
    }
  }
  assert_eq!(got_li[0].0, b"c");
  assert_eq!(got_li[1].0, b"d");
  assert_eq!(got_li[0].1, client_addr);

  // A zero-byte datagram survives the fast path unchanged.
  assert!(matches!(
    driver.try_send_to(&client, &[], server_addr),
    Some(Ok(0))
  ));
  let got = try_recv_until(&driver, &server, 1);
  assert!(got[0].0.is_empty());

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn udp_async_batches() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  let pkt_li: Vec<Vec<u8>> = (0..4).map(|i| vec![i as u8; 32]).collect();
  let batch = TestBatch {
    pkt_li: pkt_li.clone(),
    addr_li: vec![server_addr; pkt_li.len()],
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_send_batch(&client, batch));
  assert_eq!(res.expect("batch send failed"), pkt_li.len());
  assert_eq!(batch.pkt_li.len(), pkt_li.len());

  let got = recv_batch(&driver, &wake, &server, pkt_li.len());
  for (slot, (data, meta)) in got.iter().enumerate() {
    assert_eq!(data, &pkt_li[slot], "batch payload changed");
    assert_eq!(meta.addr, client_addr);
    assert_eq!(meta.len, data.len());
  }

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn udp_coalesced_send_delivers_every_segment() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);

  let mut payload = Vec::new();
  for i in 0..SEG_CNT {
    let fill = u8::try_from(i % 251).expect("a segment index fits one byte");
    let mut seg = vec![fill; usize::from(SEG_SIZE)];
    if i + 1 == SEG_CNT {
      seg.truncate(TAIL_LEN);
    }
    payload.extend_from_slice(&seg);
  }
  assert!(matches!(driver.gso_max_seg(&client), 1 | 65_507));

  let (res, buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, payload.clone(), server_addr, SEG_SIZE),
  );
  assert_eq!(res.expect("coalesced send failed"), payload.len());
  assert_eq!(buf, payload);
  let got = recv_until(&driver, &wake, &server, payload.len());
  assert_eq!(got.concat(), payload, "segments arrived in a wrong shape");
  assert!(!got.is_empty());

  // The non-blocking form reports payload bytes, not a segment count.
  let seg_li: Vec<&[u8]> = payload.chunks(usize::from(SEG_SIZE)).collect();
  let n = driver
    .try_send_gso(&client, &seg_li, server_addr, SEG_SIZE)
    .expect("a coalesced send must not block")
    .expect("coalesced send failed");
  assert_eq!(n, payload.len());
  let got = recv_until(&driver, &wake, &server, payload.len());
  assert_eq!(got.concat(), payload);

  // A zero segment size is rejected before anything reaches the kernel.
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, payload.clone(), server_addr, 0),
  );
  assert_eq!(
    res.expect_err("a zero segment size must fail").kind(),
    io::ErrorKind::InvalidInput
  );
  let res = driver.try_send_gso(&client, &seg_li, server_addr, 0);
  assert_eq!(
    res
      .expect("a zero segment size is a hard error")
      .expect_err("a zero segment size must fail")
      .kind(),
    io::ErrorKind::InvalidInput
  );
  assert!(matches!(
    driver.try_send_gso(&client, &[], server_addr, SEG_SIZE),
    Some(Ok(0))
  ));

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn udp_socket_tuning() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);

  driver.set_gro(&server, true).expect("enable coalescing");
  driver.set_gro(&server, false).expect("disable coalescing");
  driver
    .set_tos_ecn(&client, ECN_MASK)
    .expect("set the ECN bits");
  let max_seg = driver.gso_max_seg(&server);
  assert!(
    max_seg == 1 || max_seg == 65_507,
    "an IPv4 socket reports either no offload or its payload budget"
  );

  // The ECN metadata always carries just the two-bit code point.
  assert_eq!(send_one(&driver, &wake, &client, b"ecn", server_addr), 3);
  let got = recv_batch(&driver, &wake, &server, 1);
  assert!(got[0].1.ecn <= ECN_MASK, "ECN metadata was not masked");

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");

  let Some((server6, server6_addr)) = bound_v6(&driver) else {
    return;
  };
  let (client6, _) = bound_v6(&driver).expect("IPv6 loopback became unavailable");
  driver
    .set_gro(&server6, true)
    .expect("enable v6 coalescing");
  driver.set_tos_ecn(&client6, ECN_MASK).expect("set v6 ECN");
  let max_seg = driver.gso_max_seg(&server6);
  assert!(
    max_seg == 1 || max_seg == 65_487,
    "an IPv6 socket reports either no offload or its payload budget"
  );
  assert_eq!(send_one(&driver, &wake, &client6, b"v6", server6_addr), 2);
  let (data, _) = recv_one(&driver, &wake, &server6);
  assert_eq!(data, b"v6");
  block_on(&driver, &wake, driver.sock_close(client6)).expect("v6 client close failed");
  block_on(&driver, &wake, driver.sock_close(server6)).expect("v6 server close failed");
}

#[test]
fn udp_port_unreachable_does_not_abort_a_healthy_socket() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);

  // A bound-then-closed port answers the next datagram with an ICMP
  // port-unreachable, which Windows would otherwise report as `WSAECONNRESET`
  // on the next receive of the sender.
  let (dead, dead_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  block_on(&driver, &wake, driver.sock_close(dead)).expect("close the dead socket");
  driver
    .udp_connect(&client, dead_addr)
    .expect("connect the client to the dead port");
  assert!(matches!(
    driver.try_send_to(&client, b"gone", dead_addr),
    Some(Ok(4))
  ));

  let mut buf = [0u8; 64];
  let deadline = Instant::now() + Duration::from_millis(500);
  while Instant::now() < deadline {
    match driver.try_recv_from(&client, &mut buf) {
      Some(Err(err)) => panic!("the port-unreachable surfaced as {err}"),
      Some(Ok(_)) => panic!("a closed port answered a datagram"),
      None => wait_slice(&driver),
    }
  }
  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");

  // A fresh socket still reaches the healthy server after that error window.
  let (fresh, fresh_addr) = bound_v4(&driver);
  assert_eq!(send_one(&driver, &wake, &fresh, b"after", server_addr), 5);
  let (data, peer) = recv_one(&driver, &wake, &server);
  assert_eq!(data, b"after");
  assert_eq!(peer, fresh_addr);

  block_on(&driver, &wake, driver.sock_close(fresh)).expect("fresh close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

#[path = "udp/ext.rs"]
mod ext;
