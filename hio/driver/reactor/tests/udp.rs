//! Datagram send and receive guards.
//!
//! The tests pin the shapes a caller can observe without waiting: a queue
//! without destinations and a coalesced table wider than one syscall are
//! rejected with `InvalidInput` instead of silently dropping packets, a
//! zero-capacity receive or batch slot is refused before it can consume a
//! datagram, and a well-formed batch still reaches a real loopback peer.

#![cfg(all(unix, feature = "udp"))]

use std::{
  cell::RefCell,
  future::Future,
  hint::spin_loop,
  net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket},
  os::fd::{OwnedFd, RawFd},
  pin::pin,
  rc::{Rc, Weak},
  task::{Context, Poll, Waker},
  thread::yield_now,
  time::Duration,
};

use hio_reactor::{
  ReactorHost, ReactorInner, Sock, SockReady, WR_READY,
  net::{sock_adopt, sock_open, sock_target},
  net_ext::{udp_recv_vec_from, udp_send_vec_to},
  udp::{
    MsghdrX, UdpBatchHost, recv_msg_loop, send_msg_loop, try_recv_batch, try_recv_from,
    try_send_batch, try_send_gso, try_send_to, udp_bind, udp_connect, udp_local_addr,
    udp_recv_batch, udp_recv_from, udp_recv_meta_from, udp_send_to,
  },
};
use hio_slab::ReadyKey;
use hio_trait::{
  Domain, ErrorKind, IoBuf, IoBufMut, IoResult, IoSliceMutRaw, ReclaimHook, SetLen, SockCfg,
  SockType, UdpBatchMut, UdpPktMeta,
};
use libc::{MSG_DONTWAIT, c_int};

/// Loop state of the stand-in host: the shared readiness table, nothing else.
struct MockInner {
  reactor: ReactorInner,
}

/// Minimal [`ReactorHost`] that registers handles in a bare [`ReactorInner`],
/// so the datagram guards run against real descriptors on every Unix host.
struct MockHost {
  inner: Rc<RefCell<MockInner>>,
}

impl ReactorHost for MockHost {
  type Inner = MockInner;

  fn inner_rc(&self) -> &Rc<RefCell<MockInner>> {
    &self.inner
  }

  fn register_sock(inner: &mut MockInner, _fd: RawFd, ready: &Rc<SockReady>) -> IoResult<ReadyKey> {
    Ok(inner.reactor.ready.register(Rc::downgrade(ready)))
  }

  fn unregister_sock(inner: &mut MockInner, key: ReadyKey, _fd: Option<RawFd>, _registered: bool) {
    inner.reactor.ready.unregister(key);
  }

  fn defer_unregister(_owner: &Weak<RefCell<MockInner>>, _key: ReadyKey, _fd: OwnedFd) {
    // The test never drops a handle while its loop cell is borrowed, so the
    // deferred release has nothing to keep alive past the handle itself.
  }

  fn set_write_interest(_inner: &mut MockInner, _key: ReadyKey, _fd: RawFd) -> IoResult<()> {
    // A fresh datagram socket accepts writes immediately, so the mock never
    // needs a kernel interest change.
    Ok(())
  }

  fn defer_write_interest(_owner: &Weak<RefCell<MockInner>>, _key: ReadyKey) {}

  fn add_reclaim(_inner: &mut MockInner, _hook: Weak<dyn ReclaimHook>) {}

  const WRITE_MASK: u8 = WR_READY;
  const CLEAR_READ: u8 = 0;
  const CLEAR_READ_KERNEL: u8 = 0;
  const CLEAR_WRITE: u8 = 0;
  #[cfg(target_os = "linux")]
  const SEND_FLAG: c_int = MSG_DONTWAIT | libc::MSG_NOSIGNAL;
  #[cfg(not(target_os = "linux"))]
  const SEND_FLAG: c_int = MSG_DONTWAIT;
  const RECV_FLAG: c_int = MSG_DONTWAIT;
}

impl UdpBatchHost for MockHost {
  fn recv_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>> {
    recv_msg_loop(fd, hdr_li)
  }

  fn send_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>> {
    send_msg_loop::<MockHost>(fd, hdr_li)
  }
}

/// Builds the mock loop.
fn new_host() -> MockHost {
  MockHost {
    inner: Rc::new(RefCell::new(MockInner {
      reactor: ReactorInner::new(),
    })),
  }
}

/// Adopts one datagram socket of the mock loop, bound to an ephemeral port.
fn adopt_bound(host: &MockHost) -> (Sock<MockHost>, SocketAddr) {
  let unbound =
    sock_open(Domain::V4, SockType::Dgram, &SockCfg::new()).expect("the test needs a socket");
  let sock = sock_adopt(host, unbound).expect("the mock accepts every handle");
  udp_bind(
    host,
    &sock,
    "127.0.0.1:0".parse().expect("loopback address"),
  )
  .expect("an ephemeral bind");
  let bound = udp_local_addr(host, &sock).expect("the bound address");
  (sock, bound)
}

/// Drives a receive that already has its datagram queued.
///
/// Each call either returns before touching the readiness handle or finds a
/// datagram the kernel has queued, so the first poll completes and the noop
/// waker never has to wake a parked task. The bound turns a future that parks
/// by mistake into a failure instead of a hung test.
fn block_on<F: Future>(fut: F) -> F::Output {
  const POLL_BUDGET: usize = 1 << 20;
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..POLL_BUDGET {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
  panic!("a receive with a queued datagram parked instead of completing");
}

/// Payload of the test datagrams; each packet carries its sequence number.
fn payload(seq: u8) -> [u8; 8] {
  let mut buf = [0u8; 8];
  buf[0] = seq;
  buf
}

/// A coalesced send wider than one syscall is rejected, not truncated.
#[test]
fn a_gso_table_over_the_batch_cap_is_rejected() {
  let driver = new_host();
  let (sock, _addr) = adopt_bound(&driver);
  let seg = payload(1);
  let seg_li: [&[u8]; 65] = [&seg; 65];
  let dest: SocketAddr = "127.0.0.1:9".parse().expect("discard address");
  let res = try_send_gso(&driver, &sock, &seg_li, dest, 8);
  let Some(Err(err)) = res else {
    panic!("a table over the batch cap must fail before any syscall");
  };
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The cap itself stays legal.
  let seg_li: [&[u8]; 64] = [&seg; 64];
  let _ = try_send_gso(&driver, &sock, &seg_li, dest, 8);
}

/// Queued packets without any destination are rejected with `InvalidInput`.
#[test]
fn a_batch_without_destinations_is_rejected() {
  let driver = new_host();
  let (sock, _addr) = adopt_bound(&driver);
  let pkt = payload(2);
  let pkt_li = [&pkt[..]];
  let res = try_send_batch(&driver, &sock, &pkt_li, &[]);
  let Some(Err(err)) = res else {
    panic!("a destination-less batch must fail before any syscall");
  };
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

/// An empty queue stays a plain zero-send.
#[test]
fn an_empty_batch_reports_zero() {
  let driver = new_host();
  let (sock, _addr) = adopt_bound(&driver);
  assert_eq!(try_send_batch(&driver, &sock, &[], &[]), Some(Ok(0)));
}

/// A connected socket sends through its cached peer and rejects any other
/// destination instead of issuing a failing `sendto`.
#[test]
fn a_connected_socket_sends_only_to_its_cached_peer() {
  let driver = new_host();
  let (sender, sender_addr) = adopt_bound(&driver);
  let receiver = UdpSocket::bind("127.0.0.1:0").expect("peer socket");
  receiver
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("peer timeout");
  let peer = receiver.local_addr().expect("peer address");
  udp_connect(&driver, &sender, peer).expect("the socket connects");

  let (res, _buf) = block_on(udp_send_to(&driver, &sender, payload(11).to_vec(), peer));
  assert_eq!(res, Ok(8), "a connected send reaches the cached peer");
  let (res, _buf) = block_on(udp_send_vec_to(
    &driver,
    &sender,
    vec![payload(12).to_vec()],
    peer,
  ));
  assert_eq!(res, Ok(8), "a connected vector send omits the destination");
  assert_eq!(
    try_send_to(&driver, &sender, &payload(13), peer),
    Some(Ok(8))
  );

  let other: SocketAddr = "127.0.0.1:9".parse().expect("discard address");
  let err = try_send_to(&driver, &sender, &payload(14), other)
    .expect("a definite error, never WouldBlock")
    .expect_err("a destination other than the peer must fail");
  assert_eq!(
    err.raw_os_error(),
    Some(libc::EISCONN),
    "the cached peer rejects the mismatch without a system call"
  );
  let (res, _buf) = block_on(udp_send_vec_to(
    &driver,
    &sender,
    vec![payload(15).to_vec()],
    other,
  ));
  let err = res.expect_err("a vector send to another destination must fail");
  assert_eq!(err.raw_os_error(), Some(libc::EISCONN));

  let mut buf = [0u8; 8];
  for seq in [11u8, 12, 13] {
    let (len, from) = receiver.recv_from(&mut buf).expect("the datagram arrives");
    assert_eq!(len, 8);
    assert_eq!(buf[0], seq, "datagrams arrive in order");
    assert_eq!(
      from, sender_addr,
      "the connected socket sends from its bound address"
    );
  }
}

/// A zero-capacity receive is refused before any system call.
///
/// A zero-length `recvfrom`/`recvmsg` consumes one datagram, so accepting the
/// request would silently drop a packet. Every receive shape is checked, and
/// both queued datagrams must still arrive afterwards in order.
#[test]
fn udp_empty_cap_is_rejected_without_consuming() {
  let driver = new_host();
  let (sock, addr) = adopt_bound(&driver);
  let peer = UdpSocket::bind("127.0.0.1:0").expect("peer socket");
  peer.send_to(&payload(7), addr).expect("first datagram");
  peer.send_to(&payload(8), addr).expect("second datagram");

  let expect_rejected = |res: IoResult<(usize, SocketAddr)>| {
    let err = res.expect_err("a zero-capacity receive must fail before the syscall");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
  };
  let (res, _buf) = block_on(udp_recv_from(&driver, &sock, Vec::<u8>::new()));
  expect_rejected(res);
  let (res, _buf) = block_on(udp_recv_meta_from(&driver, &sock, Vec::<u8>::new()));
  expect_rejected(res.map(|meta| (meta.len, meta.addr)));
  let (res, _buf) = block_on(udp_recv_vec_from(&driver, &sock, Vec::<Vec<u8>>::new()));
  expect_rejected(res);
  let (res, _buf) = block_on(udp_recv_vec_from(&driver, &sock, vec![Vec::<u8>::new()]));
  expect_rejected(res);
  let err = try_recv_from(&driver, &sock, &mut [])
    .expect("a definite error, never WouldBlock")
    .expect_err("a zero-capacity try must fail before the syscall");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let (res, buf) = block_on(udp_recv_from(&driver, &sock, vec![0u8; 8]));
  let (len, _from) = res.expect("the first datagram is still queued");
  assert_eq!((len, buf[0]), (8, 7));
  let (res, buf) = block_on(udp_recv_from(&driver, &sock, vec![0u8; 8]));
  let (len, _from) = res.expect("the second datagram is still queued");
  assert_eq!((len, buf[0]), (8, 8));
}

/// A well-formed batch still delivers every datagram to a real loopback peer.
#[test]
fn a_well_formed_batch_reaches_the_peer() {
  let driver = new_host();
  let (sender, sender_addr) = adopt_bound(&driver);
  let receiver = UdpSocket::bind("127.0.0.1:0").expect("peer socket");
  receiver
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("peer timeout");
  let peer = receiver.local_addr().expect("peer address");

  let one = payload(3);
  let two = payload(4);
  let pkt_li = [&one[..], &two[..]];
  let res = try_send_batch(&driver, &sender, &pkt_li, &[peer, peer]);
  assert_eq!(res, Some(Ok(2)), "both datagrams leave without waiting");

  let mut buf = [0u8; 8];
  for seq in [3u8, 4u8] {
    let (len, from) = receiver.recv_from(&mut buf).expect("the datagram arrives");
    assert_eq!(len, 8);
    assert_eq!(buf[0], seq, "datagrams arrive in order");
    assert_eq!(from, sender_addr, "the source matches the sender socket");
  }
  // The loop still resolves the handle after the batch.
  assert!(
    sock_target(&driver, &sender).is_ok(),
    "the handle stays adopted"
  );
}

/// Metadata value used to fill unused batch slots.
const EMPTY_META: UdpPktMeta = UdpPktMeta {
  addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};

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

/// A batch with one empty used slot is refused before any system call.
///
/// The empty slot would behave like a zero-length `recvmsg`, consuming one
/// datagram without delivering it. The whole batch must therefore be rejected
/// up front, and both queued datagrams must still arrive afterwards in order.
#[test]
fn a_batch_with_an_empty_slot_is_rejected_without_consuming() {
  let driver = new_host();
  let (sock, addr) = adopt_bound(&driver);
  let peer = UdpSocket::bind("127.0.0.1:0").expect("peer socket");
  peer.send_to(&payload(7), addr).expect("first datagram");
  peer.send_to(&payload(8), addr).expect("second datagram");

  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 8], Vec::new()],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(udp_recv_batch(&driver, &sock, batch));
  let err = res.expect_err("a batch with an empty slot must fail before the syscall");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(
    batch.slot_li.len(),
    2,
    "the refused batch is handed back whole"
  );

  let mut first = [0u8; 8];
  let mut second = [];
  let mut buf_li = [&mut first[..], &mut second[..]];
  let mut meta_li = [EMPTY_META; 2];
  let err = try_recv_batch(&driver, &sock, &mut buf_li, &mut meta_li)
    .expect("a definite error, never WouldBlock")
    .expect_err("a batch with an empty slot must fail before the syscall");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  // Neither refusal consumed a datagram: the well-formed batch still finds
  // both. Loopback may publish the second datagram a moment after `send_to`
  // returns, so the poll is bounded rather than assumed to succeed at once.
  const POLL_BUDGET: usize = 1 << 16;
  let mut seq_li = Vec::new();
  for _ in 0..POLL_BUDGET {
    let mut one = [0u8; 8];
    let mut two = [0u8; 8];
    let mut slot_li = [&mut one[..], &mut two[..]];
    let mut meta_li = [EMPTY_META; 2];
    match try_recv_batch(&driver, &sock, &mut slot_li, &mut meta_li) {
      Some(Ok(n)) => {
        seq_li.extend(slot_li[..n].iter().map(|slot| slot[0]));
        if seq_li.len() == 2 {
          break;
        }
      }
      Some(Err(err)) => panic!("a well-formed batch failed: {err}"),
      None => yield_now(),
    }
  }
  assert_eq!(seq_li, [7, 8], "datagrams arrive in order");
}
