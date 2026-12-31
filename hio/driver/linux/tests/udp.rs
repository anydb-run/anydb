#![cfg(all(target_os = "linux", feature = "udp"))]
#![cfg(not(miri))]

//! Loopback UDP integration tests for the `io_uring` datagram backend.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
pub mod support;

use std::{
  ffi::c_void,
  future::Future,
  io,
  mem::{size_of, take},
  net::{Ipv4Addr, SocketAddr, SocketAddrV4},
  os::fd::RawFd,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Instant,
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxSock};
use hio_trait::{
  Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoSliceMutRaw, IoSliceRaw, NetDriver,
  NetExtDriver, SetLen, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};
use support::{
  OP_TIMEOUT, WAIT_SLICE, block_on, check_cancel,
  fd::{fd_lock, open_fd_cnt},
  new_driver,
  socket::get_opt_int,
  try_driver,
};

/// Metadata value used to fill unused batch slots.
const EMPTY_META: UdpPktMeta = UdpPktMeta {
  addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};

/// Applies one integer socket option.
fn set_opt_int(fd: RawFd, level: libc::c_int, opt: libc::c_int, val: libc::c_int) {
  // SAFETY: `val` is a live `c_int`, and the kernel reads exactly one `c_int`
  // for these integer options.
  let res = unsafe {
    libc::setsockopt(
      fd,
      level,
      opt,
      (&raw const val).cast::<c_void>(),
      size_of::<libc::c_int>() as libc::socklen_t,
    )
  };
  assert_eq!(res, 0, "setsockopt {level}/{opt} failed");
}

/// Opens and adopts one datagram socket.
fn open_dgram(driver: &LinuxDriver, domain: Domain, cfg: &SockCfg) -> LinuxSock {
  let unbound = driver
    .sock_open(domain, SockType::Dgram, cfg)
    .expect("socket open failed");
  driver.sock_adopt(unbound).expect("adopt failed")
}

/// Binds one IPv4 datagram socket to an ephemeral loopback port.
fn bound_v4(driver: &LinuxDriver) -> (LinuxSock, SocketAddr) {
  let sock = open_dgram(driver, Domain::V4, &SockCfg::new());
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("bad loopback address");
  driver.udp_bind(&sock, addr).expect("bind failed");
  let local = driver.udp_local_addr(&sock).expect("local address failed");
  (sock, local)
}

/// Binds one IPv6 datagram socket, or reports that loopback is unavailable.
fn bound_v6(driver: &LinuxDriver) -> Option<(LinuxSock, SocketAddr)> {
  let cfg = SockCfg::new().with_v6_only(Some(true));
  let sock = match driver.sock_open(Domain::V6, SockType::Dgram, &cfg) {
    Ok(unbound) => driver.sock_adopt(unbound).expect("v6 adopt failed"),
    Err(err) if err.raw_os_error() == Some(libc::EAFNOSUPPORT) => {
      eprintln!("skipping IPv6 case: {err}");
      return None;
    }
    Err(err) => panic!("v6 socket open failed: {err}"),
  };
  let addr: SocketAddr = "[::1]:0".parse().expect("bad v6 loopback address");
  match driver.udp_bind(&sock, addr) {
    Ok(()) => {}
    Err(err)
      if matches!(
        err.raw_os_error(),
        Some(libc::EADDRNOTAVAIL | libc::EAFNOSUPPORT | libc::ENETUNREACH)
      ) =>
    {
      eprintln!("skipping IPv6 case: {err}");
      return None;
    }
    Err(err) => panic!("v6 bind failed: {err}"),
  }
  let local = driver.udp_local_addr(&sock).expect("v6 local failed");
  Some((sock, local))
}

/// Receives datagrams until at least `want` payload bytes arrived.
///
/// Every datagram keeps its metadata so a coalesced receive can be told apart
/// from a split one.
fn drain_batch(
  driver: &LinuxDriver,
  sock: &LinuxSock,
  want: usize,
  peer: SocketAddr,
) -> Vec<(Vec<u8>, UdpPktMeta)> {
  let deadline = Instant::now() + OP_TIMEOUT;
  let mut out = Vec::new();
  let mut total = 0usize;
  while total < want {
    let batch = TestBatchMut {
      // A coalesced receive can deliver one packet of up to 64 KiB, so the slot
      // must never truncate it.
      slot_li: (0..8).map(|_| vec![0u8; 65_536]).collect(),
      meta_li: Vec::new(),
    };
    let (res, batch) = block_on(driver, driver.udp_recv_batch(sock, batch));
    let n = res.expect("batch receive failed");
    assert!(n > 0, "batch receive made no progress");
    assert!(Instant::now() < deadline, "datagrams never arrived");
    for i in 0..n {
      let meta = batch.meta_li[i];
      assert_eq!(meta.addr, peer, "unexpected source address");
      let data = batch.slot_li[i][..meta.len].to_vec();
      total += data.len();
      out.push((data, meta));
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
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(8));
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  assert!(server_addr.ip().is_loopback() && server_addr.port() != 0);

  let (res, buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"hello".to_vec(), server_addr),
  );
  assert_eq!(res.expect("send failed"), 5);
  assert_eq!(&buf[..], b"hello");
  // The buffer starts with a visible length of zero, so the completion has to
  // expose exactly the bytes the kernel wrote instead of the capacity offered.
  let (res, buf) = block_on(
    &driver,
    driver.udp_recv_from(&server, Vec::<u8>::with_capacity(64)),
  );
  let (n, peer) = res.expect("receive failed");
  assert_eq!(n, 5);
  assert_eq!(peer, client_addr, "receive reported the wrong source");
  assert_eq!(buf.len(), n);
  assert_eq!(buf.as_slice(), b"hello".as_slice());

  // A zero-byte datagram is a valid datagram, not end of stream.
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, Vec::<u8>::new(), server_addr),
  );
  assert_eq!(res.expect("empty send failed"), 0);
  let (res, _buf) = block_on(&driver, driver.udp_recv_from(&server, vec![0u8; 8]));
  let (n, peer) = res.expect("empty receive failed");
  assert_eq!(n, 0);
  assert_eq!(peer, client_addr);

  // A connected socket keeps its local address readable and its sends working.
  driver
    .udp_connect(&client, server_addr)
    .expect("connect failed");
  assert_eq!(
    driver.udp_local_addr(&client).expect("local failed"),
    client_addr
  );
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"after".to_vec(), server_addr),
  );
  assert_eq!(res.expect("connected send failed"), 5);
  let (res, buf) = block_on(&driver, driver.udp_recv_from(&server, vec![0u8; 8]));
  let (n, _peer) = res.expect("connected receive failed");
  assert_eq!(&buf[..n], b"after");

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");

  let Some((server6, server6_addr)) = bound_v6(&driver) else {
    return;
  };
  let (client6, client6_addr) =
    bound_v6(&driver).expect("IPv6 loopback became unavailable between binds");
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client6, b"v6".to_vec(), server6_addr),
  );
  assert_eq!(res.expect("v6 send failed"), 2);
  let (res, buf) = block_on(&driver, driver.udp_recv_from(&server6, vec![0u8; 8]));
  let (n, peer) = res.expect("v6 receive failed");
  assert_eq!(&buf[..n], b"v6");
  assert_eq!(peer, client6_addr);
  block_on(&driver, driver.sock_close(client6)).expect("v6 client close failed");
  block_on(&driver, driver.sock_close(server6)).expect("v6 server close failed");
}

#[test]
fn udp_async_batch_64() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  let payload_li: Vec<Vec<u8>> = (0..64usize).map(|i| vec![i as u8; 8 + i % 9]).collect();
  let batch = TestBatch {
    pkt_li: payload_li.clone(),
    addr_li: vec![server_addr; 64],
  };
  let (res, _batch) = block_on(&driver, driver.udp_send_batch(&client, batch));
  assert_eq!(res.expect("batch send failed"), 64);

  let deadline = Instant::now() + OP_TIMEOUT;
  let mut seen_li = Vec::new();
  while seen_li.len() < 64 {
    let batch = TestBatchMut {
      slot_li: (0..64).map(|_| vec![0u8; 64]).collect(),
      meta_li: Vec::new(),
    };
    let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
    let n = res.expect("batch receive failed");
    assert!(n > 0, "batch receive made no progress");
    assert!(Instant::now() < deadline, "batched datagrams never arrived");
    for i in 0..n {
      let meta = batch.meta_li[i];
      assert_eq!(meta.addr, client_addr, "batch receive lost the source");
      assert_eq!(meta.len, batch.slot_li[i].len());
      seen_li.push(batch.slot_li[i][..meta.len].to_vec());
    }
  }

  let mut want = payload_li;
  want.sort();
  seen_li.sort();
  assert_eq!(seen_li, want, "batch payloads were lost or corrupted");

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn udp_try_fast_path() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  // An empty socket reports `WouldBlock` instead of an error.
  let mut scratch = [0u8; 64];
  assert!(driver.try_recv_from(&server, &mut scratch).is_none());
  {
    let mut slot_li = vec![vec![0u8; 32]; 4];
    let mut buf_li: Vec<&mut [u8]> = slot_li.iter_mut().map(Vec::as_mut_slice).collect();
    let mut meta_li = [EMPTY_META; 4];
    assert!(
      driver
        .try_recv_batch(&server, &mut buf_li, &mut meta_li)
        .is_none()
    );
  }

  // Broadcast mode: one destination receives the whole burst.
  let pkt_li: Vec<Vec<u8>> = (0..64).map(|i| vec![i as u8; 4]).collect();
  let pkt_ref_li: Vec<&[u8]> = pkt_li.iter().map(Vec::as_slice).collect();
  let res = driver.try_send_batch(&client, &pkt_ref_li, &[server_addr]);
  assert_eq!(
    res
      .expect("broadcast must not block")
      .expect("broadcast failed"),
    64
  );
  let drained = collect_try_batch(&driver, &server, 64);
  for (i, (data, meta)) in drained.iter().enumerate() {
    assert_eq!(meta.len, 4);
    assert_eq!(meta.addr, client_addr);
    assert_eq!(data.as_slice(), [i as u8; 4].as_slice());
  }

  // Paired mode: one destination per packet.
  let (server_b, server_b_addr) = bound_v4(&driver);
  let pkt_li: Vec<Vec<u8>> = (0..6).map(|i| vec![i as u8; 3]).collect();
  let pkt_ref_li: Vec<&[u8]> = pkt_li.iter().map(Vec::as_slice).collect();
  let addr_li = [
    server_addr,
    server_b_addr,
    server_addr,
    server_b_addr,
    server_addr,
    server_b_addr,
  ];
  let res = driver.try_send_batch(&client, &pkt_ref_li, &addr_li);
  assert_eq!(
    res.expect("paired must not block").expect("paired failed"),
    6
  );
  let first = collect_try_batch(&driver, &server, 3);
  let second = collect_try_batch(&driver, &server_b, 3);
  let first: Vec<Vec<u8>> = first.into_iter().map(|(data, _meta)| data).collect();
  let second: Vec<Vec<u8>> = second.into_iter().map(|(data, _meta)| data).collect();
  assert_eq!(first, vec![vec![0u8; 3], vec![2u8; 3], vec![4u8; 3]]);
  assert_eq!(second, vec![vec![1u8; 3], vec![3u8; 3], vec![5u8; 3]]);

  // Single-datagram fast paths.
  let res = driver.try_send_to(&client, b"fast", server_addr);
  assert_eq!(
    res
      .expect("try send must not block")
      .expect("try send failed"),
    4
  );
  let mut buf = [0u8; 8];
  let (n, peer) = try_recv_ready(&driver, &server, &mut buf);
  assert_eq!((n, peer), (4, client_addr));
  assert_eq!(&buf[..n], b"fast");

  // A zero-length datagram still round-trips, but a zero-capacity receive slot
  // is refused before the syscall so the datagram stays queued.
  let res = driver.try_send_to(&client, b"", server_addr);
  assert_eq!(res.expect("empty must not block").expect("empty failed"), 0);
  let mut empty = [];
  let err = driver
    .try_recv_from(&server, &mut empty)
    .expect("a definite error, never WouldBlock")
    .expect_err("an empty receive buffer must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let (n, peer) = try_recv_ready(&driver, &server, &mut buf);
  assert_eq!((n, peer), (0, client_addr));
  assert_eq!(&buf[..4], b"fast", "a zero-length receive wrote nothing");

  // An empty batch sends nothing.
  let res = driver.try_send_batch(&client, &[], &[server_addr]);
  assert_eq!(
    res
      .expect("empty batch must not block")
      .expect("empty batch failed"),
    0
  );

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
  block_on(&driver, driver.sock_close(server_b)).expect("server b close failed");
}

/// Retries one non-blocking receive until a datagram arrives.
///
/// Loopback delivery can land in a softirq after the send returns, so a single
/// non-blocking attempt is allowed to report an empty socket first.
fn try_recv_ready(driver: &LinuxDriver, sock: &LinuxSock, buf: &mut [u8]) -> (usize, SocketAddr) {
  let deadline = Instant::now() + OP_TIMEOUT;
  loop {
    match driver.try_recv_from(sock, buf) {
      Some(Ok(out)) => return out,
      Some(Err(err)) => panic!("try receive failed: {err}"),
      None => {
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
        assert!(Instant::now() < deadline, "datagram never arrived");
      }
    }
  }
}

/// Drains exactly `cnt` datagrams with the non-blocking batch path.
fn collect_try_batch(
  driver: &LinuxDriver,
  sock: &LinuxSock,
  cnt: usize,
) -> Vec<(Vec<u8>, UdpPktMeta)> {
  let deadline = Instant::now() + OP_TIMEOUT;
  let mut out = Vec::with_capacity(cnt);
  while out.len() < cnt {
    let want = cnt - out.len();
    let mut slot_li = vec![vec![0u8; 16]; want];
    let mut meta_li = vec![EMPTY_META; want];
    let res = {
      let mut buf_li: Vec<&mut [u8]> = slot_li.iter_mut().map(Vec::as_mut_slice).collect();
      driver.try_recv_batch(sock, &mut buf_li, &mut meta_li)
    };
    match res {
      Some(Ok(n)) => {
        assert!(n > 0, "batch drain made no progress");
        out.extend(
          slot_li
            .into_iter()
            .zip(meta_li)
            .take(n)
            .map(|(slot, meta)| (slot[..meta.len].to_vec(), meta)),
        );
      }
      Some(Err(err)) => panic!("batch drain failed: {err}"),
      None => {
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
        assert!(Instant::now() < deadline, "batch drain never completed");
      }
    }
  }
  out
}

#[test]
fn udp_gso_gro_roundtrip() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  driver
    .set_gro(&server, true)
    .expect("gro request must be accepted");
  let seg_max = driver.gso_max_seg(&client);
  // The contract reports the largest IPv4 segment payload in bytes, not the
  // batch count of segments.
  assert!(
    seg_max == 1 || seg_max == 65_507,
    "unexpected segment max {seg_max}"
  );

  // Four segments travel either coalesced or split, but always intact.
  let seg = 1200usize;
  let payload: Vec<u8> = (0..4800).map(|i| i as u8).collect();
  let (res, buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, payload.clone(), server_addr, 1200),
  );
  assert_eq!(res.expect("gso send failed"), 4800);
  assert_eq!(buf, payload);
  let got = drain_batch(&driver, &server, payload.len(), client_addr);
  assert_eq!(
    got.iter().map(|(data, _)| data.len()).sum::<usize>(),
    payload.len()
  );
  let joined: Vec<u8> = got
    .iter()
    .flat_map(|(data, _)| data.iter().copied())
    .collect();
  assert_eq!(joined, payload, "gso payload was corrupted");
  for (data, meta) in &got {
    assert_eq!(data.len(), meta.len);
    assert_eq!(data.len() % seg, 0, "unexpected datagram size");
    if data.len() > seg {
      assert_eq!(
        usize::from(meta.gso_seg),
        seg,
        "coalesced receive lost the segment size"
      );
    }
  }

  // The vectored fast path reports payload bytes, not segment counts.
  let seg_li: Vec<&[u8]> = payload.chunks(seg).collect();
  let res = driver.try_send_gso(&client, &seg_li, server_addr, 1200);
  assert_eq!(
    res
      .expect("vectored gso must not block")
      .expect("vectored gso failed"),
    payload.len()
  );
  let got = drain_batch(&driver, &server, payload.len(), client_addr);
  let joined: Vec<u8> = got
    .iter()
    .flat_map(|(data, _)| data.iter().copied())
    .collect();
  assert_eq!(joined, payload);

  // A trailing short segment is allowed.
  let small = b"hello world!".to_vec();
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, small.clone(), server_addr, 5),
  );
  assert_eq!(res.expect("short segment send failed"), small.len());
  let got = drain_batch(&driver, &server, small.len(), client_addr);
  let joined: Vec<u8> = got
    .iter()
    .flat_map(|(data, _)| data.iter().copied())
    .collect();
  assert_eq!(joined, small);

  // A payload that fits one segment takes the plain datagram path.
  let tiny = vec![7u8; 100];
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, tiny.clone(), server_addr, 1200),
  );
  assert_eq!(res.expect("single segment send failed"), tiny.len());
  let got = drain_batch(&driver, &server, tiny.len(), client_addr);
  assert_eq!(got.len(), 1, "a single segment must stay one datagram");
  assert_eq!(got[0].0, tiny);

  // A zero segment size is refused before any datagram leaves.
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, vec![1u8; 8], server_addr, 0),
  );
  assert_eq!(
    res.expect_err("zero segment accepted").kind(),
    io::ErrorKind::InvalidInput
  );
  let first = [1u8; 8];
  let second = [2u8; 8];
  let err = driver
    .try_send_gso(&client, &[&first, &second], server_addr, 0)
    .expect("zero segment must be reported")
    .expect_err("zero segment accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  // One segment delegates to the single-datagram fast path.
  let res = driver.try_send_gso(&client, &[&first[..]], server_addr, 8);
  assert_eq!(
    res
      .expect("single segment must not block")
      .expect("single segment failed"),
    8
  );
  let got = drain_batch(&driver, &server, 8, client_addr);
  assert_eq!(got[0].0.as_slice(), first.as_slice());

  // A batch larger than one IP packet must split into several sendmsg windows
  // instead of failing with EMSGSIZE.
  set_opt_int(
    client.raw_fd(),
    libc::SOL_SOCKET,
    libc::SO_SNDBUF,
    512 * 1024,
  );
  set_opt_int(
    server.raw_fd(),
    libc::SOL_SOCKET,
    libc::SO_RCVBUF,
    512 * 1024,
  );
  // 64 segments of 1400 bytes is 89_600 bytes, well above the IPv4 cap.
  let big_seg = 1400usize;
  let big_len = big_seg * 64;
  let big: Vec<u8> = (0..big_len).map(|i| (i % 251) as u8).collect();
  let (res, buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, big.clone(), server_addr, big_seg as u16),
  );
  assert_eq!(res.expect("large gso send failed"), big_len);
  assert_eq!(buf, big);
  let got = drain_batch(&driver, &server, big.len(), client_addr);
  let joined: Vec<u8> = got
    .iter()
    .flat_map(|(data, _)| data.iter().copied())
    .collect();
  assert_eq!(joined, big, "large gso payload was corrupted");

  // The vectored path advances one window per call until the batch lands.
  let mut sent = 0usize;
  let deadline = Instant::now() + OP_TIMEOUT;
  while sent < big.len() {
    let rest: Vec<&[u8]> = big[sent..].chunks(big_seg).collect();
    match driver.try_send_gso(&client, &rest, server_addr, big_seg as u16) {
      Some(Ok(n)) => {
        assert!(n > 0, "vectored gso made no progress");
        sent += n;
      }
      Some(Err(err)) => panic!("vectored gso failed: {err}"),
      None => {
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
        assert!(Instant::now() < deadline, "vectored gso never drained");
      }
    }
  }
  assert_eq!(sent, big.len());
  let got = drain_batch(&driver, &server, big.len(), client_addr);
  let joined: Vec<u8> = got
    .iter()
    .flat_map(|(data, _)| data.iter().copied())
    .collect();
  assert_eq!(joined, big, "vectored large gso payload was corrupted");

  // IPv6 spends 20 more header bytes, so its payload budget is 65_487 bytes.
  if let Some((server6, server6_addr)) = bound_v6(&driver) {
    let (client6, client6_addr) =
      bound_v6(&driver).expect("IPv6 loopback became unavailable between binds");
    driver
      .set_gro(&server6, true)
      .expect("v6 gro request must be accepted");
    let seg_max6 = driver.gso_max_seg(&client6);
    assert!(
      seg_max6 == 1 || seg_max6 == 65_487,
      "unexpected v6 segment max {seg_max6}"
    );
    set_opt_int(
      client6.raw_fd(),
      libc::SOL_SOCKET,
      libc::SO_SNDBUF,
      512 * 1024,
    );
    set_opt_int(
      server6.raw_fd(),
      libc::SOL_SOCKET,
      libc::SO_RCVBUF,
      512 * 1024,
    );
    let big6: Vec<u8> = (0..big_len).map(|i| (i % 239) as u8).collect();
    let (res, buf) = block_on(
      &driver,
      driver.udp_send_gso(&client6, big6.clone(), server6_addr, big_seg as u16),
    );
    assert_eq!(res.expect("v6 large gso send failed"), big_len);
    assert_eq!(buf, big6);
    let got = drain_batch(&driver, &server6, big6.len(), client6_addr);
    let joined: Vec<u8> = got
      .iter()
      .flat_map(|(data, _)| data.iter().copied())
      .collect();
    assert_eq!(joined, big6, "v6 large gso payload was corrupted");
    block_on(&driver, driver.sock_close(client6)).expect("v6 client close failed");
    block_on(&driver, driver.sock_close(server6)).expect("v6 server close failed");
  }

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[path = "udp/ext.rs"]
mod ext;
