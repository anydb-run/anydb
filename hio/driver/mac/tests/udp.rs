#![cfg(all(target_os = "macos", feature = "udp"))]

//! Integration tests of the macOS datagram layer.
//!
//! Each test runs one driver on one thread and drives it with a real waker: a
//! pending operation parks inside `submit_wait`, and the readiness event
//! collected by `kevent64` wakes the very task that is waiting.
//!
//! The suite pins the observable contracts: loopback datagrams round-trip over
//! IPv4 and IPv6 with the source address intact, 64-datagram batches move
//! without loss, the non-blocking paths report an empty socket as `None` and
//! drain a queued burst at once, segmentation offload splits each segment into
//! its own datagram, the traffic-class byte reaches the peer, cancelled futures
//! leak neither descriptors nor allocations, and a process without the private
//! `recvmsg_x`/`sendmsg_x` symbols still moves batches through the per-message
//! fallback.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the test re-launches itself as a child process to check the missing-symbol fallback"
)]
use std::{
  env, io,
  io::ErrorKind,
  mem::{size_of, take},
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, UdpSocket},
  process::Command,
  rc::Rc,
  time::{Duration, Instant},
};

use hio_mac::{MacDriver, MacWake};
use hio_trait::{
  Domain, DriverCfg, IoBuf, IoBufMut, IoDriver, IoError, IoSliceMutRaw, IoSliceRaw, NetDriver,
  NetStdDriver, SetLen, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};

#[path = "support/net.rs"]
mod net;
mod support;

use net::{TEST_TIMEOUT, block_on, poll_once};
use support::{open_fd_cnt, process_guard};

/// Socket handle of the macOS driver.
type Sock = <MacDriver as NetDriver>::Sock;

/// Sleep slice used between completion polls of the non-blocking helpers.
const WAIT_SLICE: Duration = Duration::from_millis(20);

/// Datagrams moved by one batch in the tests.
const BATCH_CNT: usize = 64;

/// Writable bytes offered to every receive slot.
const SLOT_LEN: usize = 2048;

/// Send or receive buffer that leaves no room for a whole burst.
const TIGHT_BUF: usize = 1024;

/// Batches a burst probe pushes through a tight send buffer.
const PRESSURE_PROBE_CNT: usize = 64;

/// Writable bytes of the undersized slot in the truncation case.
const TINY_SLOT: usize = 32;

/// Payload length that overflows one tiny slot.
const BIG_PKT_LEN: usize = 128;

/// Environment variable that forces the per-message fallback.
const FALLBACK_ENV: &str = "HIO_MAC_UDP_NO_MSG_X";

/// Metadata value used to fill unused batch slots.
const EMPTY_META: UdpPktMeta = UdpPktMeta {
  addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};

/// Sets one integer socket option on a raw descriptor.
fn set_buf(fd: libc::c_int, opt: libc::c_int, size: libc::c_int) {
  // SAFETY: `size` is a live `c_int`, and the kernel reads exactly one `c_int`
  // for these buffer options.
  let res = unsafe {
    libc::setsockopt(
      fd,
      libc::SOL_SOCKET,
      opt,
      (&raw const size).cast::<libc::c_void>(),
      size_of::<libc::c_int>() as libc::socklen_t,
    )
  };
  assert_eq!(res, 0, "setsockopt {opt} failed");
}

/// Creates one driver and its wake handle.
fn new_driver() -> (Rc<MacDriver>, MacWake) {
  MacDriver::new(&DriverCfg::new()).expect("create the macOS driver")
}

/// Opens and adopts one datagram socket.
fn open_dgram(driver: &MacDriver, domain: Domain, cfg: &SockCfg) -> Sock {
  let unbound = driver
    .sock_open(domain, SockType::Dgram, cfg)
    .expect("open the datagram socket");
  driver
    .sock_adopt(unbound)
    .expect("adopt the datagram socket")
}

/// Binds one IPv4 datagram socket to an ephemeral loopback port.
fn bound_v4(driver: &MacDriver) -> (Sock, SocketAddr) {
  let sock = open_dgram(driver, Domain::V4, &SockCfg::new());
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("loopback address");
  driver
    .udp_bind(&sock, addr)
    .expect("bind the datagram socket");
  let local = driver
    .udp_local_addr(&sock)
    .expect("read the bound address");
  (sock, local)
}

/// Binds one IPv6 datagram socket, or reports that loopback is unavailable.
fn bound_v6(driver: &MacDriver) -> Option<(Sock, SocketAddr)> {
  bound_v6_mode(driver, true, "[::1]:0")
}

/// Binds one dual-stack IPv6 datagram socket, or reports that it is unavailable.
fn bound_v6_dual(driver: &MacDriver) -> Option<(Sock, SocketAddr)> {
  bound_v6_mode(driver, false, "[::]:0")
}

/// Binds one IPv6 datagram socket with the requested `v6_only` mode at `bind`.
fn bound_v6_mode(driver: &MacDriver, v6_only: bool, bind: &str) -> Option<(Sock, SocketAddr)> {
  let cfg = SockCfg::new().with_v6_only(Some(v6_only));
  let unbound = match driver.sock_open(Domain::V6, SockType::Dgram, &cfg) {
    Ok(unbound) => unbound,
    Err(err) if err.raw_os_error() == Some(libc::EAFNOSUPPORT) => {
      eprintln!("skipping IPv6 case: {err}");
      return None;
    }
    Err(err) => panic!("open the IPv6 socket: {err}"),
  };
  let sock = driver.sock_adopt(unbound).expect("adopt the IPv6 socket");
  let addr: SocketAddr = bind.parse().expect("IPv6 bind address");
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
    Err(err) => panic!("bind the IPv6 socket: {err}"),
  }
  let local = driver
    .udp_local_addr(&sock)
    .expect("read the IPv6 bound address");
  Some((sock, local))
}

/// Runs the test named `name` again in a child that forces the per-message path.
fn run_fallback_child(name: &str) {
  let exe = env::current_exe().expect("locate the test binary");
  let status = Command::new(exe)
    .args(["--exact", name, "--nocapture"])
    .env(FALLBACK_ENV, "1")
    .status()
    .expect("spawn the fallback child");
  assert!(status.success(), "the per-message fallback child failed");
}

/// Blocks until the kernel reports `fd` as readable.
fn wait_readable(fd: libc::c_int) {
  let mut pfd = libc::pollfd {
    fd,
    events: libc::POLLIN,
    revents: 0,
  };
  loop {
    // SAFETY: `pfd` names one live descriptor and one poll entry, and the call
    // only reads its readiness.
    let ready = unsafe { libc::poll(&raw mut pfd, 1, TEST_TIMEOUT.as_millis() as libc::c_int) };
    if ready > 0 {
      return;
    }
    if ready == 0 {
      panic!("the datagram never became readable");
    }
    let err = IoError::from(io::Error::last_os_error());
    assert!(
      err.kind() == io::ErrorKind::Interrupted,
      "poll the datagram readiness: {err}"
    );
    pfd.revents = 0;
  }
}

/// Reads and discards every datagram already queued on `sock`.
fn drain_queued(driver: &MacDriver, sock: &Sock) {
  let mut scratch = [0u8; SLOT_LEN];
  while let Some(Ok(_)) = driver.try_recv_from(sock, &mut scratch) {}
}

/// Receives exactly `want` datagrams through the asynchronous batch path.
fn drain_batch(driver: &MacDriver, wake: &MacWake, sock: &Sock, want: usize) -> Vec<Vec<u8>> {
  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut out = Vec::with_capacity(want);
  while out.len() < want {
    let batch = TestBatchMut {
      slot_li: (0..want - out.len()).map(|_| vec![0u8; SLOT_LEN]).collect(),
      meta_li: Vec::new(),
    };
    let (res, batch) = block_on(driver, wake, driver.udp_recv_batch(sock, batch));
    let n = res.expect("batch receive failed");
    assert!(n > 0, "batch receive made no progress");
    assert!(Instant::now() < deadline, "datagrams never arrived");
    for (slot, meta) in batch.slot_li.iter().zip(&batch.meta_li).take(n) {
      assert_eq!(meta.len, slot.len());
      out.push(slot[..meta.len].to_vec());
    }
  }
  out
}

/// Drains exactly `cnt` datagrams with the non-blocking batch path.
fn collect_try_batch(driver: &MacDriver, sock: &Sock, cnt: usize) -> Vec<(Vec<u8>, UdpPktMeta)> {
  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut out = Vec::with_capacity(cnt);
  while out.len() < cnt {
    let want = cnt - out.len();
    let mut slot_li: Vec<Vec<u8>> = (0..want).map(|_| vec![0u8; SLOT_LEN]).collect();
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
        assert!(Instant::now() < deadline, "batch drain never completed");
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
      }
    }
  }
  out
}

/// Retries one non-blocking receive until a datagram arrives.
fn try_recv_ready(driver: &MacDriver, sock: &Sock, buf: &mut [u8]) -> (usize, SocketAddr) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    match driver.try_recv_from(sock, buf) {
      Some(Ok(out)) => return out,
      Some(Err(err)) => panic!("try receive failed: {err}"),
      None => {
        assert!(Instant::now() < deadline, "datagram never arrived");
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
      }
    }
  }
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

// SAFETY: every slot is decomposed with `IoBufMut::into_raw_mut`, its token stays
// in `Raw`, `set_batch_len` keeps every reported length inside the matching
// capacity, and `from_raw_mut_batch` rebuilds the container from exactly those
// tokens.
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
fn udp_loopback_roundtrip() {
  let _guard = process_guard();
  let base = open_fd_cnt();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  assert!(server_addr.ip().is_loopback());
  assert_ne!(server_addr.port(), 0, "the bind must choose a port");

  let payload = b"macos udp".to_vec();
  let (res, buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, payload.clone(), server_addr),
  );
  assert_eq!(res.expect("send the payload"), payload.len());
  assert_eq!(buf, payload, "the send must hand the buffer back");
  let (res, buf) = block_on(&driver, &wake, driver.udp_recv_from(&server, vec![0u8; 64]));
  let (n, peer) = res.expect("receive the payload");
  assert_eq!(n, payload.len());
  assert_eq!(peer, client_addr, "the receive must report the source");
  assert_eq!(&buf[..n], payload.as_slice());

  // A zero-byte datagram is a valid datagram, not end of stream.
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, Vec::<u8>::new(), server_addr),
  );
  assert_eq!(res.expect("send the empty datagram"), 0);
  let (res, _buf) = block_on(&driver, &wake, driver.udp_recv_from(&server, vec![0u8; 8]));
  let (n, peer) = res.expect("receive the empty datagram");
  assert_eq!(n, 0);
  assert_eq!(peer, client_addr);

  // A connected socket keeps its local address readable and its sends working.
  driver
    .udp_connect(&client, server_addr)
    .expect("connect the datagram socket");
  assert_eq!(
    driver
      .udp_local_addr(&client)
      .expect("read the connected local address"),
    client_addr
  );
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"after".to_vec(), server_addr),
  );
  assert_eq!(res.expect("send from the connected socket"), 5);
  let (res, buf) = block_on(&driver, &wake, driver.udp_recv_from(&server, vec![0u8; 8]));
  let (n, peer) = res.expect("receive from the unconnected peer");
  assert_eq!(&buf[..n], b"after".as_slice());
  assert_eq!(peer, client_addr);

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");

  if let Some((server6, server6_addr)) = bound_v6(&driver) {
    let (client6, client6_addr) =
      bound_v6(&driver).expect("IPv6 loopback became unavailable between binds");
    let (res, _buf) = block_on(
      &driver,
      &wake,
      driver.udp_send_to(&client6, b"v6".to_vec(), server6_addr),
    );
    assert_eq!(res.expect("send over IPv6"), 2);
    let (res, buf) = block_on(&driver, &wake, driver.udp_recv_from(&server6, vec![0u8; 8]));
    let (n, peer) = res.expect("receive over IPv6");
    assert_eq!(&buf[..n], b"v6".as_slice());
    assert_eq!(peer, client6_addr);
    driver
      .udp_connect(&client6, server6_addr)
      .expect("connect the IPv6 socket");
    assert_eq!(
      driver
        .udp_local_addr(&client6)
        .expect("read the IPv6 local address"),
      client6_addr
    );
    block_on(&driver, &wake, driver.sock_close(client6)).expect("close the IPv6 client");
    block_on(&driver, &wake, driver.sock_close(server6)).expect("close the IPv6 server");
  }

  drop(wake);
  drop(driver);
  assert_eq!(open_fd_cnt(), base, "descriptors leaked");
}

#[test]
fn udp_batch_64_lossless() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  set_buf(server.raw_fd(), libc::SO_RCVBUF, 1 << 20);

  let payload_li: Vec<Vec<u8>> = (0..BATCH_CNT).map(|i| vec![i as u8; 8 + i % 9]).collect();
  let batch = TestBatch {
    pkt_li: payload_li.clone(),
    addr_li: vec![server_addr; BATCH_CNT],
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_send_batch(&client, batch));
  assert_eq!(res.expect("batch send failed"), BATCH_CNT);
  assert_eq!(
    batch.pkt_li.len(),
    BATCH_CNT,
    "the batch must come back intact"
  );

  let mut seen_li = Vec::with_capacity(BATCH_CNT);
  while seen_li.len() < BATCH_CNT {
    let batch = TestBatchMut {
      slot_li: (0..BATCH_CNT).map(|_| vec![0u8; 64]).collect(),
      meta_li: Vec::new(),
    };
    let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
    let n = res.expect("batch receive failed");
    assert!(n > 0, "batch receive made no progress");
    for (slot, meta) in batch.slot_li.iter().zip(&batch.meta_li).take(n) {
      assert_eq!(meta.addr, client_addr, "batch receive lost the source");
      seen_li.push(slot[..meta.len].to_vec());
    }
  }
  let mut want = payload_li;
  want.sort();
  seen_li.sort();
  assert_eq!(seen_li, want, "batch payloads were lost or corrupted");

  // Broadcast mode: one destination receives the whole burst in send order.
  let pkt_li: Vec<Vec<u8>> = (0..BATCH_CNT).map(|i| vec![i as u8; 4]).collect();
  let pkt_ref_li: Vec<&[u8]> = pkt_li.iter().map(Vec::as_slice).collect();
  let res = driver.try_send_batch(&client, &pkt_ref_li, &[server_addr]);
  assert_eq!(
    res
      .expect("broadcast must not block")
      .expect("broadcast failed"),
    BATCH_CNT
  );
  let drained = collect_try_batch(&driver, &server, BATCH_CNT);
  for (i, (data, meta)) in drained.iter().enumerate() {
    assert_eq!(meta.len, 4);
    assert_eq!(meta.addr, client_addr);
    assert_eq!(data.as_slice(), [i as u8; 4].as_slice());
  }

  // An empty batch sends nothing, whether the destination list is empty or not.
  let res = driver.try_send_batch(&client, &[], &[]);
  assert_eq!(
    res
      .expect("the empty batch must not block")
      .expect("the empty batch failed"),
    0
  );
  let res = driver.try_send_batch(&client, &[], &[server_addr]);
  assert_eq!(
    res
      .expect("the empty packet list must not block")
      .expect("the empty packet list failed"),
    0
  );
  let empty = TestBatch {
    pkt_li: Vec::new(),
    addr_li: Vec::new(),
  };
  let (res, _batch) = block_on(&driver, &wake, driver.udp_send_batch(&client, empty));
  assert_eq!(res.expect("the empty batch send failed"), 0);

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
}

#[test]
fn udp_connected_batch_peer() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (other, other_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  driver
    .udp_connect(&client, server_addr)
    .expect("connect the datagram socket");

  // A burst to the connected peer is accepted by the batched fast path.
  let pkt_li: [&[u8]; 3] = [b"a", b"bb", b"ccc"];
  let res = driver.try_send_batch(&client, &pkt_li, &[server_addr]);
  assert_eq!(
    res
      .expect("a peer burst must not block")
      .expect("a peer burst failed"),
    3
  );
  let got: Vec<Vec<u8>> = collect_try_batch(&driver, &server, 3)
    .into_iter()
    .map(|(data, _meta)| data)
    .collect();
  assert_eq!(got, vec![b"a".to_vec(), b"bb".to_vec(), b"ccc".to_vec()]);

  // XNU ignores header addresses on the batched fast path of a connected socket,
  // so a different destination is rejected instead of reaching the peer.
  let err = driver
    .try_send_batch(&client, &pkt_li, &[other_addr])
    .expect("a mismatched burst must report an error")
    .expect_err("a mismatched burst was accepted");
  assert_eq!(err.raw_os_error(), Some(libc::EISCONN));
  let addr_li = [server_addr, other_addr];
  let mixed_li: [&[u8]; 2] = [b"x", b"y"];
  let err = driver
    .try_send_batch(&client, &mixed_li, &addr_li)
    .expect("a mixed burst must report an error")
    .expect_err("a mixed burst was accepted");
  assert_eq!(err.raw_os_error(), Some(libc::EISCONN));
  let err = driver
    .try_send_to(&client, b"x", other_addr)
    .expect("a mismatched send must report an error")
    .expect_err("a mismatched send was accepted");
  assert_eq!(err.raw_os_error(), Some(libc::EISCONN));
  let err = driver
    .try_send_gso(&client, &[b"x".as_slice()], other_addr, 1)
    .expect("a mismatched segmented send must report an error")
    .expect_err("a mismatched segmented send was accepted");
  assert_eq!(err.raw_os_error(), Some(libc::EISCONN));

  // The connected peer still receives a segmented send.
  let payload = b"split".to_vec();
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, payload.clone(), server_addr, 2),
  );
  assert_eq!(res.expect("a peer segmented send failed"), payload.len());
  let got = drain_batch(&driver, &wake, &server, 3);
  assert_eq!(got.concat(), payload);

  // The asynchronous single send reports the same mismatch.
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"x".to_vec(), other_addr),
  );
  assert_eq!(
    res
      .expect_err("a mismatched asynchronous send was accepted")
      .raw_os_error(),
    Some(libc::EISCONN)
  );

  // None of the rejected attempts reached the other socket.
  let mut scratch = [0u8; 8];
  assert!(driver.try_recv_from(&other, &mut scratch).is_none());

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(other)).expect("close the other socket");
}

#[test]
fn udp_batch_without_msg_x() {
  // The parent starts a child with the fallback enabled, so the per-message
  // `recvmsg`/`sendmsg` path runs even on a kernel that offers the batched calls.
  if env::var_os(FALLBACK_ENV).is_some() {
    fallback::fallback_roundtrip();
    return;
  }
  run_fallback_child("udp_batch_without_msg_x");
}

#[test]
fn udp_recv_batch_truncates_oversized() {
  // Both receive implementations must bound the length by the slot capacity.
  fallback::truncated_datagram_case();
  if env::var_os(FALLBACK_ENV).is_none() {
    run_fallback_child("udp_recv_batch_truncates_oversized");
  }
}

#[test]
fn udp_shutdown_read_batch_eof() {
  fallback::shutdown_read_case();
  if env::var_os(FALLBACK_ENV).is_none() {
    run_fallback_child("udp_shutdown_read_batch_eof");
  }
}

#[test]
fn udp_connected_send_eisconn() {
  fallback::connected_mismatch_case();
  if env::var_os(FALLBACK_ENV).is_none() {
    run_fallback_child("udp_connected_send_eisconn");
  }
}

#[path = "udp/ext.rs"]
mod ext;
#[path = "udp/fallback.rs"]
mod fallback;
