//! Datagram coverage of the mock backend: batching, metadata, connection
//! filtering and injected buffer exhaustion.

use std::{
  io::ErrorKind,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr},
};

use hio_mock::{ChaosCfg, MockDriver, is_enobufs};
use hio_trait::{
  DriverCfg, ErrorKind as HioTraitErrorKind, IoBuf, IoBufMut, IoSliceMutRaw, IoSliceRaw, NetDriver,
  NetExtDriver, SetLen, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};

use super::{
  block_on,
  common::{PORT_ANY, loopback, open_sock, udp_endpoint},
};

/// Batch of datagrams sent together.
struct PktBatch {
  pkt_li: Vec<(Vec<u8>, SocketAddr)>,
}

// SAFETY: every datagram is decomposed with `IoBuf::into_raw`, its token stays in
// `Raw`, and `from_raw_batch` rebuilds the container from exactly those tokens.
unsafe impl UdpBatch for PktBatch {
  type Raw = Vec<(<Vec<u8> as IoBuf>::Raw, SocketAddr)>;

  fn batch_len(&self) -> usize {
    self.pkt_li.len()
  }

  fn batch_cap(&self) -> usize {
    self.pkt_li.capacity()
  }

  fn into_raw_batch(
    mut self,
    slice_li: &mut [IoSliceRaw],
    addr_li: &mut [SocketAddr],
  ) -> (Self::Raw, usize) {
    let limit = self.pkt_li.len().min(slice_li.len()).min(addr_li.len());
    let mut raw_li = Vec::with_capacity(limit);
    for (slot, (buf, addr)) in self.pkt_li.drain(..).enumerate() {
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
    let pkt_li = raw
      .into_iter()
      .map(|(item, addr)| {
        // SAFETY: `item` came from one un-restored `into_raw` call.
        let buf = unsafe { <Vec<u8> as IoBuf>::from_raw(item) };
        (buf, addr)
      })
      .collect();
    Self { pkt_li }
  }
}

/// Batch of datagram slots filled by one receive.
struct PktBatchMut {
  slot_li: Vec<Vec<u8>>,
  meta_li: Vec<UdpPktMeta>,
}

// SAFETY: every slot is decomposed with `IoBufMut::into_raw_mut`, its token stays
// in `Raw`, `set_batch_len` keeps reported lengths inside each capacity, and
// `from_raw_mut_batch` rebuilds the container from exactly those tokens.
unsafe impl UdpBatchMut for PktBatchMut {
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

/// A zero-capacity receive is refused and leaves the datagram queued.
#[test]
fn udp_empty_cap_is_rejected_without_consuming() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, _client_addr) = udp_endpoint(&driver);
  for seq in [1u8, 2u8] {
    let (res, _) = block_on(&driver, driver.udp_send_to(&client, vec![seq], server_addr));
    assert_eq!(res.expect("udp send"), 1);
  }

  let (res, _buf) = block_on(&driver, driver.udp_recv_from(&server, Vec::<u8>::new()));
  assert_eq!(
    res.expect_err("an empty receive buffer must fail").kind(),
    ErrorKind::InvalidInput
  );

  let (res, _buf) = block_on(
    &driver,
    driver.udp_recv_meta_from(&server, Vec::<u8>::new()),
  );
  assert_eq!(
    res.expect_err("an empty metadata receive must fail").kind(),
    ErrorKind::InvalidInput
  );

  let err = driver
    .try_recv_from(&server, &mut [])
    .expect("a definite error, never WouldBlock")
    .expect_err("an empty try must fail before touching the queue");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let (res, buf) = block_on(&driver, driver.udp_recv_from(&server, vec![0u8; 4]));
  let (len, _) = res.expect("the first datagram is still queued");
  assert_eq!((len, buf[0]), (1, 1));
  let (res, buf) = block_on(&driver, driver.udp_recv_from(&server, vec![0u8; 4]));
  let (len, _) = res.expect("the second datagram is still queued");
  assert_eq!((len, buf[0]), (1, 2));
}

/// A batch with one empty used slot is refused and leaves every datagram queued.
///
/// The empty slot would consume a datagram without delivering it, so the whole
/// batch must fail before the queue is touched; both queued datagrams must
/// still be readable afterwards, in order.
#[test]
fn udp_batch_empty_slot_is_rejected_without_consuming() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, _client_addr) = udp_endpoint(&driver);
  for seq in [1u8, 2u8] {
    let (res, _) = block_on(&driver, driver.udp_send_to(&client, vec![seq], server_addr));
    assert_eq!(res.expect("udp send"), 1);
  }

  let batch = PktBatchMut {
    slot_li: vec![vec![0u8; 1], Vec::new()],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  let err = res.expect_err("a batch with an empty slot must fail before the queue");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(
    batch.slot_li.len(),
    2,
    "the refused batch is handed back whole"
  );

  let mut first = [0u8; 1];
  let mut second = [];
  let mut buf_li = [&mut first[..], &mut second[..]];
  let mut meta_li = [UdpPktMeta {
    addr: loopback(PORT_ANY),
    len: 0,
    gso_seg: 0,
    ecn: 0,
    truncated: false,
  }; 2];
  let err = driver
    .try_recv_batch(&server, &mut buf_li, &mut meta_li)
    .expect("a definite error, never WouldBlock")
    .expect_err("a batch with an empty slot must fail before the queue");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  // Neither refusal consumed a datagram: a well-formed batch sees both.
  let batch = PktBatchMut {
    slot_li: vec![vec![0u8; 1]; 2],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("both datagrams are still queued"), 2);
  assert_eq!(batch.slot_li[0][0], 1, "datagrams arrive in order");
  assert_eq!(batch.slot_li[1][0], 2, "datagrams arrive in order");
}

#[test]
fn udp_async_roundtrip() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, client_addr) = udp_endpoint(&driver);
  driver
    .udp_connect(&client, server_addr)
    .expect("udp connect");
  assert_eq!(driver.gso_max_seg(&client), 1472);
  driver.set_gro(&client, true).expect("set gro");
  driver.set_tos_ecn(&client, 1).expect("set tos");
  assert_eq!(
    driver.udp_local_addr(&server).expect("server local"),
    server_addr
  );

  let (res, buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"ping".to_vec(), server_addr),
  );
  assert_eq!(res.expect("udp send"), 4);
  assert_eq!(buf.as_slice(), b"ping");

  let (res, buf) = block_on(&driver, driver.udp_recv_from(&server, vec![0u8; 16]));
  let (len, src) = res.expect("udp recv");
  assert_eq!(len, 4);
  assert_eq!(src, client_addr);
  assert_eq!(&buf[..4], b"ping");

  let batch = PktBatch {
    pkt_li: vec![(b"aa".to_vec(), server_addr), (b"bb".to_vec(), server_addr)],
  };
  let (res, _batch) = block_on(&driver, driver.udp_send_batch(&client, batch));
  assert_eq!(res.expect("udp send batch"), 2);

  let batch = PktBatchMut {
    slot_li: vec![vec![0u8; 16], vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("udp recv batch"), 2);
  assert_eq!(batch.meta_li[0].len, 2);
  assert_eq!(batch.slot_li[0].as_slice(), b"aa");
  assert_eq!(batch.slot_li[1].as_slice(), b"bb");

  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, b"gso-data".to_vec(), server_addr, 4),
  );
  assert_eq!(res.expect("udp gso"), 8);

  let batch = PktBatchMut {
    slot_li: vec![vec![0u8; 8], vec![0u8; 8]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("gso recv"), 2);
  assert_eq!(batch.meta_li[0].gso_seg, 4);
  assert_eq!(batch.slot_li[0].as_slice(), b"gso-");
  assert_eq!(batch.slot_li[1].as_slice(), b"data");
}

#[test]
fn udp_max_dgram_rejects_an_oversized_send() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, _client_addr) = udp_endpoint(&driver);
  driver.set_udp_max_dgram(4);

  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"12345".to_vec(), server_addr),
  );
  assert_eq!(
    res.expect_err("an oversized datagram is rejected").kind(),
    HioTraitErrorKind::MessageTooLong
  );
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"1234".to_vec(), server_addr),
  );
  assert_eq!(res.expect("a datagram at the limit passes"), 4);
  let (res, _buf) = block_on(&driver, driver.udp_recv_from(&server, vec![0_u8; 8]));
  assert_eq!(res.expect("the bounded datagram arrives").0, 4);
}

#[test]
fn udp_connect_autobinds_and_receives_from_peer() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let client = open_sock(&driver, SockType::Dgram);

  // Kernel `connect(2)` allocates a loopback port on an unbound datagram socket.
  driver
    .udp_connect(&client, server_addr)
    .expect("udp connect");
  let local = driver
    .udp_local_addr(&client)
    .expect("a connected socket is bound");
  assert!(local.ip().is_loopback(), "autobind stays on loopback");
  assert_ne!(local.port(), 0, "autobind assigns a port");

  // A peer push reaches the connected socket without a prior send.
  driver
    .try_send_to(&server, b"hi", local)
    .expect("try send reports a result")
    .expect("try send");
  assert_eq!(driver.sock_fionread(&client).expect("fionread"), 2);
  let (res, buf) = block_on(&driver, driver.udp_recv_connected(&client, vec![0u8; 8]));
  assert_eq!(res.expect("connected recv"), 2);
  assert_eq!(&buf[..2], b"hi");
}

#[test]
fn udp_connect_rejects_a_mismatched_family() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let client = open_sock(&driver, SockType::Dgram);

  // The kernel validates the family before it autobinds, so the rejected
  // connect leaves the socket unbound.
  let err = driver
    .udp_connect(&client, SocketAddr::from((Ipv6Addr::LOCALHOST, 9)))
    .expect_err("a v4 socket cannot connect to v6");
  assert_eq!(err.kind(), HioTraitErrorKind::InvalidInput);
  assert_eq!(
    driver
      .udp_local_addr(&client)
      .expect_err("a rejected connect does not autobind")
      .kind(),
    ErrorKind::NotConnected
  );
  assert!(
    driver
      .try_send_connected(&client, b"x")
      .expect("try send reports a result")
      .is_err(),
    "the rejected connect records no peer"
  );

  driver
    .udp_connect(&client, loopback(9))
    .expect("a matching family connects");
  let local = driver
    .udp_local_addr(&client)
    .expect("a successful connect autobinds");
  assert!(local.ip().is_loopback());
  assert_ne!(local.port(), 0);
}

#[test]
fn udp_connect_keeps_queued_datagrams_and_filters_later_foreign_ones() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, client_addr) = udp_endpoint(&driver);
  let (other, other_addr) = udp_endpoint(&driver);

  // `connect(2)` keeps datagrams already queued, so the pre-connect `junk`
  // stays readable through every receive entry point.
  driver
    .try_send_to(&other, b"junk", client_addr)
    .expect("try send reports a result")
    .expect("try send");
  driver
    .udp_connect(&client, server_addr)
    .expect("udp connect");
  assert_eq!(
    driver.sock_fionread(&client).expect("fionread"),
    4,
    "the pre-connect datagram stays queued"
  );

  let mut first = [0u8; 8];
  let (got, sender) = {
    let mut buf_li: [&mut [u8]; 1] = [&mut first];
    let mut meta_li = [UdpPktMeta {
      addr: loopback(PORT_ANY),
      len: 0,
      gso_seg: 0,
      ecn: 0,
      truncated: false,
    }; 1];
    let cnt = driver
      .try_recv_batch(&client, &mut buf_li, &mut meta_li)
      .expect("batch reports a result")
      .expect("batch");
    (cnt, meta_li[0].addr)
  };
  assert_eq!(got, 1, "the pre-connect datagram is delivered");
  assert_eq!(&first[..4], b"junk");
  assert_eq!(sender, other_addr, "the sender is reported");

  driver
    .try_send_to(&server, b"pong", client_addr)
    .expect("try send reports a result")
    .expect("try send");
  let (res, buf) = block_on(&driver, driver.udp_recv_connected(&client, vec![0u8; 8]));
  assert_eq!(res.expect("connected recv"), 4);
  assert_eq!(&buf[..4], b"pong");

  driver
    .try_send_to(&server, b"yo", client_addr)
    .expect("try send reports a result")
    .expect("try send");
  let mut buf = [0u8; 8];
  assert_eq!(
    driver
      .try_recv_connected(&client, &mut buf)
      .expect("try recv reports a result")
      .expect("try recv"),
    2
  );
  assert_eq!(&buf[..2], b"yo");

  // A datagram from another sender that arrives after `connect` is filtered at
  // input, so no receive entry point observes it.
  driver
    .try_send_to(&other, b"late", client_addr)
    .expect("try send reports a result")
    .expect("try send");
  assert!(driver.try_recv_connected(&client, &mut buf).is_none());
  let mut late = [0u8; 8];
  let mut late_li: [&mut [u8]; 1] = [&mut late];
  let mut late_meta = [UdpPktMeta {
    addr: loopback(PORT_ANY),
    len: 0,
    gso_seg: 0,
    ecn: 0,
    truncated: false,
  }; 1];
  assert!(
    driver
      .try_recv_batch(&client, &mut late_li, &mut late_meta)
      .is_none(),
    "a batch on a connected socket sees no late foreign datagram"
  );
  assert_eq!(
    driver.sock_fionread(&client).expect("fionread"),
    0,
    "the filtered datagram never entered the queue"
  );

  driver
    .try_send_to(&server, b"ping", client_addr)
    .expect("try send reports a result")
    .expect("try send");
  let (res, buf) = block_on(&driver, driver.udp_recv_connected(&client, vec![0u8; 8]));
  assert_eq!(res.expect("connected recv after filter"), 4);
  assert_eq!(&buf[..4], b"ping");
}

#[test]
fn udp_batch_marks_a_trimmed_datagram() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, _client_addr) = udp_endpoint(&driver);
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"abcdef".to_vec(), server_addr),
  );
  res.expect("udp send");

  // A slot smaller than the datagram keeps the prefix the kernel could copy and
  // reports that the rest was trimmed.
  let batch = PktBatchMut {
    slot_li: vec![vec![0u8; 4]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("udp recv"), 1);
  assert_eq!(batch.slot_li[0].as_slice(), b"abcd");
  assert_eq!(batch.meta_li[0].len, 4);
  assert!(batch.meta_li[0].truncated);
}

#[test]
fn udp_single_recv_meta_matches_batch() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, client_addr) = udp_endpoint(&driver);
  driver.set_tos_ecn(&client, 2).expect("set tos");

  // A datagram larger than the destination is trimmed to its capacity: the
  // single-shot metadata must agree with the batch path.
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"abcdef".to_vec(), server_addr),
  );
  res.expect("udp send");
  let (res, buf) = block_on(&driver, driver.udp_recv_meta_from(&server, vec![0u8; 4]));
  let meta = res.expect("udp meta recv");
  assert_eq!(buf[..meta.len], b"abcd"[..]);
  assert_eq!(meta.len, 4);
  assert_eq!(meta.addr, client_addr);
  assert_eq!(meta.ecn, 2);
  assert_eq!(meta.gso_seg, 0);
  assert!(meta.truncated);

  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"abcdef".to_vec(), server_addr),
  );
  res.expect("udp resend");
  let batch = PktBatchMut {
    slot_li: vec![vec![0u8; 4]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("udp batch recv"), 1);
  assert_eq!(batch.meta_li[0].len, meta.len);
  assert_eq!(batch.meta_li[0].addr, meta.addr);
  assert_eq!(batch.meta_li[0].ecn, meta.ecn);
  assert_eq!(batch.meta_li[0].gso_seg, meta.gso_seg);
  assert_eq!(batch.meta_li[0].truncated, meta.truncated);

  // A coalesced send keeps its segment size through both receive paths.
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, b"gso-data".to_vec(), server_addr, 4),
  );
  res.expect("udp gso send");
  let (res, buf) = block_on(&driver, driver.udp_recv_meta_from(&server, vec![0u8; 8]));
  let gso = res.expect("gso meta recv");
  assert_eq!(buf[..gso.len], b"gso-"[..]);
  assert_eq!(gso.len, 4);
  assert_eq!(gso.gso_seg, 4);
  assert!(!gso.truncated);

  // A fresh coalesced send feeds the batch path so both paths see the same
  // segment layout.
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_gso(&client, b"gso-data".to_vec(), server_addr, 4),
  );
  res.expect("udp gso resend");
  let batch = PktBatchMut {
    slot_li: vec![vec![0u8; 8], vec![0u8; 8]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("gso batch recv"), 2);
  assert_eq!(batch.meta_li[0].gso_seg, gso.gso_seg);
  assert_eq!(batch.meta_li[0].len, gso.len);
  assert_eq!(batch.meta_li[0].truncated, gso.truncated);
}

#[test]
fn udp_managed_recv_sees_the_injected_exhaustion() {
  let (driver, _wake) =
    MockDriver::with_chaos(&DriverCfg::new(), ChaosCfg::new(11).with_enobufs_pct(100))
      .expect("new driver");
  let (server, _server_addr) = udp_endpoint(&driver);
  let pool = driver.buf_pool_new(2, 32).expect("buffer pool");

  // The default managed receive reaches the pool through `buf_acquire`, which
  // must apply the same exhaustion fault as the other managed paths.
  let err = block_on(&driver, driver.udp_recv_managed_from(&server, &pool))
    .expect_err("injected exhaustion must fail the managed receive");
  assert!(is_enobufs(&err));
  assert_eq!(driver.chaos_stat().enobufs_cnt, 1);
  assert_eq!(pool.free_cnt(), 2);
}

#[test]
fn udp_empty_batch_leaves_the_socket_unbound() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let sock = open_sock(&driver, SockType::Dgram);
  assert!(driver.udp_local_addr(&sock).is_err(), "opened unbound");

  let cnt = driver
    .try_send_batch(&sock, &[], &[])
    .expect("empty batch reports a result")
    .expect("empty batch");
  assert_eq!(cnt, 0);
  assert!(
    driver.udp_local_addr(&sock).is_err(),
    "try batch left it unbound"
  );

  let batch = PktBatch { pkt_li: Vec::new() };
  let (res, _batch) = block_on(&driver, driver.udp_send_batch(&sock, batch));
  assert_eq!(res.expect("empty async batch"), 0);
  assert!(
    driver.udp_local_addr(&sock).is_err(),
    "async batch left it unbound"
  );
}

#[test]
fn udp_try_roundtrip() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (server, server_addr) = udp_endpoint(&driver);
  let (client, _client_addr) = udp_endpoint(&driver);

  let mut buf = [0u8; 16];
  assert!(driver.try_recv_from(&server, &mut buf).is_none());

  let sent = driver
    .try_send_to(&client, b"xy", server_addr)
    .expect("try send reports a result")
    .expect("try send");
  assert_eq!(sent, 2);
  let (len, _src) = driver
    .try_recv_from(&server, &mut buf)
    .expect("try recv reports a result")
    .expect("try recv");
  assert_eq!(len, 2);
  assert_eq!(&buf[..2], b"xy");
  assert!(driver.try_recv_from(&server, &mut buf).is_none());

  driver
    .try_send_to(&client, b"a1", server_addr)
    .expect("try send")
    .expect("try send result");
  driver
    .try_send_to(&client, b"b2", server_addr)
    .expect("try send")
    .expect("try send result");

  let mut slot_a = [0u8; 8];
  let mut slot_b = [0u8; 8];
  let mut head_li: [&mut [u8]; 2] = [&mut slot_a, &mut slot_b];
  let mut meta_li = [UdpPktMeta {
    addr: loopback(PORT_ANY),
    len: 0,
    gso_seg: 0,
    ecn: 0,
    truncated: false,
  }; 2];
  let cnt = driver
    .try_recv_batch(&server, &mut head_li, &mut meta_li)
    .expect("try recv batch reports a result")
    .expect("try recv batch");
  assert_eq!(cnt, 2);
  assert_eq!(&slot_a[..2], b"a1");
  assert_eq!(&slot_b[..2], b"b2");

  let pkt_li: [&[u8]; 2] = [&b"aa"[..], &b"bb"[..]];
  let cnt = driver
    .try_send_batch(&client, &pkt_li, &[server_addr])
    .expect("broadcast reports a result")
    .expect("broadcast");
  assert_eq!(cnt, 2);
  let cnt = driver
    .try_send_batch(&client, &pkt_li, &[server_addr, server_addr])
    .expect("paired reports a result")
    .expect("paired");
  assert_eq!(cnt, 2);
  let err = driver
    .try_send_batch(&client, &pkt_li, &[])
    .expect("empty address list reports a result")
    .expect_err("an empty address list is rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let seg_li: [&[u8]; 2] = [&b"ab"[..], &b"cd"[..]];
  let bytes = driver
    .try_send_gso(&client, &seg_li, server_addr, 2)
    .expect("try gso reports a result")
    .expect("try gso");
  assert_eq!(bytes, 4);
}

#[test]
fn udp_bind_conflict_uses_wildcard_matching() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let wild = open_sock(&driver, SockType::Dgram);
  driver
    .udp_bind(&wild, SocketAddr::from((Ipv4Addr::UNSPECIFIED, PORT_ANY)))
    .expect("bind wildcard");
  let port = driver
    .udp_local_addr(&wild)
    .expect("wildcard address")
    .port();
  let lo = open_sock(&driver, SockType::Dgram);
  let err = driver
    .udp_bind(&lo, loopback(port))
    .expect_err("wildcard covers loopback");
  assert_eq!(err.kind(), ErrorKind::AddrInUse);
}
