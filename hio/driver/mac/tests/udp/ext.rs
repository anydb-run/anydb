//! Extended macOS UDP fast-path, GSO, tuning, cancel and dual-stack tests.

use super::*;

#[test]
fn udp_try_fast_path() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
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

  // A queued datagram drains without waiting.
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
  assert_eq!(&buf[..n], b"fast".as_slice());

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
    res
      .expect("paired mode must not block")
      .expect("paired send failed"),
    6
  );
  let first: Vec<Vec<u8>> = collect_try_batch(&driver, &server, 3)
    .into_iter()
    .map(|(data, _meta)| data)
    .collect();
  let second: Vec<Vec<u8>> = collect_try_batch(&driver, &server_b, 3)
    .into_iter()
    .map(|(data, _meta)| data)
    .collect();
  assert_eq!(first, vec![vec![0u8; 3], vec![2u8; 3], vec![4u8; 3]]);
  assert_eq!(second, vec![vec![1u8; 3], vec![3u8; 3], vec![5u8; 3]]);

  // An empty destination list is a caller contract violation, refused before
  // any datagram leaves (see the batch send contract in `hio_trait::udp`).
  let err = driver
    .try_send_batch(&client, &[b"x".as_slice()], &[])
    .expect("an empty destination list must not block")
    .expect_err("an empty destination list must be refused");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  // The vectored send reports payload bytes, not segment counts.
  let seg_li: [&[u8]; 3] = [b"one", b"two", b"six"];
  let res = driver.try_send_gso(&client, &seg_li, server_addr, 3);
  assert_eq!(
    res
      .expect("vectored send must not block")
      .expect("vectored send failed"),
    9
  );
  let drained = collect_try_batch(&driver, &server, 3);
  let joined: Vec<u8> = drained
    .iter()
    .flat_map(|(data, _meta)| data.iter().copied())
    .collect();
  assert_eq!(joined, b"onetwosix".as_slice());

  // A zero segment size is refused before any datagram leaves.
  let err = driver
    .try_send_gso(&client, &[b"x".as_slice()], server_addr, 0)
    .expect("a zero segment size must be reported")
    .expect_err("a zero segment size was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let res = driver.try_send_gso(&client, &[], server_addr, 4);
  assert_eq!(
    res
      .expect("an empty segment list must not block")
      .expect("an empty segment list failed"),
    0
  );

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(server_b)).expect("close the second server");
}

#[test]
fn udp_send_gso_split_seg() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  set_buf(server.raw_fd(), libc::SO_RCVBUF, 1 << 20);

  // An exact multiple yields one intact datagram per segment.
  let seg = 1200usize;
  let payload: Vec<u8> = (0..4 * seg).map(|i| (i % 251) as u8).collect();
  let (res, buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, payload.clone(), server_addr, seg as u16),
  );
  assert_eq!(res.expect("gso send failed"), payload.len());
  assert_eq!(buf, payload, "the send must hand the buffer back");
  let got = drain_batch(&driver, &wake, &server, 4);
  assert_eq!(got.iter().map(Vec::len).collect::<Vec<_>>(), [seg; 4]);
  assert_eq!(got.concat(), payload);

  // A trailing short segment is allowed.
  let short: Vec<u8> = (0..4 * seg + 10).map(|i| (i % 239) as u8).collect();
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, short.clone(), server_addr, seg as u16),
  );
  assert_eq!(res.expect("short trailing segment failed"), short.len());
  let got = drain_batch(&driver, &wake, &server, 5);
  assert_eq!(
    got.iter().map(Vec::len).collect::<Vec<_>>(),
    [seg, seg, seg, seg, 10]
  );
  assert_eq!(got.concat(), short);

  // More segments than one batched call may carry are split into windows.
  let seg = 40usize;
  let seg_cnt = 65usize;
  let payload: Vec<u8> = (0..seg * seg_cnt).map(|i| (i % 251) as u8).collect();
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, payload.clone(), server_addr, seg as u16),
  );
  assert_eq!(res.expect("windowed gso send failed"), payload.len());
  let got = drain_batch(&driver, &wake, &server, seg_cnt);
  assert_eq!(got.len(), seg_cnt);
  assert!(got.iter().all(|part| part.len() == seg));
  assert_eq!(got.concat(), payload);

  // A payload below one segment still travels as one datagram.
  let tiny = vec![7u8; 100];
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, tiny.clone(), server_addr, 1200),
  );
  assert_eq!(res.expect("single segment send failed"), tiny.len());
  let got = drain_batch(&driver, &wake, &server, 1);
  assert_eq!(got[0], tiny);

  // A zero segment size is refused before any datagram leaves.
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, vec![1u8; 8], server_addr, 0),
  );
  assert_eq!(
    res.expect_err("a zero segment size was accepted").kind(),
    io::ErrorKind::InvalidInput
  );

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
}

#[test]
fn udp_tuning_and_ecn() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);

  driver.set_gro(&server, true).expect("enable coalescing");
  driver.set_gro(&server, false).expect("disable coalescing");
  assert_eq!(
    driver.gso_max_seg(&client),
    1,
    "macOS has no kernel segmentation offload"
  );

  // The ECN code point of the traffic-class byte reaches the peer.
  let tos = 0x02u8;
  driver
    .set_tos_ecn(&client, tos)
    .expect("set the ECN code point");
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"ecn".to_vec(), server_addr),
  );
  assert_eq!(res.expect("send the marked datagram"), 3);
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("receive the marked datagram"), 1);
  assert_eq!(
    batch.meta_li[0].ecn & 0x03,
    tos & 0x03,
    "the ECN mark was lost on loopback"
  );

  // The IPv6 traffic class travels through the same ancillary decoder.
  if let Some((server6, server6_addr)) = bound_v6(&driver) {
    let (client6, _client6_addr) =
      bound_v6(&driver).expect("IPv6 loopback became unavailable between binds");
    driver
      .set_tos_ecn(&client6, tos)
      .expect("set the IPv6 traffic class");
    let (res, _buf) = block_on(
      &driver,
      &wake,
      driver.udp_send_to(&client6, b"ecn6".to_vec(), server6_addr),
    );
    assert_eq!(res.expect("send the marked IPv6 datagram"), 4);
    let batch = TestBatchMut {
      slot_li: vec![vec![0u8; 16]],
      meta_li: Vec::new(),
    };
    let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server6, batch));
    assert_eq!(res.expect("receive the marked IPv6 datagram"), 1);
    assert_eq!(
      batch.meta_li[0].ecn & 0x03,
      tos & 0x03,
      "the IPv6 ECN mark was lost on loopback"
    );
    block_on(&driver, &wake, driver.sock_close(client6)).expect("close the IPv6 client");
    block_on(&driver, &wake, driver.sock_close(server6)).expect("close the IPv6 server");
  }

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
}

#[test]
fn udp_cancel_and_foreign_handle() {
  let _guard = process_guard();
  let base = open_fd_cnt();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  let live = open_fd_cnt();

  // Dropping a parked receive must restore its buffer and release nothing else.
  {
    let future = driver.udp_recv_from(&server, vec![0u8; 16]);
    assert!(
      poll_once(&wake, future).is_pending(),
      "an empty socket must park the receive"
    );
  }
  {
    let batch = TestBatchMut {
      slot_li: (0..4).map(|_| vec![0u8; 16]).collect(),
      meta_li: Vec::new(),
    };
    let future = driver.udp_recv_batch(&server, batch);
    assert!(
      poll_once(&wake, future).is_pending(),
      "an empty socket must park the batch receive"
    );
  }
  assert_eq!(
    open_fd_cnt(),
    live,
    "a cancelled receive leaked a descriptor"
  );

  // The socket still works after the cancellations.
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"live".to_vec(), server_addr),
  );
  assert_eq!(res.expect("send after cancellation"), 4);
  let (res, buf) = block_on(&driver, &wake, driver.udp_recv_from(&server, vec![0u8; 8]));
  let (n, _peer) = res.expect("receive after cancellation");
  assert_eq!(&buf[..n], b"live".as_slice());

  // A handle adopted by another loop must be rejected by every operation.
  let (foreign, foreign_wake) = new_driver();
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("loopback address");
  let err = foreign
    .udp_bind(&server, addr)
    .expect_err("a foreign bind must fail");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = foreign
    .udp_local_addr(&server)
    .expect_err("a foreign local-address lookup must fail");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = foreign
    .set_tos_ecn(&server, 0)
    .expect_err("a foreign tuning call must fail");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = foreign
    .try_recv_from(&server, &mut [0u8; 4][..])
    .expect("a foreign receive must report an error")
    .expect_err("a foreign receive was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = foreign
    .try_send_to(&server, b"x", addr)
    .expect("a foreign send must report an error")
    .expect_err("a foreign send was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let (res, _buf) = block_on(
    &foreign,
    &foreign_wake,
    foreign.udp_send_to(&server, b"x".to_vec(), addr),
  );
  assert_eq!(
    res
      .expect_err("a foreign asynchronous send was accepted")
      .kind(),
    io::ErrorKind::InvalidInput
  );
  drop(foreign_wake);
  drop(foreign);

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  drop(wake);
  drop(driver);
  assert_eq!(open_fd_cnt(), base, "descriptors leaked");
}

#[test]
fn udp_send_batch_cancel_safety() {
  let _guard = process_guard();
  let base = open_fd_cnt();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  set_buf(client.raw_fd(), libc::SO_SNDBUF, TIGHT_BUF as libc::c_int);
  set_buf(server.raw_fd(), libc::SO_RCVBUF, TIGHT_BUF as libc::c_int);
  let live = open_fd_cnt();
  assert_eq!(driver.ready_live_cnt(), 2, "each handle owns one slot");

  // The parked send state cannot be produced on Darwin, so the cancelled batch
  // is exercised on the receive side, which parks on an empty socket
  // deterministically: the guard must unwind mid-wait, release no descriptor and
  // leave the readiness table untouched.
  let batch = TestBatchMut {
    slot_li: (0..BATCH_CNT).map(|_| vec![0u8; 64]).collect(),
    meta_li: Vec::new(),
  };
  assert!(
    poll_once(&wake, driver.udp_recv_batch(&server, batch)).is_pending(),
    "an empty socket must park the batch receive"
  );
  assert_eq!(
    driver.ready_live_cnt(),
    2,
    "a cancelled batch leaked a readiness slot"
  );
  assert_eq!(open_fd_cnt(), live, "a cancelled batch leaked a descriptor");

  // Darwin applies no send backpressure to loopback UDP: the receiver discards
  // the datagrams that overflow its queue while every send still succeeds, so a
  // tight send buffer cannot park `udp_send_batch`. This bounded probe pins that
  // behaviour, which is why no pending send exists to cancel above.
  let pkt_li: Vec<Vec<u8>> = (0..BATCH_CNT).map(|_| vec![b'x'; 64]).collect();
  let pkt_ref_li: Vec<&[u8]> = pkt_li.iter().map(Vec::as_slice).collect();
  for _ in 0..PRESSURE_PROBE_CNT {
    let res = driver
      .try_send_batch(&client, &pkt_ref_li, &[server_addr])
      .expect("a loopback burst must never block on Darwin");
    assert_eq!(res.expect("a loopback burst failed"), BATCH_CNT);
  }
  drain_queued(&driver, &server);

  // The sockets keep working after the cancellation.
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the probed server");
  let (server, server_addr) = bound_v4(&driver);
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"live".to_vec(), server_addr),
  );
  assert_eq!(res.expect("send after cancellation"), 4);
  let (res, buf) = block_on(&driver, &wake, driver.udp_recv_from(&server, vec![0u8; 8]));
  let (n, _peer) = res.expect("receive after cancellation");
  assert_eq!(&buf[..n], b"live".as_slice());

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  drop(wake);
  drop(driver);
  assert_eq!(open_fd_cnt(), base, "descriptors leaked");
}

#[test]
fn udp_sock_from_std_roundtrip() {
  let _guard = process_guard();
  let base = open_fd_cnt();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);

  let std_udp = UdpSocket::bind("127.0.0.1:0").expect("bind the standard udp socket");
  let client_addr = std_udp.local_addr().expect("read the standard udp address");
  let client = driver
    .sock_from_std_udp(std_udp)
    .expect("adopt the standard udp socket");
  assert_eq!(client.sock_type(), SockType::Dgram);
  assert_eq!(client.domain(), Domain::V4);
  assert_eq!(
    driver
      .udp_local_addr(&client)
      .expect("read the adopted address"),
    client_addr
  );
  assert_eq!(driver.ready_live_cnt(), 2, "each handle owns one slot");

  let (res, buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"std".to_vec(), server_addr),
  );
  assert_eq!(res.expect("send from the adopted socket"), 3);
  assert_eq!(buf, b"std".to_vec());
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("receive from the adopted socket"), 1);
  assert_eq!(&batch.slot_li[0][..3], b"std".as_slice());
  assert_eq!(batch.meta_li[0].addr, client_addr);

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the adopted socket");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  drop(wake);
  drop(driver);
  assert_eq!(open_fd_cnt(), base, "descriptors leaked");
}

#[test]
fn udp_dual_stack_ecn() {
  let _guard = process_guard();
  let base = open_fd_cnt();
  let (driver, wake) = new_driver();
  let Some((server, server_addr)) = bound_v6_dual(&driver) else {
    return;
  };
  let port = server_addr.port();
  assert_ne!(port, 0, "the bind must choose a port");
  let (client, client_addr) = bound_v4(&driver);

  let tos = 0x02u8;
  driver
    .set_tos_ecn(&client, tos)
    .expect("set the v4 ECN code point");
  driver
    .set_tos_ecn(&server, tos)
    .expect("set the dual-stack traffic class");

  // A v4 datagram reaches the dual-stack socket through the IPv6 receive path.
  let dest = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"v4".to_vec(), dest),
  );
  assert_eq!(res.expect("send a v4 datagram"), 2);
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(
    res.expect("receive a v4 datagram on the dual-stack socket"),
    1
  );
  assert_eq!(&batch.slot_li[0][..2], b"v4".as_slice());
  assert_eq!(
    batch.meta_li[0].ecn & 0x03,
    tos & 0x03,
    "the v4 mark was lost on the dual-stack socket"
  );
  assert_eq!(
    batch.meta_li[0].addr, client_addr,
    "the v4 sender must use its canonical address"
  );

  // The traffic class set on the dual-stack socket reaches an IPv4 peer.
  let mapped = SocketAddr::new(
    Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(),
    client_addr.port(),
  );
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&server, b"back".to_vec(), mapped),
  );
  assert_eq!(
    res.expect("send from the dual-stack socket to a mapped peer"),
    4
  );
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&client, batch));
  assert_eq!(res.expect("receive the marked datagram"), 1);
  assert_eq!(&batch.slot_li[0][..4], b"back".as_slice());
  assert_eq!(
    batch.meta_li[0].ecn & 0x03,
    tos & 0x03,
    "the dual-stack mark was lost on the IPv4 peer"
  );

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the dual-stack socket");
  drop(wake);
  drop(driver);
  assert_eq!(open_fd_cnt(), base, "descriptors leaked");
}
