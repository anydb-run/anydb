//! Per-message fallback helper cases invoked by root `--exact` tests.

use super::*;

/// Moves batches through the per-message fallback path.
pub(super) fn fallback_roundtrip() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  set_buf(server.raw_fd(), libc::SO_RCVBUF, 1 << 20);

  let pkt_li: Vec<Vec<u8>> = (0..8).map(|i| vec![i as u8; 6]).collect();
  let batch = TestBatch {
    pkt_li: pkt_li.clone(),
    addr_li: vec![server_addr; 8],
  };
  let (res, _batch) = block_on(&driver, &wake, driver.udp_send_batch(&client, batch));
  assert_eq!(res.expect("fallback batch send failed"), 8);
  let mut got = drain_batch(&driver, &wake, &server, 8);
  got.sort();
  let mut want = pkt_li;
  want.sort();
  assert_eq!(got, want);
  assert_eq!(
    client_addr,
    driver.udp_local_addr(&client).expect("local address")
  );

  // The coalesced send also uses one `sendmsg` per segment in the fallback.
  let payload: Vec<u8> = (0..300).map(|i| (i % 251) as u8).collect();
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_gso(&client, payload.clone(), server_addr, 100),
  );
  assert_eq!(res.expect("fallback coalesced send failed"), payload.len());
  let got = drain_batch(&driver, &wake, &server, 3);
  assert_eq!(got.concat(), payload);

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
}

/// Receives one oversized datagram through `udp_recv_batch` and checks the bound.
pub(super) fn truncated_datagram_case() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  let payload = vec![0xa5u8; BIG_PKT_LEN];
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, payload, server_addr),
  );
  assert_eq!(res.expect("send the oversized datagram"), BIG_PKT_LEN);

  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; TINY_SLOT]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("receive the oversized datagram"), 1);
  assert_eq!(
    batch.meta_li[0].len, TINY_SLOT,
    "the slot capacity must bound the reported length"
  );
  assert_eq!(batch.slot_li[0].len(), TINY_SLOT);
  assert_eq!(batch.meta_li[0].addr, client_addr);
  assert_eq!(batch.slot_li[0], vec![0xa5u8; TINY_SLOT]);

  // A real zero-byte datagram must still count as one datagram: it names its
  // sender, unlike the end-of-stream report of a read-shut socket.
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, Vec::new(), server_addr),
  );
  assert_eq!(res.expect("send the empty datagram"), 0);
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(
    res.expect("receive the empty datagram"),
    1,
    "a zero-byte datagram must count"
  );
  assert_eq!(batch.meta_li[0].len, 0);
  assert_eq!(batch.meta_li[0].addr, client_addr);

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
}

/// Applies `SHUT_RD` to a connected datagram socket and checks the batch EOF path.
pub(super) fn shutdown_read_case() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (client, client_addr) = bound_v4(&driver);

  // Darwin refuses `SHUT_RD` on an unconnected datagram socket, so the receiver
  // is fixed to the peer first.
  let (server, _server_addr) = bound_v4(&driver);
  driver
    .udp_connect(&server, client_addr)
    .expect("connect the receiving socket");
  // SAFETY: `server` is a live connected socket, and the call only changes its
  // receive state.
  let res = unsafe { libc::shutdown(server.raw_fd(), libc::SHUT_RD) };
  assert_eq!(res, 0, "shutdown the read side");

  // An empty read-shut socket reports end of stream instead of parking.
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]; 4],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(res.expect("the read-shut socket must not fail"), 0);
  assert!(batch.meta_li.is_empty());
  assert!(
    batch.slot_li.iter().all(Vec::is_empty),
    "an end-of-stream batch must set no length"
  );
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, _batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(
    res.expect("a read-shut socket must stay at end of stream"),
    0
  );
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the read-shut socket");

  // A queued datagram does not survive `SHUT_RD`: XNU flushes the receive queue
  // of a datagram socket, so the first batch after the shutdown already reports
  // end of stream even though the datagram was readable just before it.
  let (server, server_addr) = bound_v4(&driver);
  driver
    .udp_connect(&server, client_addr)
    .expect("connect the receiving socket");
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&client, b"queued".to_vec(), server_addr),
  );
  assert_eq!(res.expect("send the queued datagram"), 6);
  wait_readable(server.raw_fd());
  // SAFETY: `server` is a live connected socket, and the call only changes its
  // receive state.
  let res = unsafe { libc::shutdown(server.raw_fd(), libc::SHUT_RD) };
  assert_eq!(res, 0, "shutdown the read side");
  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, _batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  assert_eq!(
    res.expect("a flushed socket must report end of stream"),
    0,
    "SHUT_RD discards the queued datagram"
  );

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
}

/// Checks that a connected socket rejects a foreign batch destination.
pub(super) fn connected_mismatch_case() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (other, other_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  driver
    .udp_connect(&client, server_addr)
    .expect("connect the client");

  let pkt_li: [&[u8]; 2] = [b"x", b"y"];
  let err = driver
    .try_send_batch(&client, &pkt_li, &[other_addr])
    .expect("a mismatched batch must report an error")
    .expect_err("a mismatched batch was accepted");
  assert_eq!(err.raw_os_error(), Some(libc::EISCONN));
  let err = driver
    .try_send_gso(&client, &[b"x".as_slice()], other_addr, 1)
    .expect("a mismatched segmented send must report an error")
    .expect_err("a mismatched segmented send was accepted");
  assert_eq!(err.raw_os_error(), Some(libc::EISCONN));

  // The matching peer still travels through the selected send path: the batched
  // call ignores the header address, while the fallback retries `sendmsg`
  // without it after the kernel answers `EISCONN`.
  let res = driver.try_send_batch(&client, &pkt_li, &[server_addr]);
  assert_eq!(
    res
      .expect("a peer batch must not block")
      .expect("a peer batch failed"),
    2
  );
  let got: Vec<Vec<u8>> = collect_try_batch(&driver, &server, 2)
    .into_iter()
    .map(|(data, _meta)| data)
    .collect();
  assert_eq!(got, vec![b"x".to_vec(), b"y".to_vec()]);

  // A different plain IPv6 address is not the peer just because the port
  // agrees: neither address has an IPv4-mapped form, which a mapped-only
  // comparison would read as equality.
  if let Some((server6, server6_addr)) = bound_v6(&driver) {
    let (client6, _client6_addr) =
      bound_v6(&driver).expect("IPv6 loopback became unavailable between binds");
    driver
      .udp_connect(&client6, server6_addr)
      .expect("connect the IPv6 client");
    let stranger = SocketAddr::new(
      Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 2).into(),
      server6_addr.port(),
    );
    let err = driver
      .try_send_batch(&client6, &[b"x".as_slice()], &[stranger])
      .expect("a foreign IPv6 destination must report an error")
      .expect_err("a foreign IPv6 destination was accepted");
    assert_eq!(err.raw_os_error(), Some(libc::EISCONN));
    let res = driver.try_send_batch(&client6, &[b"peer".as_slice()], &[server6_addr]);
    assert_eq!(
      res
        .expect("an IPv6 peer batch must not block")
        .expect("an IPv6 peer batch failed"),
      1
    );
    let got = collect_try_batch(&driver, &server6, 1);
    assert_eq!(got[0].0, b"peer".to_vec());
    block_on(&driver, &wake, driver.sock_close(client6)).expect("close the IPv6 client");
    block_on(&driver, &wake, driver.sock_close(server6)).expect("close the IPv6 server");
  }

  // None of the rejected attempts reached the other socket.
  let mut scratch = [0u8; 8];
  assert!(driver.try_recv_from(&other, &mut scratch).is_none());

  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(other)).expect("close the other socket");
}
