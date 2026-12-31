//! Extended Windows UDP cancellation, truncation, peek and stress tests.

use super::*;

#[test]
fn udp_pending_receive_cancels_cleanly() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  // The future parks on a socket with no datagram and is dropped by `poll_once`.
  let recv = driver.udp_recv_from(&server, vec![0u8; 64]);
  assert!(matches!(poll_once(&wake, recv), Poll::Pending));
  drain_orphan(&driver);
  assert_eq!(driver.orphan_cnt(), 0);

  // The cancelled socket stays usable.
  assert_eq!(send_one(&driver, &wake, &client, b"alive", server_addr), 5);
  let (data, peer) = recv_one(&driver, &wake, &server);
  assert_eq!(data, b"alive");
  assert_eq!(peer, client_addr);

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

/// Cancels an in-flight batch receive while its decomposed slots sit in the
/// kernel, then proves that the socket still serves datagrams.
#[test]
fn udp_pending_batch_cancel_no_leak() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  // The empty socket parks the batch inside the completion port.
  let batch = TestBatchMut {
    slot_li: (0..SLOT_CNT).map(|_| vec![0u8; RECV_CAP]).collect(),
    meta_li: Vec::new(),
  };
  assert!(matches!(
    poll_once(&wake, driver.udp_recv_batch(&server, batch)),
    Poll::Pending
  ));
  drain_orphan(&driver);
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "the cancelled batch must release its orphan"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the cancelled batch must release its slot"
  );

  // The cancelled socket stays usable.
  assert_eq!(send_one(&driver, &wake, &client, b"batch", server_addr), 5);
  let (data, peer) = recv_one(&driver, &wake, &server);
  assert_eq!(data, b"batch");
  assert_eq!(peer, client_addr);

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn udp_rejects_a_foreign_socket() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (other, other_wake) = new_driver();
  let (foreign, foreign_addr) = bound_v4(&other);

  let err = driver
    .udp_bind(&foreign, LOOPBACK_V4)
    .expect_err("a foreign bind must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = driver
    .udp_local_addr(&foreign)
    .expect_err("a foreign lookup must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = driver
    .udp_connect(&foreign, foreign_addr)
    .expect_err("a foreign connect must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let (res, _buf) = block_on(
    &driver,
    &wake,
    driver.udp_send_to(&foreign, b"x".to_vec(), foreign_addr),
  );
  assert_eq!(
    res.expect_err("a foreign send must be rejected").kind(),
    io::ErrorKind::InvalidInput
  );
  assert!(matches!(
    driver.try_recv_from(&foreign, &mut [0u8; 8]),
    Some(Err(err)) if err.kind() == io::ErrorKind::InvalidInput
  ));
  assert!(matches!(
    driver.try_send_to(&foreign, b"x", foreign_addr),
    Some(Err(err)) if err.kind() == io::ErrorKind::InvalidInput
  ));
  assert_eq!(driver.gso_max_seg(&foreign), 1);
  assert_eq!(
    driver
      .set_gro(&foreign, true)
      .expect_err("foreign GRO")
      .kind(),
    io::ErrorKind::InvalidInput
  );
  assert_eq!(
    driver
      .set_tos_ecn(&foreign, 3)
      .expect_err("foreign traffic class")
      .kind(),
    io::ErrorKind::InvalidInput
  );
  let err = block_on(&driver, &wake, driver.sock_close(foreign))
    .expect_err("a foreign close must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  drop(other);
  drop(other_wake);
}

/// A batch with one empty used slot is refused before the socket is touched.
///
/// The empty slot would consume a datagram without delivering it, so the whole
/// batch must fail up front, and both queued datagrams must still arrive.
#[test]
fn udp_batch_empty_slot_is_rejected_without_consuming() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  assert_eq!(send_one(&driver, &wake, &client, b"a", server_addr), 1);
  assert_eq!(send_one(&driver, &wake, &client, b"b", server_addr), 1);

  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 1], Vec::new()],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, &wake, driver.udp_recv_batch(&server, batch));
  let err = res.expect_err("a batch with an empty slot must fail before the socket");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  assert_eq!(
    batch.slot_li.len(),
    2,
    "the refused batch is handed back whole"
  );

  let mut slot_li = vec![vec![0u8; 1], Vec::new()];
  let mut meta_li = [EMPTY_META; 2];
  let err = try_recv_batch_once(&driver, &server, &mut slot_li, &mut meta_li)
    .expect("a definite error, never WouldBlock")
    .expect_err("a batch with an empty slot must fail before the socket");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  // Neither refusal consumed a datagram: a well-formed batch sees both.
  let got = recv_batch(&driver, &wake, &server, 2);
  assert_eq!(got[0].0, b"a");
  assert_eq!(got[1].0, b"b");

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

/// A small buffer receives the datagram prefix and an asynchronous completion
/// still reports the truncation the kernel flagged.
#[test]
fn udp_small_buffer_reports_truncation() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  let payload = [7u8; 128];
  assert_eq!(
    send_one(&driver, &wake, &client, &payload, server_addr),
    payload.len()
  );
  let (res, buf) = block_on(
    &driver,
    &wake,
    driver.udp_recv_meta_from(&server, vec![0u8; 8]),
  );
  let meta = res.expect("receive failed");
  assert_eq!(meta.len, 8);
  assert_eq!(meta.addr, client_addr);
  assert!(meta.truncated, "a short buffer must report MSG_TRUNC");
  assert_eq!(&buf[..meta.len], &payload[..8]);

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

/// A receive that went to `WSA_IO_PENDING` reports `MSG_TRUNC` from the
/// overlapped result instead of the zeroed pooled flag word a skip-completion
/// socket leaves behind for the delayed completion.
#[test]
fn udp_delayed_completion_reports_truncation() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  let payload = [7u8; 128];

  // Push each receive to `Pending` on an empty socket, then let the datagram
  // arrive and drive the same future to completion. The scope drops the pinned
  // futures before the sockets close.
  {
    let mut meta_recv = pin!(driver.udp_recv_meta_from(&server, vec![0u8; 8]));
    assert!(
      poll_step(&wake, meta_recv.as_mut()).is_pending(),
      "a receive on an empty socket must go to the completion port"
    );
    assert_eq!(
      send_one(&driver, &wake, &client, &payload, server_addr),
      payload.len()
    );
    let (res, buf) = drive(&driver, &wake, meta_recv.as_mut());
    let meta = res.expect("delayed meta receive failed");
    assert_eq!(meta.len, 8);
    assert_eq!(meta.addr, client_addr);
    assert!(
      meta.truncated,
      "a delayed short buffer must report MSG_TRUNC"
    );
    assert_eq!(&buf[..meta.len], &payload[..8]);

    let mut from_recv = pin!(driver.udp_recv_from(&server, vec![0u8; 8]));
    assert!(poll_step(&wake, from_recv.as_mut()).is_pending());
    assert_eq!(
      send_one(&driver, &wake, &client, &payload, server_addr),
      payload.len()
    );
    let (res, _buf) = drive(&driver, &wake, from_recv.as_mut());
    let (len, addr) = res.expect("delayed receive failed");
    assert_eq!(len, 8, "a truncated receive reports the buffer capacity");
    assert_eq!(addr, client_addr);

    driver
      .udp_connect(&server, client_addr)
      .expect("connect failed");
    let mut conn_recv = pin!(driver.udp_recv_connected(&server, vec![0u8; 8]));
    assert!(poll_step(&wake, conn_recv.as_mut()).is_pending());
    assert_eq!(
      send_one(&driver, &wake, &client, &payload, server_addr),
      payload.len()
    );
    let (res, _buf) = drive(&driver, &wake, conn_recv.as_mut());
    assert_eq!(
      res.expect("delayed connected receive failed"),
      8,
      "a truncated connected receive reports the buffer capacity"
    );
  }

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

/// A scatter-gather receive whose vector cannot hold the datagram reports the
/// copied prefix instead of leaking `WSAEMSGSIZE` / `ERROR_MORE_DATA`.
#[test]
fn udp_vec_recv_reports_truncated_prefix() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  let payload: Vec<u8> = (0..128).collect();
  assert_eq!(
    send_one(&driver, &wake, &client, &payload, server_addr),
    payload.len()
  );
  let (res, buf) = block_on(
    &driver,
    &wake,
    driver.udp_recv_vec_from(&server, IoPair(vec![0u8; 8], vec![0u8; 8])),
  );
  let (len, addr) = res.expect("a truncated datagram must be a short read");
  assert_eq!(len, 16, "both slices must be reported as filled");
  assert_eq!(addr, client_addr);
  assert_eq!(buf.0, payload[..8]);
  assert_eq!(buf.1, payload[8..16]);

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

/// A short peek reports the copied prefix and leaves the datagram queued, so
/// the following receive still sees the whole payload.
#[test]
fn sock_recv_peek_reports_truncated_prefix() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);

  let payload: Vec<u8> = (0..128).collect();
  assert_eq!(
    send_one(&driver, &wake, &client, &payload, server_addr),
    payload.len()
  );
  let (res, buf) = block_on(&driver, &wake, driver.sock_recv_peek(&server, vec![0u8; 8]));
  let len = res.expect("a truncated peek must be a short read");
  assert_eq!(len, 8);
  assert_eq!(buf, payload[..8]);

  let (res, buf) = block_on(
    &driver,
    &wake,
    driver.udp_recv_meta_from(&server, vec![0u8; RECV_CAP]),
  );
  let meta = res.expect("the peek must not consume the datagram");
  assert_eq!(meta.len, payload.len());
  assert!(!meta.truncated);
  assert_eq!(&buf[..meta.len], &payload[..]);

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

/// A connected send that the fast path accepts never allocates an overlapped slot.
///
/// The asynchronous connected send tries the plain `send()` first and only
/// submits an overlapped operation when the kernel reports `WSAEWOULDBLOCK`.
/// Loopback UDP cannot be made to report that: a full receive buffer makes the
/// kernel drop datagrams, the sender's queue drains, and every send completes
/// inline. The test therefore pins the reachable half of the contract - the
/// inline path returns the caller's buffer and leaves the slot table alone -
/// and leaves the overlapped fallback to a host whose interface really
/// backpressures. See issue 242.
#[test]
fn udp_connected_async_send_completes_inline_without_a_slot() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let recv_cfg = SockCfg::new().with_buf_size(2048, 2048);
  let (server, server_addr) =
    try_bound(&driver, Domain::V4, LOOPBACK_V4, recv_cfg).expect("bind the receiving socket");
  let send_cfg = SockCfg::new().with_snd_buf(Some(2048));
  let (client, _) =
    try_bound(&driver, Domain::V4, LOOPBACK_V4, send_cfg).expect("bind the sending socket");
  driver
    .udp_connect(&client, server_addr)
    .expect("connect the client");

  let payload = vec![0_u8; 1024];
  let before = driver.alloc_slot_cnt();
  for _ in 0..8 {
    let mut fut = pin!(driver.udp_send_connected(&client, payload.clone()));
    let Poll::Ready((res, buf)) = poll_step(&wake, fut.as_mut()) else {
      panic!("a loopback connected send must not park");
    };
    res.expect("a loopback connected send completes inline");
    assert_eq!(buf.len(), payload.len());
  }
  assert_eq!(
    driver.alloc_slot_cnt(),
    before,
    "an inline send must not allocate an overlapped slot"
  );

  // The peer's 2 KiB buffer holds one 1 KiB datagram and drops the rest, so the
  // proof that the sends left the socket is a non-empty receive, not a count.
  let got = try_recv_until(&driver, &server, 1);
  assert!(!got.is_empty(), "an inline send must reach the peer");

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}

/// Drops datagram sends right after their first poll and proves that every
/// pooled send cell returns without leaking a slot or an orphan.
///
/// Loopback usually completes a send inline, which still exercises the pooled
/// byte-count cell on the inline path; a host that backpressures parks the send,
/// and the same cell then has to survive the cancellation until its completion.
#[test]
fn udp_send_cancel_stress() {
  let _lock = process_guard();
  let (driver, wake) = new_driver();
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  let payload = vec![0x5au8; usize::from(SEG_SIZE)];

  for _ in 0..CANCEL_ROUND {
    match poll_once(
      &wake,
      driver.udp_send_to(&client, payload.clone(), server_addr),
    ) {
      Poll::Ready((res, buf)) => {
        res.expect("an inline send-to completes");
        assert_eq!(buf, payload, "a completed send must return its buffer");
      }
      Poll::Pending => {}
    }
  }
  drain_orphan(&driver);
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled send-to orphans nothing"
  );

  // The coalesced form goes through `WSASendMsg` and its own pooled cell.
  // It still names its destination, so it runs before the socket is connected.
  let gso_payload = vec![0x11u8; usize::from(SEG_SIZE) * 2];
  for _ in 0..CANCEL_ROUND {
    match poll_once(
      &wake,
      driver.udp_send_gso(&client, gso_payload.clone(), server_addr, SEG_SIZE),
    ) {
      Poll::Ready((res, buf)) => {
        let n = res.expect("an inline coalesced send completes");
        assert_eq!(n, gso_payload.len(), "the whole coalesced window is sent");
        assert_eq!(buf, gso_payload, "a completed send must return its buffer");
      }
      Poll::Pending => {}
    }
  }
  drain_orphan(&driver);
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled coalesced send orphans nothing"
  );

  // The connected form reports the same way through the plain `WSASend` path.
  driver
    .udp_connect(&client, server_addr)
    .expect("connect the client");
  for _ in 0..CANCEL_ROUND {
    match poll_once(&wake, driver.udp_send_connected(&client, payload.clone())) {
      Poll::Ready((res, buf)) => {
        res.expect("an inline connected send completes");
        assert_eq!(buf, payload, "a completed send must return its buffer");
      }
      Poll::Pending => {}
    }
  }
  drain_orphan(&driver);
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled connected send orphans nothing"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a cancelled datagram send leaks no slot"
  );

  // The socket still reaches the peer after every cancellation.
  let (res, _) = block_on(
    &driver,
    &wake,
    driver.udp_send_connected(&client, b"after".to_vec()),
  );
  res.expect("a connected send after the cancellations");
  let (data, peer) = recv_one(&driver, &wake, &server);
  assert!(!data.is_empty(), "the cancelled socket must stay usable");
  assert_eq!(
    peer, client_addr,
    "the datagram must carry the client address"
  );

  block_on(&driver, &wake, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, &wake, driver.sock_close(server)).expect("server close failed");
}
