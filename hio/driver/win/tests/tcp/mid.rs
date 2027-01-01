//! Connect-with-payload, vector I/O, shutdown, std-adopt and cancel tests.

use super::{ext::connect_refused, *};

#[test]
fn tcp_connect_with_first_payload() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());

  let first = b"win-connectex-first".to_vec();
  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the client"),
    )
    .expect("adopt the client");
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&client, addr, first.clone()),
  );
  assert_eq!(
    res.expect("connect with the first payload"),
    first.len(),
    "the first payload must ride the handshake"
  );
  assert_eq!(back, first);
  let server = accept(&driver, &wake, &listener);
  let got = block_on(
    &driver,
    &wake,
    read_exact_len(&driver, &server, first.len()),
  )
  .expect("read the first payload");
  assert_eq!(got, first, "the piggybacked payload must arrive intact");

  // An empty first payload still completes the handshake.
  let empty = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the empty client"),
    )
    .expect("adopt the empty client");
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&empty, addr, Vec::new()),
  );
  assert_eq!(
    res.expect("an empty first payload must still connect"),
    0,
    "an empty first payload moves no byte"
  );
  assert!(back.is_empty(), "the empty payload must come back empty");
  let empty_server = accept(&driver, &wake, &listener);
  let ping = b"after-empty".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&empty, ping.clone()));
  assert_eq!(res.expect("send after an empty connect"), ping.len());
  let got = block_on(
    &driver,
    &wake,
    read_exact_len(&driver, &empty_server, ping.len()),
  )
  .expect("read after an empty connect");
  assert_eq!(
    got, ping,
    "an empty connect must still yield a usable stream"
  );

  // A large first payload may be queued only in part; the remainder follows it
  // with no byte duplicated.
  let payload: Vec<u8> = (0..CONNECT_LEN).map(|idx| (idx % 251) as u8).collect();
  let big = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the large client"),
    )
    .expect("adopt the large client");
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&big, addr, payload.clone()),
  );
  let queued = res.expect("connect with a large first payload");
  assert!(
    queued <= CONNECT_LEN,
    "the handshake cannot queue more than it was given"
  );
  assert_eq!(back, payload, "the payload must come back unchanged");
  let big_server = accept(&driver, &wake, &listener);
  let (rest, received) = block_on(
    &driver,
    &wake,
    join2(
      send_all(&driver, &big, &payload[queued..]),
      read_exact_len(&driver, &big_server, CONNECT_LEN),
    ),
  );
  assert_eq!(
    rest.expect("send the first payload remainder"),
    CONNECT_LEN - queued
  );
  assert_eq!(
    received.expect("read the whole first payload"),
    payload,
    "the queued prefix plus the remainder must be byte exact"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(empty_server)).expect("close the empty server");
  block_on(&driver, &wake, driver.sock_close(empty)).expect("close the empty client");
  block_on(&driver, &wake, driver.sock_close(big_server)).expect("close the large server");
  block_on(&driver, &wake, driver.sock_close(big)).expect("close the large client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_vector_io_and_cancel() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);

  // Above the stack table the segment table spills into the heap.
  let seg_li: Vec<Vec<u8>> = (0..SEG_CNT)
    .map(|seg| {
      (0..SEG_LEN)
        .map(|idx| (seg * SEG_LEN + idx) as u8)
        .collect()
    })
    .collect();
  let (res, back_li) = block_on(&driver, &wake, driver.tcp_send_vec(&client, seg_li.clone()));
  assert_eq!(res.expect("send the spilled vector"), SEG_CNT * SEG_LEN);
  assert_eq!(
    back_li, seg_li,
    "the spilled send vector must come back intact"
  );

  let recv_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0u8; SEG_LEN]).collect();
  let (res, recv_li) = block_on(&driver, &wake, driver.tcp_recv_vec(&server, recv_li));
  assert_eq!(res.expect("receive the spilled vector"), SEG_CNT * SEG_LEN);
  let got: Vec<u8> = recv_li.iter().flatten().copied().collect();
  let expect: Vec<u8> = seg_li.iter().flatten().copied().collect();
  assert_eq!(
    got, expect,
    "the spilled receive vector must reassemble the payload"
  );

  // An empty vector moves nothing and returns the container.
  let empty_li: Vec<Vec<u8>> = Vec::new();
  let (res, empty_li) = block_on(&driver, &wake, driver.tcp_recv_vec(&server, empty_li));
  assert_eq!(res.expect("receive an empty vector"), 0);
  assert!(empty_li.is_empty(), "the empty vector must come back empty");

  // Cancelling an uncompleted vector receive restores and drops every segment.
  let idle_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0u8; SEG_LEN]).collect();
  assert!(
    poll_once(&wake, driver.tcp_recv_vec(&server, idle_li)).is_pending(),
    "an idle peer must park the vector receive"
  );
  drain_orphan(&driver);

  let probe = b"probe".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, probe.clone()));
  assert_eq!(
    res.expect("send after a cancelled vector receive"),
    probe.len()
  );
  let probe_li = vec![vec![0u8; 16]];
  let (res, probe_li) = block_on(&driver, &wake, driver.tcp_recv_vec(&server, probe_li));
  assert_eq!(
    res.expect("receive after a cancelled vector receive"),
    probe.len()
  );
  let got: Vec<u8> = probe_li.iter().flatten().copied().collect();
  assert_eq!(
    got, probe,
    "the socket must stay usable after the cancellation"
  );

  // A send under backpressure parks, and dropping it releases its slot.
  assert!(
    fill_send_buf(&driver, &wake, &client),
    "the send buffer must eventually fill"
  );
  let blocked_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0x33u8; SEG_LEN]).collect();
  assert!(
    poll_once(&wake, driver.tcp_send_vec(&client, blocked_li)).is_pending(),
    "a full send buffer must park the vector send"
  );
  drain_orphan(&driver);

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the vector server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the vector client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_empty_and_zero_vec() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);
  assert_eq!(driver.live_slot_cnt(), 0, "an idle connection owns no slot");

  // A vector with no segment never reaches the kernel.
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_send_vec(&client, Vec::<Vec<u8>>::new()),
  );
  assert_eq!(res.expect("send a vector with no segment"), 0);
  assert!(back.is_empty(), "the empty vector must come back empty");
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_recv_vec(&server, Vec::<Vec<u8>>::new()),
  );
  assert_eq!(res.expect("receive a vector with no segment"), 0);
  assert!(back.is_empty(), "the empty vector must come back empty");

  // Two zero-length segments offer the kernel no byte on either half.
  let zero_li: Vec<Vec<u8>> = vec![Vec::new(); 2];
  let (res, back) = block_on(&driver, &wake, driver.tcp_send_vec(&client, zero_li));
  assert_eq!(res.expect("send zero-length segments"), 0);
  assert_eq!(back.len(), 2, "every zero-length segment must come back");
  assert!(
    back.iter().all(|seg| seg.is_empty()),
    "no segment may gain a byte"
  );
  let zero_li: Vec<Vec<u8>> = vec![Vec::new(); 2];
  let (res, back) = block_on(&driver, &wake, driver.tcp_recv_vec(&server, zero_li));
  assert_eq!(res.expect("receive zero-length segments"), 0);
  assert_eq!(back.len(), 2, "every zero-length segment must come back");
  assert!(
    back.iter().all(|seg| seg.is_empty()),
    "no segment may be filled"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a zero-length vector owns no slot"
  );

  // The stream survives untouched: the next probe arrives byte exact.
  let probe = b"after-zero-vec".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, probe.clone()));
  assert_eq!(res.expect("send the probe"), probe.len());
  let got = block_on(
    &driver,
    &wake,
    read_exact_len(&driver, &server, probe.len()),
  )
  .expect("read the probe");
  assert_eq!(got, probe, "the stream must stay byte exact");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the vector server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the vector client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_shutdown_backpressure() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let listener_cfg = SockCfg::new().with_rcv_buf(Some(TIGHT_BUF));
  let (listener, addr) = listen(&driver, listener_cfg);
  let client_cfg = SockCfg::new().with_snd_buf(Some(TIGHT_BUF));
  let client = connect(&driver, &wake, addr, client_cfg);
  let server = accept(&driver, &wake, &listener);

  // A tight send buffer plus a slow reader forces the writer to park; the two
  // halves run side by side on the one driver thread.
  let big: Vec<u8> = (0..BIG_LEN).map(|idx| (idx % 253) as u8).collect();
  let (sent, received) = block_on(
    &driver,
    &wake,
    join2(
      send_all(&driver, &client, &big),
      read_exact_len(&driver, &server, big.len()),
    ),
  );
  assert_eq!(sent.expect("send the large payload"), BIG_LEN);
  assert_eq!(
    received.expect("read the large payload"),
    big,
    "the backpressured transfer must be byte exact"
  );

  block_on(
    &driver,
    &wake,
    driver.tcp_shutdown(&client, Shutdown::Write),
  )
  .expect("half-close the write side");
  let (res, _) = block_on(&driver, &wake, driver.tcp_recv(&server, vec![0u8; 16]));
  assert_eq!(
    res.expect("read the end of stream"),
    0,
    "a write half-close must surface as EOF"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_std_adopt_and_error() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());

  // A standard TCP stream is adopted as is and keeps its kernel addresses.
  let stream = TcpStream::connect(addr).expect("connect the loopback listener");
  let client_addr = stream.local_addr().expect("read the client address");
  let (unbound, peer) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  assert_eq!(peer, client_addr, "the accept must report the peer address");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  let client = driver
    .sock_from_std_tcp(stream)
    .expect("adopt the standard stream");
  assert_eq!(
    driver
      .tcp_local_addr(&server)
      .expect("accepted local address"),
    addr
  );
  assert_eq!(
    driver
      .tcp_peer_addr(&server)
      .expect("accepted peer address"),
    client_addr
  );
  assert_eq!(
    driver.tcp_peer_addr(&client).expect("client peer address"),
    addr
  );
  driver
    .tcp_set_nodelay(&server, true)
    .expect("enable nodelay on the accepted socket");

  // A zero-length send and a zero-capacity receive complete without a call.
  let (res, sent_buf) = block_on(&driver, &wake, driver.tcp_send(&server, Vec::new()));
  assert_eq!(res.expect("send an empty payload"), 0);
  assert!(
    sent_buf.is_empty(),
    "the empty payload must come back empty"
  );
  let (res, recv_buf) = block_on(&driver, &wake, driver.tcp_recv(&server, Vec::new()));
  assert_eq!(res.expect("receive into an empty buffer"), 0);
  assert!(recv_buf.is_empty(), "the empty buffer must come back empty");

  // The zero-copy entry falls back to the overlapped send and still delivers.
  let zc = b"zero-copy-entry".to_vec();
  let (res, back) = block_on(&driver, &wake, driver.tcp_send_zc(&client, zc.clone()));
  assert_eq!(res.expect("send through the zero-copy entry"), zc.len());
  assert_eq!(back, zc, "the zero-copy payload must come back unchanged");
  let got = block_on(&driver, &wake, read_exact_len(&driver, &server, zc.len()))
    .expect("read the zero-copy payload");
  assert_eq!(got, zc, "the zero-copy payload must arrive intact");

  // A handle owned by another loop is rejected.
  let (foreign_driver, foreign_wake) = new_driver();
  let foreign = foreign_driver
    .sock_adopt(
      foreign_driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the foreign socket"),
    )
    .expect("adopt the foreign socket");
  let err = driver
    .tcp_local_addr(&foreign)
    .expect_err("a foreign socket must be rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = block_on(&driver, &wake, driver.sock_close(foreign))
    .expect_err("a foreign close must be rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  drop(foreign_driver);
  drop(foreign_wake);

  // A standard UDP socket is adopted as a datagram handle and closes cleanly.
  let udp = UdpSocket::bind("127.0.0.1:0").expect("bind the standard udp socket");
  let udp_sock = driver
    .sock_from_std_udp(udp)
    .expect("adopt the standard udp socket");
  assert_eq!(udp_sock.sock_type(), SockType::Dgram);
  assert_eq!(udp_sock.domain(), Domain::V4);
  block_on(&driver, &wake, driver.sock_close(udp_sock)).expect("close the adopted udp socket");

  // A degenerate pool geometry is rejected before any arena is mapped.
  let err = driver
    .buf_pool_new(0, 16)
    .err()
    .expect("a zero capacity pool must be rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = driver
    .buf_pool_new(16, 0)
    .err()
    .expect("a zero length pool must be rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_pending_cancel_no_leak() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  assert_eq!(driver.live_slot_cnt(), 0, "an idle listener owns no slot");

  // A pending accept is cancelled and the listener stays usable.
  assert!(
    poll_once(&wake, driver.tcp_accept_unbound(&listener)).is_pending(),
    "an empty backlog must park the accept"
  );
  drain_orphan(&driver);

  let stream = TcpStream::connect(addr).expect("connect the loopback listener");
  let (unbound, _) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  let client = driver
    .sock_from_std_tcp(stream)
    .expect("adopt the standard stream");

  // A pending receive leaves the socket usable and the slot table empty.
  assert!(
    poll_once(&wake, driver.tcp_recv(&server, vec![0u8; 16])).is_pending(),
    "an empty stream must park the receive"
  );
  drain_orphan(&driver);
  let ping = b"ping".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, ping.clone()));
  assert_eq!(res.expect("send the ping"), ping.len());
  let (res, recv_buf) = block_on(&driver, &wake, driver.tcp_recv(&server, vec![0u8; 16]));
  let n = res.expect("receive the ping");
  assert_eq!(&recv_buf[..n], ping.as_slice());

  // A pending connect against a refused port reports the failure and frees its
  // slot; the port is bound and released first so nothing answers it.
  let refused = connect_refused(&driver, &wake);

  // A pending managed receive rents no block and releases its slot.
  let pool = driver
    .buf_pool_new(8, 65_536)
    .expect("create the managed pool");
  assert_eq!(rented_block_cnt(&pool), 0);
  assert!(
    poll_once(&wake, driver.tcp_recv_managed(&server, &pool)).is_pending(),
    "an empty stream must park the managed receive"
  );
  assert_eq!(
    rented_block_cnt(&pool),
    0,
    "a parked managed receive must rent no block"
  );
  drain_orphan(&driver);

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  block_on(&driver, &wake, driver.sock_close(refused)).expect("close the refused client");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");
  drop(pool);
  drop(driver);
  drop(wake);
}

#[test]
fn zero_recv_probe_owns_its_slot() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);

  // A probe whose completion never arrives still releases its slot when it is
  // dropped: the drop orphans the slot and cancels the receive.
  let probe = ZeroRecvProbe::arm(&driver, &server).expect("arm the readiness probe");
  assert_eq!(driver.live_slot_cnt(), 1, "the probe owns one slot");
  drop(probe);
  assert_eq!(
    driver.orphan_cnt(),
    1,
    "a dropped probe must orphan its slot"
  );
  drain_orphan(&driver);

  // A queued byte completes the probe and frees the slot without a drop.
  let ping = b"x".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, ping));
  res.expect("send the readiness byte");
  let mut probe = ZeroRecvProbe::arm(&driver, &server).expect("arm the ready probe");
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    match probe.poll(&mut cx) {
      Poll::Ready(res) => {
        res.expect("the ready probe reports readiness");
        break;
      }
      Poll::Pending => {
        let remain = deadline.saturating_duration_since(Instant::now());
        assert!(!remain.is_zero(), "the ready probe never completed");
        driver
          .submit_wait(Some(remain))
          .expect("drive the windows loop");
      }
    }
  }
  assert_eq!(driver.live_slot_cnt(), 0, "the ready probe frees its slot");
  drop(probe);

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
}
