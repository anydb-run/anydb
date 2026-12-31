//! Extended UDP socket options, batch error and dual-stack tests.

use super::*;

#[test]
fn udp_set_tos_ecn_v4_and_v6() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);

  driver
    .set_tos_ecn(&client, 0x02)
    .expect("tos setting failed");
  assert_eq!(
    get_opt_int(client.raw_fd(), libc::IPPROTO_IP, libc::IP_TOS) & 0xff,
    0x02
  );
  // The receiver asks for the traffic-class byte and reads it back.
  set_opt_int(server.raw_fd(), libc::IPPROTO_IP, libc::IP_RECVTOS, 1);
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client, b"ecn".to_vec(), server_addr),
  );
  assert_eq!(res.expect("ecn send failed"), 3);
  let got = collect_try_batch(&driver, &server, 1);
  assert_eq!(got[0].1.addr, client_addr);
  assert_eq!(got[0].1.len, 3);
  assert_eq!(got[0].1.ecn & 0x03, 0x02, "ECN bits were not delivered");
  assert_eq!(got[0].0.as_slice(), b"ecn".as_slice());

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");

  let Some((server6, server6_addr)) = bound_v6(&driver) else {
    return;
  };
  let (client6, client6_addr) =
    bound_v6(&driver).expect("IPv6 loopback became unavailable between binds");
  driver
    .set_tos_ecn(&client6, 0x02)
    .expect("traffic class setting failed");
  assert_eq!(
    get_opt_int(client6.raw_fd(), libc::IPPROTO_IPV6, libc::IPV6_TCLASS),
    0x02
  );
  set_opt_int(
    server6.raw_fd(),
    libc::IPPROTO_IPV6,
    libc::IPV6_RECVTCLASS,
    1,
  );
  let (res, _buf) = block_on(
    &driver,
    driver.udp_send_to(&client6, b"v6".to_vec(), server6_addr),
  );
  assert_eq!(res.expect("v6 ecn send failed"), 2);
  let got = collect_try_batch(&driver, &server6, 1);
  assert_eq!(got[0].1.addr, client6_addr);
  assert_eq!(got[0].1.len, 2);
  assert_eq!(got[0].1.ecn & 0x03, 0x02, "v6 ECN bits were not delivered");
  assert_eq!(got[0].0.as_slice(), b"v6".as_slice());

  block_on(&driver, driver.sock_close(client6)).expect("v6 client close failed");
  block_on(&driver, driver.sock_close(server6)).expect("v6 server close failed");
}

#[test]
fn udp_recv_batch_parked_cmsg_and_drain() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (server, server_addr) = bound_v4(&driver);
  let (client, client_addr) = bound_v4(&driver);
  driver
    .set_gro(&server, true)
    .expect("gro request must be accepted");
  set_opt_int(server.raw_fd(), libc::IPPROTO_IP, libc::IP_RECVTOS, 1);
  driver
    .set_tos_ecn(&client, 0x02)
    .expect("tos setting failed");

  let payload_li = [b"one".as_slice(), b"two".as_slice()];
  let got: Vec<(Vec<u8>, UdpPktMeta)> = {
    // The first poll runs against an empty socket, so the receive parks inside
    // the ring and its ancillary data is decoded by the completion instead of
    // the non-blocking fast path.
    let batch = TestBatchMut {
      slot_li: (0..4).map(|_| vec![0u8; 64]).collect(),
      meta_li: Vec::new(),
    };
    let mut fut = pin!(driver.udp_recv_batch(&server, batch));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "an empty socket must park the receive"
    );

    for payload in payload_li {
      let (res, _buf) = block_on(
        &driver,
        driver.udp_send_to(&client, payload.to_vec(), server_addr),
      );
      assert_eq!(res.expect("send failed"), payload.len());
    }

    let deadline = Instant::now() + OP_TIMEOUT;
    let (res, batch) = loop {
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => break out,
        Poll::Pending => {
          driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
          assert!(Instant::now() < deadline, "parked receive never completed");
        }
      }
    };
    let n = res.expect("parked receive failed");
    assert!(
      (1..=payload_li.len()).contains(&n),
      "parked receive reported {n} datagrams"
    );
    let mut got: Vec<(Vec<u8>, UdpPktMeta)> = (0..n)
      .map(|i| {
        let meta = batch.meta_li[i];
        (batch.slot_li[i][..meta.len].to_vec(), meta)
      })
      .collect();
    // The opportunistic drain behind the completion may leave a datagram queued.
    if got.len() < payload_li.len() {
      got.extend(collect_try_batch(
        &driver,
        &server,
        payload_li.len() - got.len(),
      ));
    }
    got
  };

  let joined: Vec<u8> = got
    .iter()
    .flat_map(|(data, _)| data.iter().copied())
    .collect();
  assert_eq!(joined.as_slice(), b"onetwo".as_slice(), "payload corrupted");
  for (data, meta) in &got {
    assert_eq!(meta.addr, client_addr, "parked receive lost the source");
    assert_eq!(meta.len, data.len());
    assert_eq!(meta.ecn & 0x03, 0x02, "ancillary ECN was not decoded");
  }

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn udp_foreign_closed_cancel_and_fd_cleanup() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  {
    let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(8));
    let (server, server_addr) = bound_v4(&driver);
    let (client, _client_addr) = bound_v4(&driver);

    // A handle adopted by another loop is rejected before any system call.
    let other = new_driver(DriverCfg::new().with_fixed_fd_cap(8));
    let foreign = open_dgram(&other, Domain::V4, &SockCfg::new());
    assert_eq!(
      driver
        .udp_local_addr(&foreign)
        .expect_err("foreign local accepted")
        .kind(),
      io::ErrorKind::InvalidInput
    );
    let (res, _buf) = block_on(
      &driver,
      driver.udp_send_to(&foreign, b"x".to_vec(), server_addr),
    );
    assert_eq!(
      res.expect_err("foreign send accepted").kind(),
      io::ErrorKind::InvalidInput
    );
    let err = driver
      .try_send_to(&foreign, b"x", server_addr)
      .expect("foreign try send must report")
      .expect_err("foreign try send accepted");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // A detached handle reports the unified closed-handle error instead of the
    // invalid-input error a foreign handle gets.
    let mut closed = open_dgram(&driver, Domain::V4, &SockCfg::new());
    if driver.backend() == LinuxBackend::Epoll {
      assert!(closed.detach_fd().is_none());
      block_on(&driver, driver.sock_close(closed)).expect("close failed");
    } else {
      let fd = closed.detach_fd().expect("detach failed");
      drop(fd);
      let err = driver
        .try_send_to(&closed, b"x", server_addr)
        .expect("closed try send must report")
        .expect_err("closed try send accepted");
      assert_eq!(
        err.kind(),
        io::ErrorKind::Other,
        "a closed handle reports the unified closed-handle error"
      );
      let (res, _buf) = block_on(
        &driver,
        driver.udp_send_to(&closed, b"x".to_vec(), server_addr),
      );
      assert_eq!(
        res.expect_err("closed send accepted").kind(),
        io::ErrorKind::Other,
        "a closed handle reports the unified closed-handle error"
      );
    }

    // In-flight receives disappear without leaking a slot or a buffer.
    {
      let mut fut = pin!(driver.udp_recv_from(&server, vec![0u8; 32]));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    {
      let batch = TestBatchMut {
        slot_li: (0..4).map(|_| vec![0u8; 32]).collect(),
        meta_li: Vec::new(),
      };
      let mut fut = pin!(driver.udp_recv_batch(&server, batch));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    check_cancel(&driver, 2);

    block_on(&driver, driver.sock_close(client)).expect("client close failed");
    block_on(&driver, driver.sock_close(server)).expect("server close failed");
    drop(other);
  }
  assert_eq!(open_fd_cnt(), base, "UDP paths leaked a descriptor");
}

/// A batch with one empty used slot is refused before the ring is touched.
///
/// The empty slot would consume a datagram without delivering it, so the whole
/// batch must fail up front, and both queued datagrams must still arrive.
#[test]
fn udp_batch_empty_slot_is_rejected_without_consuming() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (server, server_addr) = bound_v4(&driver);
  let (client, _client_addr) = bound_v4(&driver);
  for payload in [&b"a"[..], &b"b"[..]] {
    let (res, _buf) = block_on(
      &driver,
      driver.udp_send_to(&client, payload.to_vec(), server_addr),
    );
    assert_eq!(res.expect("send failed"), payload.len());
  }

  let batch = TestBatchMut {
    slot_li: vec![vec![0u8; 1], Vec::new()],
    meta_li: Vec::new(),
  };
  let (res, batch) = block_on(&driver, driver.udp_recv_batch(&server, batch));
  let err = res.expect_err("a batch with an empty slot must fail before the ring");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(
    batch.slot_li.len(),
    2,
    "the refused batch is handed back whole"
  );

  let mut first = [0u8; 1];
  let mut second = [];
  let mut buf_li = [&mut first[..], &mut second[..]];
  let mut meta_li = [EMPTY_META; 2];
  let err = driver
    .try_recv_batch(&server, &mut buf_li, &mut meta_li)
    .expect("a definite error, never WouldBlock")
    .expect_err("a batch with an empty slot must fail before the ring");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  // Neither refusal consumed a datagram: a well-formed batch sees both.
  let got = collect_try_batch(&driver, &server, 2);
  assert_eq!(got[0].0, b"a");
  assert_eq!(got[1].0, b"b");

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

fn bound_v6_mode(
  driver: &LinuxDriver,
  v6_only: bool,
  bind_str: &str,
) -> Option<(LinuxSock, SocketAddr)> {
  let cfg = SockCfg::new()
    .with_v6_only(Some(v6_only))
    .with_dont_frag(true)
    .with_reuse_addr_port();
  let sock = match driver.sock_open(Domain::V6, SockType::Dgram, &cfg) {
    Ok(unbound) => driver.sock_adopt(unbound).expect("v6 adopt failed"),
    Err(err) if err.raw_os_error() == Some(libc::EAFNOSUPPORT) => {
      eprintln!("skipping IPv6 case: {err}");
      return None;
    }
    Err(err) => panic!("v6 socket open failed: {err}"),
  };
  let addr: SocketAddr = bind_str.parse().expect("bad v6 bind address");
  match driver.udp_bind(&sock, addr) {
    Ok(()) => {}
    Err(err)
      if matches!(
        err.raw_os_error(),
        Some(libc::EADDRNOTAVAIL | libc::EAFNOSUPPORT | libc::ENETUNREACH)
      ) =>
    {
      eprintln!("skipping IPv6 case: {err}");
      let _ = block_on(driver, driver.sock_close(sock));
      return None;
    }
    Err(err) => panic!("v6 bind failed: {err}"),
  }
  let local = driver.udp_local_addr(&sock).expect("v6 local failed");
  Some((sock, local))
}

fn verify_udp_dual_stack_on(driver: &LinuxDriver) {
  let Some((server, server_addr)) = bound_v6_mode(driver, false, "[::]:0") else {
    return;
  };
  assert!(driver.dont_frag_ok(&server), "dual-stack dont_frag missing");
  let port = server_addr.port();
  assert_ne!(port, 0);

  let (c4, c4_addr) = bound_v4(driver);
  let Some((c6, c6_addr)) = bound_v6_mode(driver, true, "[::1]:0") else {
    block_on(driver, driver.sock_close(c4)).expect("v4 close failed");
    block_on(driver, driver.sock_close(server)).expect("server close failed");
    return;
  };

  let v4_dest = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
  let v6_dest: SocketAddr = format!("[::1]:{port}").parse().expect("bad v6 dest");

  // 1. IPv4 -> dual-stack [::]:port via udp_recv_from must normalize peer to SocketAddr::V4.
  let (res, _) = block_on(
    driver,
    driver.udp_send_to(&c4, b"ping-v4".to_vec(), v4_dest),
  );
  assert_eq!(res.expect("v4 send failed"), 7);
  let (res, buf) = block_on(driver, driver.udp_recv_from(&server, vec![0u8; 32]));
  let (n, peer) = res.expect("dual-stack recv_from failed");
  assert_eq!(&buf[..n], b"ping-v4");
  assert_eq!(peer, c4_addr);
  assert!(peer.is_ipv4(), "mapped v4 peer must normalize to V4");

  // 2. Dual-stack server replies directly to SocketAddr::V4 via udp_send_to + udp_send_vec_to.
  let (res, _) = block_on(
    driver,
    driver.udp_send_to(&server, b"pong-v4".to_vec(), peer),
  );
  assert_eq!(res.expect("dual-stack send_to v4 failed"), 7);
  let (res, buf) = block_on(driver, driver.udp_recv_from(&c4, vec![0u8; 32]));
  let (n, back_peer) = res.expect("v4 client recv failed");
  assert_eq!(&buf[..n], b"pong-v4");
  assert_eq!(back_peer, v4_dest);

  let segs: [&[u8]; 2] = [b"vec-", b"v4"];
  let (res, _) = block_on(driver, driver.udp_send_vec_to(&server, segs, peer));
  assert_eq!(res.expect("dual-stack send_vec_to v4 failed"), 6);
  let dst = [vec![0u8; 16]];
  let (res, dst) = block_on(driver, driver.udp_recv_vec_from(&c4, dst));
  let (n, _) = res.expect("v4 recv_vec_from failed");
  assert_eq!(&dst[0][..n], b"vec-v4");

  // 3. IPv6 -> dual-stack [::]:port via udp_recv_meta_from and batch echo back.
  let (res, _) = block_on(
    driver,
    driver.udp_send_to(&c6, b"ping-v6".to_vec(), v6_dest),
  );
  assert_eq!(res.expect("v6 send failed"), 7);
  let (res, buf) = block_on(driver, driver.udp_recv_meta_from(&server, vec![0u8; 32]));
  let meta = res.expect("dual-stack recv_meta_from failed");
  assert_eq!(&buf[..meta.len], b"ping-v6");
  assert_eq!(meta.addr, c6_addr);
  assert!(meta.addr.is_ipv6());

  // 4. Batch send from dual-stack [::]:port to mixed [V4, V6] peers in one call.
  let batch = TestBatch {
    pkt_li: vec![b"mix-v4".to_vec(), b"mix-v6".to_vec()],
    addr_li: vec![c4_addr, c6_addr],
  };
  let (res, _) = block_on(driver, driver.udp_send_batch(&server, batch));
  assert_eq!(res.expect("mixed batch send failed"), 2);
  let (res, b4) = block_on(driver, driver.udp_recv_from(&c4, vec![0u8; 16]));
  assert_eq!(&b4[..res.expect("c4 mixed recv").0], b"mix-v4");
  let (res, b6) = block_on(driver, driver.udp_recv_from(&c6, vec![0u8; 16]));
  assert_eq!(&b6[..res.expect("c6 mixed recv").0], b"mix-v6");

  // 5. Dual-stack udp_recv_vec_from normalizes IPv4 peer to SocketAddr::V4.
  let (res, _) = block_on(driver, driver.udp_send_to(&c4, b"rv4".to_vec(), v4_dest));
  assert_eq!(res.expect("v4 send for vec"), 3);
  let rdst = [vec![0u8; 16]];
  let (res, rdst) = block_on(driver, driver.udp_recv_vec_from(&server, rdst));
  let (n, vec_peer) = res.expect("dual-stack recv_vec_from failed");
  assert_eq!(&rdst[0][..n], b"rv4");
  assert_eq!(vec_peer, c4_addr);

  // 5b. Dual-stack udp_recv_batch + try_send_to normalize IPv4 peer to SocketAddr::V4.
  assert_eq!(
    driver
      .try_send_to(&c4, b"batch4", v4_dest)
      .transpose()
      .expect("try_send_to v4 failed"),
    Some(6)
  );
  let rbatch = TestBatchMut {
    slot_li: vec![vec![0u8; 16]],
    meta_li: Vec::new(),
  };
  let (res, rbatch) = block_on(driver, driver.udp_recv_batch(&server, rbatch));
  assert_eq!(res.expect("dual-stack udp_recv_batch failed"), 1);
  assert_eq!(&rbatch.slot_li[0][..rbatch.meta_li[0].len], b"batch4");
  assert_eq!(rbatch.meta_li[0].addr, c4_addr);
  assert_eq!(
    driver
      .try_send_to(&server, b"try4", c4_addr)
      .transpose()
      .expect("dual-stack try_send_to v4 failed"),
    Some(4)
  );
  let (res, got_try) = block_on(driver, driver.udp_recv_from(&c4, vec![0u8; 16]));
  assert_eq!(&got_try[..res.expect("c4 recv try4").0], b"try4");

  // 6. Dual-stack udp_connect to SocketAddr::V4 works and preserves canonical peer.
  let Some((dual_cli, _)) = bound_v6_mode(driver, false, "[::]:0") else {
    block_on(driver, driver.sock_close(c4)).expect("v4 close failed");
    block_on(driver, driver.sock_close(c6)).expect("v6 close failed");
    block_on(driver, driver.sock_close(server)).expect("server close failed");
    return;
  };
  driver
    .udp_connect(&dual_cli, c4_addr)
    .expect("dual-stack udp_connect to V4 failed");
  let (res, _) = block_on(
    driver,
    driver.udp_send_connected(&dual_cli, b"conn4".to_vec()),
  );
  assert_eq!(res.expect("dual-stack connected send failed"), 5);
  let (res, got) = block_on(driver, driver.udp_recv_from(&c4, vec![0u8; 16]));
  let (n, _) = res.expect("c4 recv from connected dual-stack failed");
  assert_eq!(&got[..n], b"conn4");

  // 7. v6_only = Some(true) strictly isolates IPv4 destinations.
  let err_conn = driver
    .udp_connect(&c6, c4_addr)
    .expect_err("v6_only=true socket must reject IPv4 connect");
  assert!(
    err_conn.kind() == ErrorKind::InvalidInput
      || matches!(
        err_conn.raw_os_error(),
        Some(libc::EAFNOSUPPORT | libc::EINVAL | libc::ENETUNREACH)
      ),
    "unexpected v6_only=true udp_connect error: {err_conn}"
  );
  let (res, _) = block_on(driver, driver.udp_send_to(&c6, b"no".to_vec(), c4_addr));
  let err_send = res.expect_err("v6_only=true socket must reject IPv4 send_to");
  assert!(
    err_send.kind() == ErrorKind::InvalidInput
      || matches!(
        err_send.raw_os_error(),
        Some(libc::EAFNOSUPPORT | libc::EINVAL | libc::ENETUNREACH)
      ),
    "unexpected v6_only=true udp_send_to error: {err_send}"
  );
  // Sending from IPv4 to a v6_only=true listener port must not arrive on c6.
  let c6_v4_target = SocketAddr::from((Ipv4Addr::LOCALHOST, c6_addr.port()));
  let _ = block_on(
    driver,
    driver.udp_send_to(&c4, b"drop".to_vec(), c6_v4_target),
  );
  let mut scratch = [0u8; 16];
  assert!(
    driver.try_recv_from(&c6, &mut scratch).is_none(),
    "v6_only=true socket must not receive IPv4 traffic"
  );

  block_on(driver, driver.sock_close(dual_cli)).expect("dual_cli close failed");
  block_on(driver, driver.sock_close(c4)).expect("v4 close failed");
  block_on(driver, driver.sock_close(c6)).expect("v6 close failed");
  block_on(driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn udp_dual_stack_v6_mapping_and_v6_only_isolation() {
  let _lock = fd_lock();
  #[cfg(feature = "uring")]
  if let Some(driver) = try_driver(LinuxBackend::IoUring) {
    verify_udp_dual_stack_on(&driver);
  }
  #[cfg(feature = "poll")]
  if let Some(driver) = try_driver(LinuxBackend::Epoll) {
    verify_udp_dual_stack_on(&driver);
  }
}

#[test]
fn udp_multi_source_explicit_ip_bind_with_reuseport_freebind_dont_frag() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let cfg_v4 = SockCfg::new()
    .with_reuse_addr_port()
    .with_freebind(true)
    .with_dont_frag(true);
  let s1 = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Dgram, &cfg_v4)
        .expect("s1 open failed"),
    )
    .expect("s1 adopt failed");
  let a1: SocketAddr = "127.0.0.1:0".parse().expect("bad addr");
  driver.udp_bind(&s1, a1).expect("s1 bind failed");
  let bound1 = driver.udp_local_addr(&s1).expect("s1 local failed");
  assert!(driver.dont_frag_ok(&s1));
  assert_eq!(
    get_opt_int(s1.raw_fd(), libc::SOL_SOCKET, libc::SO_REUSEPORT),
    1
  );
  assert_eq!(
    get_opt_int(s1.raw_fd(), libc::IPPROTO_IP, libc::IP_FREEBIND),
    1
  );

  // Second socket explicitly bound to the same local IP and port via SO_REUSEPORT.
  let s2 = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Dgram, &cfg_v4)
        .expect("s2 open failed"),
    )
    .expect("s2 adopt failed");
  driver
    .udp_bind(&s2, bound1)
    .expect("s2 reuseport bind failed");
  assert_eq!(driver.udp_local_addr(&s2).expect("s2 local failed"), bound1);
  assert!(driver.dont_frag_ok(&s2));

  // Non-local IP bind works when IP_FREEBIND is enabled.
  let s3 = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Dgram, &cfg_v4)
        .expect("s3 open failed"),
    )
    .expect("s3 adopt failed");
  let nonlocal: SocketAddr = format!("192.0.2.1:{}", bound1.port())
    .parse()
    .expect("bad nonlocal addr");
  match driver.udp_bind(&s3, nonlocal) {
    Ok(()) => assert_eq!(driver.udp_local_addr(&s3).expect("s3 local"), nonlocal),
    Err(err) if matches!(err.raw_os_error(), Some(libc::EPERM | libc::EACCES)) => {
      eprintln!("skipping freebind non-local check: {err}");
    }
    Err(err) => panic!("freebind bind failed unexpectedly: {err}"),
  }

  block_on(&driver, driver.sock_close(s1)).expect("s1 close failed");
  block_on(&driver, driver.sock_close(s2)).expect("s2 close failed");
  block_on(&driver, driver.sock_close(s3)).expect("s3 close failed");
}
