#![cfg(all(target_os = "linux", feature = "tcp"))]
#![cfg(not(miri))]

//! Loopback TCP integration tests for the `io_uring` stream backend.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
pub mod support;

use std::{
  future::Future,
  io,
  net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
  pin::pin,
  task::{Context, Waker},
  thread,
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxSock};
use hio_trait::{Domain, DriverCfg, IoBuf, NetDriver, Shutdown, SockCfg, SockType, TcpDriver};
use support::{
  block_on, check_cancel,
  fd::{fd_lock, open_fd_cnt},
  new_driver,
  socket::get_opt_int,
  try_driver,
};

/// Opens one IPv4 stream socket adopted by `driver`.
fn open_client(driver: &LinuxDriver) -> LinuxSock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("socket open failed");
  driver.sock_adopt(unbound).expect("adopt failed")
}

/// Binds and listens on an ephemeral loopback port.
fn listen_v4(driver: &LinuxDriver) -> (LinuxSock, SocketAddr) {
  let sock = open_client(driver);
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("bad loopback address");
  driver.tcp_bind(&sock, addr).expect("bind failed");
  driver.tcp_listen(&sock, 128).expect("listen failed");
  let local = driver.tcp_local_addr(&sock).expect("local address failed");
  (sock, local)
}

/// Connects one fresh socket to `addr`.
fn connect_client(driver: &LinuxDriver, addr: SocketAddr) -> LinuxSock {
  let sock = open_client(driver);
  block_on(driver, driver.tcp_connect(&sock, addr)).expect("connect failed");
  sock
}

/// Accepts one connection and adopts it on the same loop.
fn accept_one(driver: &LinuxDriver, listener: &LinuxSock) -> (LinuxSock, SocketAddr) {
  let (unbound, peer) =
    block_on(driver, driver.tcp_accept_unbound(listener)).expect("accept failed");
  (driver.sock_adopt(unbound).expect("adopt failed"), peer)
}

/// Builds one connected loopback pair owned by `driver`.
fn connected_pair(driver: &LinuxDriver) -> (LinuxSock, LinuxSock) {
  let (listener, addr) = listen_v4(driver);
  let client = connect_client(driver, addr);
  let (server, peer) = accept_one(driver, &listener);
  assert_eq!(
    peer,
    driver
      .tcp_local_addr(&client)
      .expect("client local address failed")
  );
  (client, server)
}

#[test]
fn tcp_accept_cross_thread_echo_and_shutdown() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(8));
  let (listener, addr) = listen_v4(&driver);
  assert!(addr.is_ipv4() && addr.ip().is_loopback());

  let client = connect_client(&driver, addr);
  let client_local = driver
    .tcp_local_addr(&client)
    .expect("client local address failed");
  let (unbound, peer) =
    block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept failed");
  assert_eq!(peer, client_local, "accept reported the wrong peer");

  // The accepted descriptor travels to another core and is adopted there.
  let worker = thread::spawn(move || {
    let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(4));
    let sock = driver
      .sock_adopt(unbound)
      .expect("cross-thread adopt failed");
    assert_eq!(
      driver.tcp_peer_addr(&sock).expect("peer address failed"),
      peer,
      "adopted socket lost its peer"
    );
    driver.tcp_set_nodelay(&sock, true).expect("nodelay failed");
    assert_eq!(
      get_opt_int(sock.raw_fd(), libc::IPPROTO_TCP, libc::TCP_NODELAY),
      1
    );

    let (res, buf) = block_on(&driver, driver.tcp_recv(&sock, vec![0u8; 16]));
    let res = res.expect("server receive failed");
    assert_eq!(&buf[..res], &b"ping"[..]);

    let (res, _buf) = block_on(&driver, driver.tcp_send(&sock, b"pong".to_vec()));
    assert_eq!(res.expect("server send failed"), 4);

    // The client half-close must surface as end-of-stream on this side.
    let (res, _buf) = block_on(&driver, driver.tcp_recv(&sock, vec![0u8; 8]));
    assert_eq!(res.expect("server eof receive failed"), 0);

    block_on(&driver, driver.sock_close(sock)).expect("server close failed");
  });

  let (res, _buf) = block_on(&driver, driver.tcp_send(&client, b"ping".to_vec()));
  assert_eq!(res.expect("client send failed"), 4);
  let (res, buf) = block_on(&driver, driver.tcp_recv(&client, vec![0u8; 16]));
  let res = res.expect("client receive failed");
  assert_eq!(&buf[..res], &b"pong"[..]);

  block_on(&driver, driver.tcp_shutdown(&client, Shutdown::Write)).expect("client shutdown failed");
  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  worker.join().expect("server thread panicked");

  // IPv6 runs when the sandbox provides a loopback family.
  let cfg = SockCfg::new().with_v6_only(Some(true));
  match driver.sock_open(Domain::V6, SockType::Stream, &cfg) {
    Ok(unbound) => {
      let listener = driver.sock_adopt(unbound).expect("v6 adopt failed");
      let addr: SocketAddr = "[::1]:0".parse().expect("bad v6 loopback address");
      match driver.tcp_bind(&listener, addr) {
        Ok(()) => {
          driver.tcp_listen(&listener, 8).expect("v6 listen failed");
          let local = driver.tcp_local_addr(&listener).expect("v6 local failed");
          assert!(local.is_ipv6());
          let client = driver
            .sock_open(Domain::V6, SockType::Stream, &cfg)
            .expect("v6 client open failed");
          let client = driver.sock_adopt(client).expect("v6 client adopt failed");
          block_on(&driver, driver.tcp_connect(&client, local)).expect("v6 connect failed");
          let (unbound, peer) =
            block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("v6 accept failed");
          assert_eq!(
            peer,
            driver.tcp_local_addr(&client).expect("v6 peer failed")
          );
          let server = driver.sock_adopt(unbound).expect("v6 server adopt failed");
          let (res, _buf) = block_on(&driver, driver.tcp_send(&client, b"v6".to_vec()));
          assert_eq!(res.expect("v6 send failed"), 2);
          let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 4]));
          assert_eq!(&buf[..res.expect("v6 recv failed")], &b"v6"[..]);
          block_on(&driver, driver.sock_close(client)).expect("v6 client close failed");
          block_on(&driver, driver.sock_close(server)).expect("v6 server close failed");
          block_on(&driver, driver.sock_close(listener)).expect("v6 listener close failed");
        }
        Err(err)
          if matches!(
            err.raw_os_error(),
            Some(libc::EADDRNOTAVAIL | libc::EAFNOSUPPORT | libc::ENETUNREACH)
          ) =>
        {
          eprintln!("skipping IPv6 loopback case: {err}");
        }
        Err(err) => panic!("IPv6 bind failed: {err}"),
      }
    }
    Err(err) if err.raw_os_error() == Some(libc::EAFNOSUPPORT) => {
      eprintln!("skipping IPv6 case: {err}");
    }
    Err(err) => panic!("IPv6 socket open failed: {err}"),
  }

  block_on(&driver, driver.sock_close(listener)).expect("listener close failed");
}

#[test]
fn tcp_vec_inline_two_seg_and_heap_fallback() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (client, server) = connected_pair(&driver);

  // Two segments travel inside the slot context, with no heap table.
  let payload: [&[u8]; 2] = [&b"HI"[..], &b"hio-vec"[..]];
  let (res, _payload) = block_on(&driver, driver.tcp_send_vec(&client, payload));
  assert_eq!(res.expect("inline send failed"), 9);

  let dst: [Vec<u8>; 2] = [vec![0u8; 2], vec![0u8; 7]];
  let (res, dst) = block_on(&driver, driver.tcp_recv_vec(&server, dst));
  assert_eq!(res.expect("inline recv failed"), 9);
  assert_eq!(&dst[0][..], &b"HI"[..]);
  assert_eq!(&dst[1][..], &b"hio-vec"[..]);
  assert_eq!(dst.iter().map(Vec::len).sum::<usize>(), 9);

  // Four segments spill to one heap table and still reassemble byte for byte.
  let payload: [&[u8]; 4] = [&b"aa"[..], &b"bb"[..], &b"cc"[..], &b"dd"[..]];
  let (res, _payload) = block_on(&driver, driver.tcp_send_vec(&client, payload));
  assert_eq!(res.expect("heap send failed"), 8);

  let dst: [Vec<u8>; 4] = [vec![0u8; 2], vec![0u8; 2], vec![0u8; 2], vec![0u8; 2]];
  let (res, dst) = block_on(&driver, driver.tcp_recv_vec(&server, dst));
  assert_eq!(res.expect("heap recv failed"), 8);
  let joined: Vec<u8> = dst.iter().flat_map(|buf| buf.iter().copied()).collect();
  assert_eq!(&joined[..], &b"aabbccdd"[..]);

  // An empty vector completes without touching the ring.
  let (res, empty) = block_on(&driver, driver.tcp_send_vec(&client, Vec::<&[u8]>::new()));
  assert_eq!(res.expect("empty send failed"), 0);
  assert!(empty.is_empty());
  let (res, empty) = block_on(&driver, driver.tcp_recv_vec(&server, Vec::<Vec<u8>>::new()));
  assert_eq!(res.expect("empty recv failed"), 0);
  assert!(empty.is_empty());

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn tcp_connect_with_first_payload_and_empty() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (listener, addr) = listen_v4(&driver);

  // A non-empty payload rides the handshake when the kernel supports it and
  // follows the connect completion otherwise; either way it arrives intact.
  let client = connect_client_with(&driver, addr, b"hello-tfo".to_vec());
  let (unbound, _peer) =
    block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept failed");
  let server = driver.sock_adopt(unbound).expect("adopt failed");
  let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 32]));
  let res = res.expect("server receive failed");
  assert_eq!(&buf[..res], &b"hello-tfo"[..]);
  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");

  // An empty payload takes the plain connect path and leaves a usable socket.
  let client = connect_client_with(&driver, addr, Vec::<u8>::new());
  let (unbound, _peer) =
    block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept failed");
  let server = driver.sock_adopt(unbound).expect("adopt failed");
  let (res, _buf) = block_on(&driver, driver.tcp_send(&client, b"after".to_vec()));
  assert_eq!(res.expect("send failed"), 5);
  let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 8]));
  assert_eq!(&buf[..res.expect("recv failed")], &b"after"[..]);
  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
  block_on(&driver, driver.sock_close(listener)).expect("listener close failed");
}

/// Connects one fresh socket and reports the payload the call handed back.
fn connect_client_with<B: IoBuf>(driver: &LinuxDriver, addr: SocketAddr, buf: B) -> LinuxSock {
  let offered = buf.buf_len();
  let sock = open_client(driver);
  let (res, buf) = block_on(driver, driver.tcp_connect_with(&sock, addr, buf));
  let sent = res.expect("connect_with failed");
  assert!(sent <= offered, "send reported more bytes than offered");
  drop(buf);
  sock
}

#[test]
fn tcp_accept_orphan_and_completed_drop_close_fd_no_leak() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  // Phase one: the future disappears while the accept is still in flight.
  {
    let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(8));
    let (listener, addr) = listen_v4(&driver);
    {
      let mut fut = pin!(driver.tcp_accept_unbound(&listener));
      assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    let client = TcpStream::connect(addr).expect("client connect failed");
    drop(client);
    check_cancel(&driver, 1);
    drop(listener);
  }
  assert_eq!(open_fd_cnt(), base, "orphaned accept leaked a descriptor");

  // Only a completion loop can land an accepted descriptor before the next poll.
  #[cfg(feature = "uring")]
  {
    use std::time::Instant;

    use hio_trait::IoDriver;
    use support::{OP_TIMEOUT, WAIT_SLICE, try_uring};

    let Some(driver) = try_uring(DriverCfg::new().with_fixed_fd_cap(8)) else {
      return;
    };
    let (listener, addr) = listen_v4(&driver);
    let client = TcpStream::connect(addr).expect("client connect failed");
    {
      let mut fut = pin!(driver.tcp_accept_unbound(&listener));
      assert!(fut.as_mut().poll(&mut cx).is_pending());

      let deadline = Instant::now() + OP_TIMEOUT;
      let mut done = 0;
      while done == 0 {
        done = driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
        assert!(Instant::now() < deadline, "accept completion never landed");
      }
      // The future leaves scope without a second poll: the landed descriptor
      // must close right here.
    }
    assert_eq!(driver.live_slot_cnt(), 0, "completed accept kept its slot");
    drop(client);
    block_on(&driver, driver.sock_close(listener)).expect("listener close failed");
  }
  assert_eq!(
    open_fd_cnt(),
    base,
    "unharvested accept completion leaked a descriptor"
  );
}

#[test]
fn tcp_vec_cancel_drop_frees_inline_and_heap_and_foreign_sock_rejected() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(8));
  let (client, server) = connected_pair(&driver);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  // A plain receive, an inline two-segment receive and a heap four-segment
  // receive all disappear while the kernel still owns them.
  {
    let mut fut = pin!(driver.tcp_recv(&server, vec![0u8; 16]));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  {
    let dst: [Vec<u8>; 2] = [vec![0u8; 4], vec![0u8; 4]];
    let mut fut = pin!(driver.tcp_recv_vec(&server, dst));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  {
    let dst: [Vec<u8>; 4] = [vec![0u8; 4], vec![0u8; 4], vec![0u8; 4], vec![0u8; 4]];
    let mut fut = pin!(driver.tcp_recv_vec(&server, dst));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  check_cancel(&driver, 2);

  // A socket of another loop is rejected before any descriptor is touched.
  let other = new_driver(DriverCfg::new().with_fixed_fd_cap(4));
  let err = other
    .tcp_bind(&client, "127.0.0.1:1".parse().expect("bad address"))
    .expect_err("foreign bind was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let (res, _buf) = block_on(&other, other.tcp_send(&client, b"nope".to_vec()));
  let err = res.expect_err("foreign send was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  // The managed receive path hands back a pooled buffer holding the payload.
  let pool = driver.buf_pool_new(4, 4096).expect("pool creation failed");
  let (res, _buf) = block_on(&driver, driver.tcp_send(&client, b"managed".to_vec()));
  res.expect("send failed");
  let buf =
    block_on(&driver, driver.tcp_recv_managed(&server, &pool)).expect("managed receive failed");
  assert_eq!(&*buf, &b"managed"[..]);

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
  drop(other);
  drop(driver);
  assert_eq!(
    open_fd_cnt(),
    base,
    "canceled operations leaked a descriptor"
  );
  drop(buf);
  drop(pool);
}

#[cfg(feature = "uring")]
#[test]
fn tcp_submit_all_off_inline_vec_drop_drains() {
  let _lock = fd_lock();
  let Some(driver) = support::try_uring(DriverCfg::new().with_submit_all(false)) else {
    return;
  };
  let (client, server) = connected_pair(&driver);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  // Both futures disappear while their inline two-segment tables may still sit
  // unpublished in the submission queue.
  {
    let payload: [&[u8]; 2] = [&b"ab"[..], &b"cd"[..]];
    let mut fut = pin!(driver.tcp_send_vec(&client, payload));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  {
    let dst: [Vec<u8>; 2] = [vec![0u8; 4], vec![0u8; 4]];
    let mut fut = pin!(driver.tcp_recv_vec(&server, dst));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  support::pump_until_idle(&driver);
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "orphaned inline vector kept its slot"
  );

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn tcp_send_vec_above_max_iov_restores_vector() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (client, server) = connected_pair(&driver);

  // The kernel accepts at most 1024 entries per vectored request, so the first
  // 1024 one-byte segments travel and the whole 1030-element vector returns.
  const SEG_CNT: usize = 1030;
  const KERNEL_IOV_CNT: usize = 1024;
  let expected: Vec<u8> = (0..SEG_CNT).map(|idx| (idx % 256) as u8).collect();
  let seg_li: Vec<Vec<u8>> = expected.iter().copied().map(|byte| vec![byte]).collect();

  let (res, seg_li) = block_on(&driver, driver.tcp_send_vec(&client, seg_li));
  assert_eq!(seg_li.len(), SEG_CNT, "wide send lost vector segments");
  assert!(
    seg_li
      .iter()
      .enumerate()
      .all(|(idx, seg)| seg.as_slice() == [expected[idx]]),
    "wide send altered returned vector segments"
  );
  if driver.backend() == LinuxBackend::Epoll {
    assert_eq!(
      res.expect_err("oversized writev accepted").kind(),
      io::ErrorKind::InvalidInput
    );
    return;
  }
  assert_eq!(res.expect("wide send failed"), KERNEL_IOV_CNT);

  let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; KERNEL_IOV_CNT]));
  let got = res.expect("wide receive failed");
  assert_eq!(got, KERNEL_IOV_CNT);
  assert_eq!(&buf[..got], &expected[..KERNEL_IOV_CNT]);

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn tcp_recv_vec_above_max_iov_truncates_and_resumes() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let (client, server) = connected_pair(&driver);

  // A receive vector wider than the kernel table is trimmed to its first table,
  // exactly like the send side, and the queued tail is collected by a later call.
  const SEG_CNT: usize = 1030;
  const KERNEL_IOV_CNT: usize = 1024;
  let payload: Vec<u8> = (0..SEG_CNT).map(|idx| (idx % 251) as u8).collect();
  let (res, _buf) = block_on(&driver, driver.tcp_send(&client, payload.clone()));
  assert_eq!(res.expect("wide send failed"), SEG_CNT);

  let dst: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0u8; 1]).collect();
  let (res, dst) = block_on(&driver, driver.tcp_recv_vec(&server, dst));
  assert_eq!(dst.len(), SEG_CNT, "wide receive lost vector segments");
  if driver.backend() == LinuxBackend::Epoll {
    assert_eq!(
      res.expect_err("oversized readv accepted").kind(),
      io::ErrorKind::InvalidInput
    );
    return;
  }
  assert_eq!(res.expect("wide receive failed"), KERNEL_IOV_CNT);
  let head: Vec<u8> = dst.iter().take(KERNEL_IOV_CNT).map(|seg| seg[0]).collect();
  assert_eq!(head, payload[..KERNEL_IOV_CNT]);
  assert!(
    dst[KERNEL_IOV_CNT..].iter().all(Vec::is_empty),
    "slots past the kernel table were filled"
  );

  let tail_li: Vec<Vec<u8>> = (0..SEG_CNT - KERNEL_IOV_CNT)
    .map(|_| vec![0u8; 1])
    .collect();
  let (res, tail_li) = block_on(&driver, driver.tcp_recv_vec(&server, tail_li));
  assert_eq!(
    res.expect("resumed receive failed"),
    SEG_CNT - KERNEL_IOV_CNT
  );
  let tail: Vec<u8> = tail_li.iter().map(|seg| seg[0]).collect();
  assert_eq!(tail, payload[KERNEL_IOV_CNT..]);

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn tcp_connect_refused_and_foreign_connect_with_restores_buf() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  // Reserve an ephemeral loopback port and release it again, so nothing listens
  // there when the connect is attempted.
  let probe = TcpListener::bind("127.0.0.1:0").expect("probe bind failed");
  let dead = probe.local_addr().expect("probe address failed");
  drop(probe);

  let sock = open_client(&driver);
  let err = block_on(&driver, driver.tcp_connect(&sock, dead))
    .expect_err("connect to a closed port succeeded");
  assert_eq!(err.raw_os_error(), Some(libc::ECONNREFUSED));

  // A socket of another loop rejects the call before touching the ring and
  // hands the payload back untouched.
  let other = new_driver(DriverCfg::new());
  let payload = b"kept".to_vec();
  let (res, buf) = block_on(&other, other.tcp_connect_with(&sock, dead, payload));
  let err = res.expect_err("foreign connect_with succeeded");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  assert_eq!(&buf[..], &b"kept"[..]);

  block_on(&driver, driver.sock_close(sock)).expect("client close failed");
  drop(other);
}

fn listen_v6_mode(driver: &LinuxDriver, v6_only: bool) -> Option<(LinuxSock, SocketAddr)> {
  let cfg = SockCfg::new()
    .with_v6_only(Some(v6_only))
    .with_reuse_addr(true);
  let sock = match driver.sock_open(Domain::V6, SockType::Stream, &cfg) {
    Ok(unbound) => driver.sock_adopt(unbound).expect("v6 adopt failed"),
    Err(err) if err.raw_os_error() == Some(libc::EAFNOSUPPORT) => {
      eprintln!("skipping IPv6 case: {err}");
      return None;
    }
    Err(err) => panic!("v6 socket open failed: {err}"),
  };
  let addr: SocketAddr = "[::]:0".parse().expect("bad v6 bind address");
  match driver.tcp_bind(&sock, addr) {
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
  driver.tcp_listen(&sock, 16).expect("v6 listen failed");
  let local = driver.tcp_local_addr(&sock).expect("v6 local failed");
  Some((sock, local))
}

fn verify_tcp_dual_stack_on(driver: &LinuxDriver) {
  let Some((listener, local)) = listen_v6_mode(driver, false) else {
    return;
  };
  let port = local.port();
  assert_ne!(port, 0);

  // 1. IPv4 client connects to dual-stack [::]:port; accept & peer_addr must normalize to V4.
  let c4 = connect_client(driver, SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
  let c4_local = driver.tcp_local_addr(&c4).expect("c4 local failed");
  let (s4, peer4) = accept_one(driver, &listener);
  assert!(
    peer4.is_ipv4(),
    "dual-stack accept must normalize mapped IPv4 peer"
  );
  assert_eq!(peer4, c4_local);
  assert_eq!(
    driver.tcp_peer_addr(&s4).expect("s4 peer_addr failed"),
    c4_local
  );

  let (res, _) = block_on(driver, driver.tcp_send(&c4, b"v4->6".to_vec()));
  assert_eq!(res.expect("v4->6 send failed"), 5);
  let (res, buf) = block_on(driver, driver.tcp_recv(&s4, vec![0u8; 8]));
  assert_eq!(&buf[..res.expect("s4 recv failed")], b"v4->6");
  let (res, _) = block_on(driver, driver.tcp_send(&s4, b"6->v4".to_vec()));
  assert_eq!(res.expect("6->v4 send failed"), 5);
  let (res, buf) = block_on(driver, driver.tcp_recv(&c4, vec![0u8; 8]));
  assert_eq!(&buf[..res.expect("c4 recv failed")], b"6->v4");

  // 2. IPv6 client connects to the same dual-stack [::]:port listener.
  let v6_cfg = SockCfg::new().with_v6_only(Some(true));
  let c6 = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V6, SockType::Stream, &v6_cfg)
        .expect("v6 client open"),
    )
    .expect("v6 client adopt");
  let v6_dest: SocketAddr = format!("[::1]:{port}").parse().expect("bad v6 dest");
  match block_on(driver, driver.tcp_connect(&c6, v6_dest)) {
    Ok(()) => {
      let c6_local = driver.tcp_local_addr(&c6).expect("c6 local failed");
      let (s6, peer6) = accept_one(driver, &listener);
      assert!(peer6.is_ipv6());
      assert_eq!(peer6, c6_local);
      let (res, _) = block_on(driver, driver.tcp_send(&c6, b"v6ok".to_vec()));
      assert_eq!(res.expect("v6 send failed"), 4);
      let (res, buf) = block_on(driver, driver.tcp_recv(&s6, vec![0u8; 8]));
      assert_eq!(&buf[..res.expect("s6 recv failed")], b"v6ok");
      block_on(driver, driver.sock_close(s6)).expect("s6 close failed");
    }
    Err(err)
      if matches!(
        err.raw_os_error(),
        Some(libc::EADDRNOTAVAIL | libc::EAFNOSUPPORT | libc::ENETUNREACH)
      ) =>
    {
      eprintln!("skipping IPv6 loopback connect case: {err}");
    }
    Err(err) => panic!("v6 connect failed: {err}"),
  }

  // 3. Dual-stack AF_INET6 client connects to an IPv4 listener via SocketAddr::V4.
  let (l4, l4_addr) = listen_v4(driver);
  let dual_cli_cfg = SockCfg::new().with_v6_only(Some(false));
  let dual_cli = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V6, SockType::Stream, &dual_cli_cfg)
        .expect("dual client open"),
    )
    .expect("dual client adopt");
  block_on(driver, driver.tcp_connect(&dual_cli, l4_addr))
    .expect("dual client connect to V4 failed");
  let (s_l4, peer_l4) = accept_one(driver, &l4);
  assert!(peer_l4.is_ipv4());
  assert_eq!(
    driver
      .tcp_peer_addr(&dual_cli)
      .expect("dual_cli peer failed"),
    l4_addr
  );
  let (res, _) = block_on(driver, driver.tcp_send(&dual_cli, b"d4".to_vec()));
  assert_eq!(res.expect("dual_cli send"), 2);
  let (res, buf) = block_on(driver, driver.tcp_recv(&s_l4, vec![0u8; 8]));
  assert_eq!(&buf[..res.expect("s_l4 recv")], b"d4");

  // 4. v6_only = Some(true) strictly isolates IPv4 connections.
  let Some((v6_only_listener, v6_only_addr)) = listen_v6_mode(driver, true) else {
    block_on(driver, driver.sock_close(dual_cli)).expect("dual_cli close");
    block_on(driver, driver.sock_close(s_l4)).expect("s_l4 close");
    block_on(driver, driver.sock_close(l4)).expect("l4 close");
    block_on(driver, driver.sock_close(c6)).expect("c6 close");
    block_on(driver, driver.sock_close(c4)).expect("c4 close");
    block_on(driver, driver.sock_close(s4)).expect("s4 close");
    block_on(driver, driver.sock_close(listener)).expect("listener close");
    return;
  };
  let rejected_c4 = open_client(driver);
  let v4_target = SocketAddr::from((Ipv4Addr::LOCALHOST, v6_only_addr.port()));
  let err_c4 = block_on(driver, driver.tcp_connect(&rejected_c4, v4_target))
    .expect_err("IPv4 client must not connect to v6_only=true listener");
  assert_eq!(err_c4.raw_os_error(), Some(libc::ECONNREFUSED));
  let rejected_c6 = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V6, SockType::Stream, &v6_cfg)
        .expect("v6_only client open"),
    )
    .expect("v6_only client adopt");
  let err_c6 = block_on(driver, driver.tcp_connect(&rejected_c6, l4_addr))
    .expect_err("v6_only=true client must reject IPv4 destination");
  assert!(
    err_c6.kind() == io::ErrorKind::InvalidInput
      || matches!(
        err_c6.raw_os_error(),
        Some(libc::EAFNOSUPPORT | libc::EINVAL | libc::ENETUNREACH)
      ),
    "unexpected v6_only=true connect error: {err_c6}"
  );

  block_on(driver, driver.sock_close(rejected_c6)).expect("rejected_c6 close");
  block_on(driver, driver.sock_close(rejected_c4)).expect("rejected_c4 close");
  block_on(driver, driver.sock_close(v6_only_listener)).expect("v6_only_listener close");
  block_on(driver, driver.sock_close(dual_cli)).expect("dual_cli close");
  block_on(driver, driver.sock_close(s_l4)).expect("s_l4 close");
  block_on(driver, driver.sock_close(l4)).expect("l4 close");
  block_on(driver, driver.sock_close(c6)).expect("c6 close");
  block_on(driver, driver.sock_close(c4)).expect("c4 close");
  block_on(driver, driver.sock_close(s4)).expect("s4 close");
  block_on(driver, driver.sock_close(listener)).expect("listener close");
}

#[test]
fn tcp_dual_stack_v6_mapping_and_v6_only_isolation() {
  let _lock = fd_lock();
  #[cfg(feature = "uring")]
  if let Some(driver) = try_driver(LinuxBackend::IoUring) {
    verify_tcp_dual_stack_on(&driver);
  }
  #[cfg(feature = "poll")]
  if let Some(driver) = try_driver(LinuxBackend::Epoll) {
    verify_tcp_dual_stack_on(&driver);
  }
}
