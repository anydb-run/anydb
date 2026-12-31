#![cfg(all(target_os = "linux", feature = "net"))]
#![cfg(not(miri))]

//! Linux socket, fixed-descriptor table and managed-pool integration tests.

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
  net::{TcpListener, TcpStream, UdpSocket},
  os::fd::{AsRawFd, RawFd},
  pin::pin,
  slice::from_raw_parts,
  task::{Context, Poll, Waker},
  thread,
  time::Instant,
};

use hio_linux::{LinuxBackend, LinuxManagedBuf};
#[cfg(feature = "uring")]
use hio_linux::{LinuxDriver, LinuxSock};
#[cfg(feature = "uring")]
use hio_slab::SlotKey;
use hio_trait::{
  Domain, DriverCfg, IoBuf, IoBufMut, IoDriver, IoError, NetDriver, NetStdDriver, SetLen, SockCfg,
  SockType,
};
use libc::{
  IPPROTO_IPV6, IPPROTO_TCP, IPV6_V6ONLY, SO_REUSEADDR, SO_REUSEPORT, SO_SNDBUF, SOL_SOCKET,
};
use support::{
  OP_TIMEOUT, WAIT_SLICE, block_on,
  fd::{fd_lock, open_fd_cnt},
  new_driver,
  socket::get_opt_int,
};
#[cfg(feature = "uring")]
use support::{try_uring, uring};

/// The `io_uring` socket behind a portable handle.
#[cfg(feature = "uring")]
fn uring_sock(sock: &LinuxSock) -> &hio_uring::UringSock {
  match sock {
    LinuxSock::Uring(sock) => sock,
    #[cfg(feature = "poll")]
    LinuxSock::Poll(_) => panic!("the epoll backend has no ring poll"),
  }
}

/// Waits for one submitted slot and returns its completion.
#[cfg(feature = "uring")]
fn pump_one(driver: &LinuxDriver, key: SlotKey) -> (i32, u32) {
  let deadline = Instant::now() + OP_TIMEOUT;
  loop {
    if let Some(res) = uring(driver).take_slot_res(key) {
      return res;
    }
    assert!(Instant::now() < deadline, "operation did not complete");
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
  }
}

/// An adopted socket occupies a fixed slot and reports write readiness.
#[cfg(feature = "uring")]
fn check_write_ready(driver: &LinuxDriver, sock: &LinuxSock) {
  if driver.backend() == LinuxBackend::Epoll {
    assert_eq!(sock.fixed_idx(), None);
    return;
  }
  assert!(sock.fixed_idx().is_some(), "socket missed fixed slot");
  let key = uring(driver)
    .submit_poll_sock(uring_sock(sock), libc::POLLOUT as u32)
    .expect("socket poll failed");
  let (res, _) = pump_one(driver, key);
  assert_ne!(res & libc::POLLOUT as i32, 0);
}

/// Reads one descriptor flag set.
fn fcntl_flag(fd: RawFd, cmd: libc::c_int) -> libc::c_int {
  // SAFETY: both commands used by this suite only read descriptor flags.
  unsafe { libc::fcntl(fd, cmd) }
}

/// Asserts that `fd` no longer names an open descriptor.
fn assert_fd_closed(fd: RawFd) {
  // SAFETY: `F_GETFD` only reads the descriptor flags.
  let res = unsafe { libc::fcntl(fd, libc::F_GETFD) };
  assert_eq!(res, -1, "descriptor {fd} is still open");
  assert_eq!(
    IoError::from(io::Error::last_os_error()).raw_os_error(),
    Some(libc::EBADF),
    "descriptor {fd} failed for the wrong reason"
  );
}

/// Fills one buffer with `payload`, advancing its visible length.
fn fill_buf(buf: &mut LinuxManagedBuf, payload: &[u8]) {
  // SAFETY: the loop initializes exactly `0..payload.len()`, which `set_len`
  // publishes.
  let uninit = unsafe { IoBufMut::as_uninit(buf) };
  for (dst, src) in uninit.iter_mut().zip(payload) {
    dst.write(*src);
  }
  // SAFETY: every byte below `payload.len()` was just initialized.
  unsafe { SetLen::set_len(buf, payload.len()) };
}

#[test]
fn sock_open_applies_cfg_and_cross_thread_adopt() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let cfg = SockCfg::new()
    .with_reuse_addr(true)
    .with_reuse_port(true)
    .with_nodelay(true)
    .with_snd_buf(Some(65_536))
    .with_rcv_buf(Some(65_536));
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &cfg)
    .expect("socket open failed");
  assert_eq!(unbound.domain(), Domain::V4);
  assert_eq!(unbound.sock_type(), SockType::Stream);
  let raw = unbound.as_raw_fd();
  assert_eq!(get_opt_int(raw, SOL_SOCKET, SO_REUSEADDR), 1);
  assert_eq!(get_opt_int(raw, SOL_SOCKET, SO_REUSEPORT), 1);
  assert_eq!(get_opt_int(raw, IPPROTO_TCP, libc::TCP_NODELAY), 1);
  assert!(
    get_opt_int(raw, SOL_SOCKET, SO_SNDBUF) >= 65_536,
    "send buffer was not applied"
  );
  assert!(
    get_opt_int(raw, SOL_SOCKET, libc::SO_RCVBUF) >= 65_536,
    "receive buffer was not applied"
  );
  assert_ne!(
    fcntl_flag(raw, libc::F_GETFL) & libc::O_NONBLOCK,
    0,
    "socket is blocking"
  );
  assert_ne!(
    fcntl_flag(raw, libc::F_GETFD) & libc::FD_CLOEXEC,
    0,
    "close-on-exec is not set"
  );

  // The configured handle moves by value to another thread and is adopted on a
  // loop that lives only there.
  let worker = thread::spawn(move || {
    let driver = new_driver(DriverCfg::new());
    let sock = driver
      .sock_adopt(unbound)
      .expect("cross-thread adopt failed");
    assert_eq!(sock.domain(), Domain::V4);
    block_on(&driver, driver.sock_close(sock)).expect("cross-thread close failed");
  });
  worker.join().expect("adopting thread panicked");

  // IPv6 may be absent in a sandbox, so the datagram case is skipped there.
  let v6_cfg = SockCfg::new().with_v6_only(Some(true));
  match driver.sock_open(Domain::V6, SockType::Dgram, &v6_cfg) {
    Ok(unbound) => {
      let raw = unbound.as_raw_fd();
      assert_eq!(get_opt_int(raw, IPPROTO_IPV6, IPV6_V6ONLY), 1);
      assert_eq!(unbound.sock_type(), SockType::Dgram);
      let sock = driver.sock_adopt(unbound).expect("v6 adopt failed");
      block_on(&driver, driver.sock_close(sock)).expect("v6 close failed");
    }
    Err(err) if err.raw_os_error() == Some(libc::EAFNOSUPPORT) => {
      eprintln!("skipping IPv6 case: {err}");
    }
    Err(err) => panic!("IPv6 socket open failed: {err}"),
  }
}

#[cfg(feature = "uring")]
#[test]
fn fixed_fd_reuse_poll_and_overflow_fallback() {
  let _lock = fd_lock();
  let Some(driver) = try_uring(DriverCfg::new().with_fixed_fd_cap(2)) else {
    return;
  };
  assert_eq!(uring(&driver).fixed_fd_cap(), 2);
  assert!(
    !uring(&driver).fixed_fd_active(),
    "table registered too early"
  );

  let mut sock_li = Vec::new();
  for _ in 0..3 {
    let unbound = driver
      .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
      .expect("socket open failed");
    sock_li.push(driver.sock_adopt(unbound).expect("adopt failed"));
  }
  assert!(uring(&driver).fixed_fd_active(), "table was not registered");
  assert_eq!(sock_li[0].fixed_idx(), Some(0));
  assert_eq!(sock_li[1].fixed_idx(), Some(1));
  assert_eq!(
    sock_li[2].fixed_idx(),
    None,
    "overflow did not fall back to a raw descriptor"
  );
  assert_eq!(uring(&driver).fixed_fd_live_cnt(), 2);

  // Both the fixed-index entry and the raw-descriptor fallback must be writable.
  let mask = libc::POLLOUT as u32;
  let key_li = [
    uring(&driver)
      .submit_poll_sock(uring_sock(&sock_li[0]), mask)
      .expect("fixed poll failed"),
    uring(&driver)
      .submit_poll_sock(uring_sock(&sock_li[2]), mask)
      .expect("raw poll failed"),
  ];
  for key in key_li {
    let (res, _) = pump_one(&driver, key);
    assert_ne!(
      res & libc::POLLOUT as i32,
      0,
      "poll completion missed POLLOUT: {res}"
    );
  }

  let sock0 = sock_li.remove(0);
  block_on(&driver, driver.sock_close(sock0)).expect("close failed");
  assert_eq!(uring(&driver).fixed_fd_live_cnt(), 1);

  // The released index is handed to the next socket before the table grows.
  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("socket open failed");
  let sock3 = driver.sock_adopt(unbound).expect("adopt failed");
  assert_eq!(sock3.fixed_idx(), Some(0), "released index was not reused");

  for sock in sock_li {
    block_on(&driver, driver.sock_close(sock)).expect("close failed");
  }
  block_on(&driver, driver.sock_close(sock3)).expect("close failed");
  assert_eq!(uring(&driver).fixed_fd_live_cnt(), 0);

  // A zero capacity disables registration entirely and keeps raw descriptors.
  let Some(driver) = try_uring(DriverCfg::new().with_fixed_fd_cap(0)) else {
    return;
  };
  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("socket open failed");
  let sock = driver.sock_adopt(unbound).expect("adopt failed");
  assert!(
    !uring(&driver).fixed_fd_active(),
    "empty table became active"
  );
  assert_eq!(sock.fixed_idx(), None);
  let key = uring(&driver)
    .submit_poll_sock(uring_sock(&sock), mask)
    .expect("raw poll failed");
  let (res, _) = pump_one(&driver, key);
  assert_ne!(res & libc::POLLOUT as i32, 0);
  block_on(&driver, driver.sock_close(sock)).expect("close failed");
}

#[test]
fn sock_from_std_tcp_and_udp_adopt_nonblocking() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(4));
  let listener = TcpListener::bind("127.0.0.1:0").expect("tcp bind failed");
  let addr = listener.local_addr().expect("local address failed");
  let _client = TcpStream::connect(addr).expect("connect failed");
  let (server, _peer) = listener.accept().expect("accept failed");
  assert_eq!(
    fcntl_flag(server.as_raw_fd(), libc::F_GETFL) & libc::O_NONBLOCK,
    0,
    "std stream was already non-blocking"
  );
  let sock = driver.sock_from_std_tcp(server).expect("tcp adopt failed");

  assert_ne!(
    fcntl_flag(sock.raw_fd(), libc::F_GETFL) & libc::O_NONBLOCK,
    0,
    "tcp adopt kept the stream blocking"
  );
  #[cfg(feature = "uring")]
  check_write_ready(&driver, &sock);
  let tcp_raw = sock.raw_fd();
  block_on(&driver, driver.sock_close(sock)).expect("tcp close failed");
  assert_fd_closed(tcp_raw);

  let udp = UdpSocket::bind("127.0.0.1:0").expect("udp bind failed");
  assert_eq!(
    fcntl_flag(udp.as_raw_fd(), libc::F_GETFL) & libc::O_NONBLOCK,
    0,
    "std datagram socket was already non-blocking"
  );
  let sock = driver.sock_from_std_udp(udp).expect("udp adopt failed");

  assert_ne!(
    fcntl_flag(sock.raw_fd(), libc::F_GETFL) & libc::O_NONBLOCK,
    0,
    "udp adopt kept the socket blocking"
  );
  #[cfg(feature = "uring")]
  check_write_ready(&driver, &sock);
  let udp_raw = sock.raw_fd();
  block_on(&driver, driver.sock_close(sock)).expect("udp close failed");
  assert_fd_closed(udp_raw);
}

#[test]
fn buf_pool_alloc_cap_and_reclaim_idle() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let pool = driver.buf_pool_new(4, 4096).expect("pool creation failed");
  assert_eq!(pool.buf_cap(), 4);
  assert_eq!(pool.buf_len(), 4096);

  let mut buf_li = Vec::new();
  for _ in 0..4 {
    buf_li.push(pool.alloc().expect("alloc failed"));
  }
  assert!(pool.alloc().is_err(), "over-capacity alloc succeeded");
  assert_eq!(pool.live_buf_cnt(), 4);
  assert!(pool.live_arena_cnt() >= 1, "no arena was mapped");

  let mut buf = buf_li.pop().expect("buffer missing");
  let payload: &[u8] = b"hio";
  fill_buf(&mut buf, payload);
  assert_eq!(&buf[..], payload);
  assert_eq!(<LinuxManagedBuf as AsRef<[u8]>>::as_ref(&buf), payload);
  assert_eq!(IoBuf::buf_len(&buf), payload.len());
  assert_eq!(IoBufMut::buf_cap(&buf), 4096);

  let (raw, ptr, len) = IoBuf::into_raw(buf);
  assert_eq!(len, payload.len());
  // SAFETY: the token keeps the block alive and `ptr` addresses its
  // initialized prefix.
  let seen = unsafe { from_raw_parts(ptr, len) };
  assert_eq!(seen, payload);
  // SAFETY: `raw` is the token from the decomposition just above.
  let buf = unsafe { <LinuxManagedBuf as IoBuf>::from_raw(raw) };
  assert_eq!(&buf[..], payload);

  let (raw, ptr, cap) = IoBufMut::into_raw_mut(buf);
  assert_eq!(cap, 4096);
  // SAFETY: the token keeps the block alive and `ptr` addresses its writable
  // base.
  unsafe { ptr.write(b'z') };
  // SAFETY: `raw` is the token from the decomposition just above.
  let buf = unsafe { <LinuxManagedBuf as IoBuf>::from_raw(raw) };
  assert_eq!(buf[0], b'z');
  drop(buf);

  drop(buf_li);
  assert_eq!(pool.live_buf_cnt(), 0);
  for _ in 0..16 {
    driver.reclaim_idle();
    if pool.live_arena_cnt() == 0 && pool.mapped_byte_cnt() == 0 {
      break;
    }
  }
  assert_eq!(pool.live_arena_cnt(), 0, "idle arena was not reclaimed");
  assert_eq!(pool.mapped_byte_cnt(), 0, "mapped bytes were not reclaimed");

  for (buf_cap, buf_len) in [(0u16, 4096u32), (4, 0)] {
    let err = driver
      .buf_pool_new(buf_cap, buf_len)
      .err()
      .expect("zero geometry was accepted");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  }
}

#[cfg(feature = "uring")]
#[test]
fn drop_sock_releases_slot_and_closes_fd() {
  let _lock = fd_lock();
  let Some(driver) = try_uring(DriverCfg::new().with_fixed_fd_cap(1)) else {
    return;
  };
  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("socket open failed");
  let raw = unbound.as_raw_fd();
  let sock = driver.sock_adopt(unbound).expect("adopt failed");
  assert_eq!(sock.fixed_idx(), Some(0));
  assert_eq!(uring(&driver).fixed_fd_live_cnt(), 1);

  // Dropping the handle returns the slot and closes the descriptor even though
  // no close operation was submitted.
  drop(sock);
  assert_eq!(
    uring(&driver).fixed_fd_live_cnt(),
    0,
    "dropped socket kept its slot"
  );
  assert_fd_closed(raw);

  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("socket open failed");
  let raw = unbound.as_raw_fd();
  let sock = driver.sock_adopt(unbound).expect("adopt failed");
  assert_eq!(sock.fixed_idx(), Some(0), "released slot was not reused");
  drop(sock);
  assert_fd_closed(raw);
  assert_eq!(uring(&driver).fixed_fd_live_cnt(), 0);
}

#[test]
fn drop_driver_before_sock_closes_fd_without_panic() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(1));
  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("socket open failed");
  let raw = unbound.as_raw_fd();
  let sock = driver.sock_adopt(unbound).expect("adopt failed");
  #[cfg(feature = "uring")]
  if let Some(ring) = driver.as_uring() {
    assert_eq!(ring.fixed_fd_live_cnt(), 1);
  }

  // The handle outlives its loop: the weak back-reference must not resurrect
  // the torn-down table, and the owned descriptor still closes.
  drop(driver);
  drop(sock);
  assert_fd_closed(raw);
}

#[test]
fn sock_close_polled_once_then_dropped_closes_fd() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(1));
  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("socket open failed");
  let raw = unbound.as_raw_fd();
  let sock = driver.sock_adopt(unbound).expect("adopt failed");

  let first = {
    let mut fut = pin!(driver.sock_close(sock));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    fut.as_mut().poll(&mut cx)
  };
  #[cfg(feature = "uring")]
  if let Some(ring) = driver.as_uring() {
    assert_eq!(ring.fixed_fd_live_cnt(), 0, "close kept its fixed slot");
  }
  match first {
    Poll::Ready(res) => {
      // An inline completion already owns the descriptor.
      res.expect("inline close failed");
      assert_fd_closed(raw);
    }
    Poll::Pending => {
      // The dropped future leaves the close in flight instead of cancelling it,
      // so the kernel still finishes it after one more turn.
      let deadline = Instant::now() + OP_TIMEOUT;
      loop {
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
        if fcntl_flag(raw, libc::F_GETFD) == -1 {
          break;
        }
        assert!(Instant::now() < deadline, "close never reached the kernel");
      }
      assert_fd_closed(raw);
      assert_eq!(driver.live_slot_cnt(), 0, "orphan close kept its slot");
    }
  }
}

#[test]
fn sock_open_rejects_out_of_range_buf_without_fd_leak() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let before = open_fd_cnt();
  for cfg in [
    SockCfg::new().with_snd_buf(Some(usize::MAX)),
    SockCfg::new().with_rcv_buf(Some(usize::MAX)),
  ] {
    let err = driver
      .sock_open(Domain::V4, SockType::Stream, &cfg)
      .err()
      .expect("out-of-range buffer size was accepted");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  }
  assert_eq!(
    open_fd_cnt(),
    before,
    "a rejected socket option leaked a descriptor"
  );
}

#[test]
fn oversized_pool_and_heap_token_drop() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let pool = driver.buf_pool_new(2, 100_000);
  // Only io_uring falls back to the heap beyond the largest size class.
  if driver.backend() == LinuxBackend::Epoll {
    let err = pool.err().expect("epoll accepted an oversized buffer");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    return;
  }
  let pool = pool.expect("big pool creation failed");
  let mut buf = pool.alloc().expect("big alloc failed");
  assert_eq!(IoBufMut::buf_cap(&buf), 100_000);
  assert_eq!(pool.live_arena_cnt(), 0, "heap buffer touched an arena");

  fill_buf(&mut buf, b"heap");
  let (raw, ptr, len) = IoBuf::into_raw(buf);
  assert_eq!(len, 4);
  assert_eq!(pool.live_buf_cnt(), 1, "raw token lost the rented count");
  // SAFETY: the token keeps the allocation alive and `ptr` addresses its
  // initialized prefix.
  assert_eq!(unsafe { from_raw_parts(ptr, len) }, b"heap");
  // SAFETY: `raw` is the token from the decomposition just above.
  let buf = unsafe { <LinuxManagedBuf as IoBuf>::from_raw(raw) };

  let (raw, ptr, cap) = IoBufMut::into_raw_mut(buf);
  assert_eq!(cap, 100_000);
  assert_eq!(pool.live_buf_cnt(), 1);
  // SAFETY: the token keeps the block alive and `ptr` addresses its writable
  // base.
  unsafe { ptr.write(b'z') };
  // SAFETY: `raw` is the token from the decomposition just above.
  let buf = unsafe { <LinuxManagedBuf as IoBuf>::from_raw(raw) };
  assert_eq!(buf[0], b'z');

  // An orphaned token alone still releases the rented slot.
  drop(buf);
  assert_eq!(pool.live_buf_cnt(), 0);
  let (raw, _ptr, _cap) = IoBufMut::into_raw_mut(pool.alloc().expect("big alloc failed"));
  assert_eq!(pool.live_buf_cnt(), 1);
  drop(raw);
  assert_eq!(pool.live_buf_cnt(), 0, "raw token kept the rented count");
}

#[test]
fn reclaim_idle_keeps_live_buf() {
  let _lock = fd_lock();
  let driver = new_driver(DriverCfg::new());
  let pool = driver.buf_pool_new(2, 4096).expect("pool creation failed");
  let buf = pool.alloc().expect("alloc failed");
  assert_eq!(pool.live_buf_cnt(), 1);

  // The reclaim hook is reachable through the rented buffer's shared state, and
  // a live buffer must not make it panic.
  driver.reclaim_idle();
  assert_eq!(pool.live_buf_cnt(), 1);
  assert!(pool.live_arena_cnt() >= 1);

  drop(buf);
  assert_eq!(pool.live_buf_cnt(), 0);
  driver.reclaim_idle();
  drop(pool);
  driver.reclaim_idle();
}

#[cfg(feature = "uring")]
#[test]
fn submit_poll_sock_rejects_foreign_driver() {
  let _lock = fd_lock();
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  let Some(other) = try_uring(DriverCfg::new()) else {
    return;
  };
  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("socket open failed");
  let raw = unbound.as_raw_fd();
  let sock = driver.sock_adopt(unbound).expect("adopt failed");

  let err = uring(&other)
    .submit_poll_sock(uring_sock(&sock), libc::POLLIN as u32)
    .expect_err("a foreign driver accepted the socket");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  block_on(&driver, driver.sock_close(sock)).expect("close failed");
  assert_fd_closed(raw);
}
