#![cfg(all(target_os = "linux", feature = "uds"))]
#![cfg(not(miri))]

//! Unix-domain socket integration tests for the `io_uring` backend.
//!
//! Every case runs against a private loop on the test thread, so bind, listen,
//! connect and accept are interleaved by hand exactly as a single-core runtime
//! would interleave them.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
pub mod support;

use std::{
  env, fs,
  future::Future,
  io,
  ops::Deref,
  os::fd::RawFd,
  path::{Path, PathBuf},
  pin::pin,
  process,
  sync::atomic::{AtomicU32, Ordering},
  task::{Context, Poll, Waker},
  thread,
  time::Instant,
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxSock};
use hio_trait::{Domain, IoDriver, IoError, NetDriver, PathView, Shutdown, SockType, UdsDriver};
use support::{
  OP_TIMEOUT, WAIT_SLICE, block_on, check_cancel, default_driver,
  fd::{fd_lock, open_fd_cnt},
};

/// Borrows `path` as the contract view.
fn vp<T: AsRef<Path> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

/// Reports whether `fd` no longer names an open descriptor.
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

/// Process-unique suffix for one test socket address.
#[expect(
  clippy::disallowed_types,
  reason = "parallel test threads share one socket-name sequence"
)]
fn next_id() -> u32 {
  static CNT: AtomicU32 = AtomicU32::new(0);
  CNT.fetch_add(1, Ordering::Relaxed)
}

/// Socket file removed when the test ends.
struct SocketPath(PathBuf);

impl SocketPath {
  /// Builds one unused filesystem path under the temporary directory.
  fn new(tag: &str) -> Self {
    let id = next_id();
    Self(env::temp_dir().join(format!("hio_uds_{}_{tag}_{id}.sock", process::id())))
  }
}

impl Deref for SocketPath {
  type Target = Path;

  #[inline]
  fn deref(&self) -> &Path {
    &self.0
  }
}

impl AsRef<Path> for SocketPath {
  #[inline]
  fn as_ref(&self) -> &Path {
    &self.0
  }
}

impl Drop for SocketPath {
  fn drop(&mut self) {
    let _ = fs::remove_file(&self.0);
  }
}

/// Sends one SSH agent style frame: a big-endian length then the body.
fn send_frame(driver: &LinuxDriver, sock: &LinuxSock, body: &[u8]) {
  let len = u32::try_from(body.len()).expect("frame body is too long");
  let mut frame = Vec::with_capacity(4 + body.len());
  frame.extend_from_slice(&len.to_be_bytes());
  frame.extend_from_slice(body);
  let (res, _buf) = block_on(driver, driver.uds_send(sock, frame));
  assert_eq!(res.expect("frame send failed"), 4 + body.len());
}

/// Receives one SSH agent style frame and returns its body.
fn read_frame(driver: &LinuxDriver, sock: &LinuxSock) -> Vec<u8> {
  let (res, header) = block_on(driver, driver.uds_recv(sock, vec![0u8; 4]));
  let got = res.expect("frame header receive failed");
  assert_eq!(got, 4, "frame header was truncated");
  let len = usize::try_from(u32::from_be_bytes([
    header[0], header[1], header[2], header[3],
  ]))
  .expect("frame length does not fit this platform");
  let (res, body) = block_on(driver, driver.uds_recv(sock, vec![0u8; len]));
  let got = res.expect("frame body receive failed");
  assert_eq!(got, len, "frame body was truncated");
  body[..got].to_vec()
}

#[test]
fn filesystem_round_trip_framing_and_eof() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let path = SocketPath::new("loop");
  {
    let driver = default_driver();
    let listener = driver.uds_bind(vp(&path)).expect("bind failed");
    driver.uds_listen(&listener, 128).expect("listen failed");

    let client = block_on(&driver, driver.uds_connect(vp(&path))).expect("connect failed");
    let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("accept failed");
    assert_eq!(unbound.domain(), Domain::V4);
    assert_eq!(unbound.sock_type(), SockType::Stream);
    let server = driver.sock_adopt(unbound).expect("adopt failed");

    // An SSH agent exchange: request, answer, then the reverse direction.
    let request = b"\x0bidentities";
    send_frame(&driver, &client, request);
    assert_eq!(read_frame(&driver, &server).as_slice(), request.as_slice());
    let answer = b"\x0ctwo-keys";
    send_frame(&driver, &server, answer);
    assert_eq!(read_frame(&driver, &client).as_slice(), answer.as_slice());

    let (res, _buf) = block_on(&driver, driver.uds_send(&client, b"ping".to_vec()));
    assert_eq!(res.expect("client send failed"), 4);
    // A zero-length buffer with spare capacity is grown to the received bytes.
    let (res, buf) = block_on(&driver, driver.uds_recv(&server, Vec::with_capacity(16)));
    let got = res.expect("server receive failed");
    let expected = b"ping".as_slice();
    assert!(got == expected.len() && buf.len() == got && buf.as_slice() == expected);

    // A write shutdown surfaces as a clean zero-byte read on the peer.
    block_on(&driver, driver.uds_shutdown(&client, Shutdown::Write)).expect("shutdown failed");
    let (res, _buf) = block_on(&driver, driver.uds_recv(&server, vec![0u8; 8]));
    assert_eq!(res.expect("end-of-stream receive failed"), 0);

    let client_fd = client.raw_fd();
    let server_fd = server.raw_fd();
    block_on(&driver, driver.sock_close(client)).expect("client close failed");
    block_on(&driver, driver.sock_close(server)).expect("server close failed");
    block_on(&driver, driver.sock_close(listener)).expect("listener close failed");
    assert_fd_closed(client_fd);
    assert_fd_closed(server_fd);
  }
  assert_eq!(
    open_fd_cnt(),
    base,
    "filesystem round trip leaked a descriptor"
  );
}

#[test]
fn abstract_namespace_round_trip() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let name = format!("\0hio_uds_abs_{}_{}", process::id(), next_id());
  let path = Path::new(&name);
  {
    let driver = default_driver();
    let listener = driver.uds_bind(vp(path)).expect("abstract bind failed");
    driver.uds_listen(&listener, 64).expect("listen failed");

    let client = block_on(&driver, driver.uds_connect(vp(path))).expect("connect failed");
    let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("accept failed");
    let server = driver.sock_adopt(unbound).expect("adopt failed");

    send_frame(&driver, &client, b"abstract-request");
    assert_eq!(
      read_frame(&driver, &server).as_slice(),
      b"abstract-request".as_slice()
    );
    send_frame(&driver, &server, b"abstract-answer");
    assert_eq!(
      read_frame(&driver, &client).as_slice(),
      b"abstract-answer".as_slice()
    );

    block_on(&driver, driver.uds_shutdown(&client, Shutdown::Both)).expect("shutdown failed");
    block_on(&driver, driver.sock_close(client)).expect("client close failed");
    block_on(&driver, driver.sock_close(server)).expect("server close failed");
    block_on(&driver, driver.sock_close(listener)).expect("listener close failed");
  }
  assert_eq!(
    open_fd_cnt(),
    base,
    "abstract round trip leaked a descriptor"
  );
}

#[test]
fn stale_socket_cleanup_and_safety() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let driver = default_driver();

  // A dropped listener leaves its socket file behind, and the next bind of the
  // same path reclaims it.
  let stale = SocketPath::new("stale");
  {
    let listener = driver.uds_bind(vp(&stale)).expect("first bind failed");
    driver
      .uds_listen(&listener, 8)
      .expect("first listen failed");
    drop(listener);
  }
  assert!(stale.exists(), "a dropped listener removed its socket file");
  let listener = driver
    .uds_bind(vp(&stale))
    .expect("stale socket was not reclaimed");
  driver
    .uds_listen(&listener, 8)
    .expect("second listen failed");
  block_on(&driver, driver.sock_close(listener)).expect("stale close failed");

  // A live listener keeps its path and still serves new connections.
  let live = SocketPath::new("live");
  let listener = driver.uds_bind(vp(&live)).expect("live bind failed");
  driver.uds_listen(&listener, 8).expect("live listen failed");
  let err = driver
    .uds_bind(vp(&live))
    .err()
    .expect("a live listener was reclaimed");
  assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
  assert!(
    live.exists(),
    "a rejected bind removed the live socket file"
  );

  let client = block_on(&driver, driver.uds_connect(vp(&live))).expect("connect failed");
  let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("accept failed");
  let server = driver.sock_adopt(unbound).expect("adopt failed");
  let (res, _buf) = block_on(&driver, driver.uds_send(&client, b"ok".to_vec()));
  assert_eq!(res.expect("send failed"), 2);
  let (res, buf) = block_on(&driver, driver.uds_recv(&server, vec![0u8; 4]));
  let got = res.expect("receive failed");
  assert_eq!(&buf[..got], b"ok".as_slice());
  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
  block_on(&driver, driver.sock_close(listener)).expect("live close failed");

  // A regular file at the path is never mistaken for a stale socket.
  let file = SocketPath::new("file");
  fs::write(&file, b"keep").expect("file write failed");
  let err = driver
    .uds_bind(vp(&file))
    .err()
    .expect("a regular file was bound");
  assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
  assert_eq!(
    fs::read(&file).expect("file read failed"),
    b"keep".as_slice(),
    "a rejected bind removed or changed the regular file"
  );

  drop(driver);
  assert_eq!(open_fd_cnt(), base, "stale handling leaked a descriptor");
}

#[test]
fn invalid_socket_path_rejected() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let driver = default_driver();
  let long = "x".repeat(200);
  let too_long = format!("\0{}", "y".repeat(200));
  let case_li = [
    Path::new(""),
    Path::new("bad\0path"),
    Path::new(&long),
    Path::new("\0"),
    Path::new(&too_long),
  ];
  for path in case_li {
    let err = driver
      .uds_bind(vp(path))
      .err()
      .expect("an invalid path was bound");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "path {path:?}");
    let err = block_on(&driver, driver.uds_connect(vp(path)))
      .err()
      .expect("an invalid path was connected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "path {path:?}");
  }
  drop(driver);
  assert_eq!(open_fd_cnt(), base, "a rejected path leaked a descriptor");
}

#[test]
fn foreign_closed_and_cancel_op() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  {
    let driver = default_driver();
    let other = default_driver();

    // A handle adopted by another loop is rejected before any descriptor use.
    let foreign_path = SocketPath::new("foreign");
    let foreign = other
      .uds_bind(vp(&foreign_path))
      .expect("foreign bind failed");
    let err = driver
      .uds_listen(&foreign, 8)
      .expect_err("a foreign listener was accepted");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    block_on(&other, other.sock_close(foreign)).expect("foreign close failed");

    // A handle whose descriptor was detached is closed and rejected.
    let closed_path = SocketPath::new("closed");
    let mut closed = driver.uds_bind(vp(&closed_path)).expect("bind failed");
    if driver.backend() == LinuxBackend::Epoll {
      assert!(closed.detach_fd().is_none());
      block_on(&driver, driver.sock_close(closed)).expect("close failed");
    } else {
      let raw = closed.detach_fd().expect("detach failed");
      drop(raw);
      let err = driver
        .uds_listen(&closed, 8)
        .expect_err("a closed handle was accepted");
      assert_eq!(
        err.kind(),
        io::ErrorKind::Other,
        "a closed handle reports the unified closed-handle error"
      );
      drop(closed);
    }

    // A pending accept is cancelled and releases both its slot and descriptor.
    let accept_path = SocketPath::new("cancel-accept");
    let listener = driver.uds_bind(vp(&accept_path)).expect("bind failed");
    driver.uds_listen(&listener, 8).expect("listen failed");
    {
      let mut fut = pin!(driver.uds_accept_unbound(&listener));
      assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    check_cancel(&driver, 1);
    block_on(&driver, driver.sock_close(listener)).expect("listener close failed");

    // A full backlog keeps the second connect pending, and cancelling it
    // releases its descriptor instead of leaving the number to the kernel.
    let connect_path = SocketPath::new("cancel-connect");
    let listener = driver.uds_bind(vp(&connect_path)).expect("bind failed");
    driver.uds_listen(&listener, 0).expect("listen failed");
    let queued = block_on(&driver, driver.uds_connect(vp(&connect_path))).expect("connect failed");
    {
      let mut fut = pin!(driver.uds_connect(vp(&connect_path)));
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "a connect completed on a full backlog"
      );
    }
    check_cancel(&driver, 2);
    block_on(&driver, driver.sock_close(queued)).expect("queued close failed");
    block_on(&driver, driver.sock_close(listener)).expect("listener close failed");

    drop(other);
    drop(driver);
  }
  assert_eq!(
    open_fd_cnt(),
    base,
    "a canceled operation leaked a descriptor"
  );
}

#[test]
fn concurrent_io_and_unbound_cross_thread() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let path = SocketPath::new("concurrent");
  {
    let driver = default_driver();
    let listener = driver.uds_bind(vp(&path)).expect("bind failed");
    driver.uds_listen(&listener, 8).expect("listen failed");
    let client = block_on(&driver, driver.uds_connect(vp(&path))).expect("connect failed");
    let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("accept failed");
    let server = driver.sock_adopt(unbound).expect("adopt failed");

    // A send and a receive stay in flight together: the receive is polled first
    // while nothing is queued, then the send, and one driver wait lands both.
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let payload = b"concurrent-ping";
    let mut recv_out = None;
    let mut send_out = None;
    {
      let mut recv_fut = pin!(driver.uds_recv(&server, vec![0u8; payload.len()]));
      let mut send_fut = pin!(driver.uds_send(&client, payload.to_vec()));
      assert!(recv_fut.as_mut().poll(&mut cx).is_pending());
      if let Poll::Ready(out) = send_fut.as_mut().poll(&mut cx) {
        send_out = Some(out);
      }
      let deadline = Instant::now() + OP_TIMEOUT;
      while recv_out.is_none() || send_out.is_none() {
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
        if recv_out.is_none()
          && let Poll::Ready(out) = recv_fut.as_mut().poll(&mut cx)
        {
          recv_out = Some(out);
        }
        if send_out.is_none()
          && let Poll::Ready(out) = send_fut.as_mut().poll(&mut cx)
        {
          send_out = Some(out);
        }
        assert!(
          Instant::now() < deadline,
          "concurrent transfer did not complete"
        );
      }
    }
    let (res, buf) = recv_out.expect("receive future did not complete");
    let got = res.expect("concurrent receive failed");
    assert_eq!(&buf[..got], payload.as_slice());
    let (res, _buf) = send_out.expect("send future did not complete");
    assert_eq!(res.expect("concurrent send failed"), payload.len());

    // A configured handle is plain ownership: it moves to a second loop on a
    // spawned thread, which adopts and closes it there.
    let client2 = block_on(&driver, driver.uds_connect(vp(&path))).expect("second connect failed");
    let unbound2 = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("second accept");
    let accepted_fd = thread::spawn(move || {
      let driver = default_driver();
      let sock = driver
        .sock_adopt(unbound2)
        .expect("cross-thread adopt failed");
      let fd = sock.raw_fd();
      block_on(&driver, driver.sock_close(sock)).expect("cross-thread close failed");
      fd
    })
    .join()
    .expect("adopt thread panicked");
    assert_fd_closed(accepted_fd);

    block_on(&driver, driver.sock_close(client2)).expect("second client close failed");
    block_on(&driver, driver.sock_close(client)).expect("client close failed");
    block_on(&driver, driver.sock_close(server)).expect("server close failed");
    block_on(&driver, driver.sock_close(listener)).expect("listener close failed");
  }
  assert_eq!(
    open_fd_cnt(),
    base,
    "concurrent or cross-thread transfer leaked a descriptor"
  );
}

#[test]
fn connect_refused_and_missing_rejected() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let bound = SocketPath::new("refused");
  let missing = SocketPath::new("missing");
  {
    let driver = default_driver();
    let listener = driver.uds_bind(vp(&bound)).expect("bind failed");

    // A bound socket that never listened refuses the connection.
    let err = block_on(&driver, driver.uds_connect(vp(&bound)))
      .err()
      .expect("connect to a non-listening socket succeeded");
    assert_eq!(err.raw_os_error(), Some(libc::ECONNREFUSED));

    // A path that names no socket reports the missing entry.
    let err = block_on(&driver, driver.uds_connect(vp(&missing)))
      .err()
      .expect("connect to a missing path succeeded");
    assert_eq!(err.kind(), io::ErrorKind::NotFound);

    block_on(&driver, driver.sock_close(listener)).expect("listener close failed");
  }
  assert_eq!(
    open_fd_cnt(),
    base,
    "a rejected connect leaked a descriptor"
  );
}

#[cfg(feature = "uring")]
#[test]
fn accept_completion_orphan_closes_fd() {
  let _lock = fd_lock();
  let base = open_fd_cnt();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let path = SocketPath::new("orphan-accept");
  {
    let Some(driver) = support::try_driver(LinuxBackend::IoUring) else {
      return;
    };
    let listener = driver.uds_bind(vp(&path)).expect("bind failed");
    driver.uds_listen(&listener, 8).expect("listen failed");
    let client = block_on(&driver, driver.uds_connect(vp(&path))).expect("connect failed");
    {
      let mut fut = pin!(driver.uds_accept_unbound(&listener));
      assert!(fut.as_mut().poll(&mut cx).is_pending());

      let deadline = Instant::now() + OP_TIMEOUT;
      let mut done = 0;
      while done == 0 {
        done = driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
        assert!(Instant::now() < deadline, "accept completion never landed");
      }
      // The future leaves scope without a second poll: the landed descriptor
      // must close right here through the operation's drop guard.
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
