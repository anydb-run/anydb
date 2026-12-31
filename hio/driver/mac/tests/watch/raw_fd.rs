//! Raw descriptor watch isolation and socket rejection tests.

use super::*;

/// A `ReadWrite` wait that completes on the write side deletes only its own
/// read knote, so an independent read wait on the same descriptor stays armed.
#[test]
fn raw_readwrite_cleanup_keeps_an_independent_read_wait() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  // A stream socket is readable and writable at once, so the `ReadWrite` wait
  // completes on the write side while the read side stays unarmed.
  let (sock, peer) = make_socketpair();
  let sock_raw = sock.as_raw_fd();
  let rw_cnt = Arc::new(AtomicUsize::new(0));
  let rd_cnt = Arc::new(AtomicUsize::new(0));
  let rw_waker = counted_waker(&rw_cnt);
  let rd_waker = counted_waker(&rd_cnt);
  let mut rw_cx = Context::from_waker(&rw_waker);
  let mut rd_cx = Context::from_waker(&rd_waker);
  let mut indep = pin!(driver.raw_fd_wait(sock_raw, RawPollKind::Read));
  assert!(indep.as_mut().poll(&mut rd_cx).is_pending());

  // The `ReadWrite` future lives in its own scope, so leaving the block drops
  // it and runs the guard that releases its read direction.
  {
    let mut rw = pin!(driver.raw_fd_wait(sock_raw, RawPollKind::ReadWrite));
    assert!(rw.as_mut().poll(&mut rw_cx).is_pending());
    let deadline = Instant::now() + Duration::from_secs(2);
    drive_until(&driver, deadline, || rw_cnt.load(Ordering::Relaxed) > 0);
    let ready = match rw.as_mut().poll(&mut rw_cx) {
      Poll::Ready(res) => res.expect("the ReadWrite wait succeeds"),
      Poll::Pending => panic!("the ReadWrite wait completes once the socket is writable"),
    };
    assert!(ready.writable);
    assert!(!ready.readable);
  }

  assert_eq!(
    rd_cnt.load(Ordering::Relaxed),
    0,
    "the sibling cleanup leaves the independent wait parked"
  );
  assert!(indep.as_mut().poll(&mut rd_cx).is_pending());
  // SAFETY: `b"x"` is one readable byte and `peer` stays live across the call.
  let written = unsafe { write(peer.as_raw_fd(), b"x".as_ptr().cast(), 1) };
  assert_eq!(written, 1);
  let deadline = Instant::now() + Duration::from_secs(2);
  drive_until(&driver, deadline, || rd_cnt.load(Ordering::Relaxed) > 0);
  assert!(
    matches!(indep.as_mut().poll(&mut rd_cx), Poll::Ready(Ok(r)) if r.readable && !r.err),
    "the independent read wait is still woken after the sibling cleanup"
  );
}

/// Locks the rejection of a raw watch on a descriptor the loop adopted as a
/// socket: a same-ident knote would silently replace the socket filter's
/// `udata` and the socket would never report readiness again.
#[test]
#[cfg(feature = "net")]
fn raw_fd_wait_rejects_a_socket_of_this_loop() {
  use std::io::ErrorKind;

  use hio_trait::{Domain, NetDriver, SockCfg, SockType};

  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let sock = exec
      .driver()
      .sock_adopt(
        exec
          .driver()
          .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
          .expect("open sock"),
      )
      .expect("adopt sock");
    let err = exec
      .driver()
      .raw_fd_wait(sock.as_raw_fd(), RawPollKind::Read)
      .await
      .expect_err("an adopted socket is refused");
    assert_eq!(
      err.kind(),
      ErrorKind::InvalidInput,
      "the rejection is an invalid-input error"
    );
  });
}
