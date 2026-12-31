#![cfg(all(target_os = "linux", feature = "tcp"))]
#![cfg(not(miri))]

//! Multishot managed-receive integration test.
//!
//! A sustained 64-byte echo keeps one multishot receive entry armed per
//! connection: the kernel selects the next block from the provided buffer ring
//! and reports it without a fresh submission per read.

#![expect(
  clippy::disallowed_methods,
  reason = "the test spawns a real peer thread to drive the echo"
)]
#[path = "support/drive.rs"]
mod drive;

use std::{
  fs::read_dir,
  future::Future,
  io::{Read, Write},
  net::TcpStream,
  pin::pin,
  sync::mpsc,
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use drive::block_on;
use hio_trait::{
  Domain, DriverCfg, ErrorKind, IoDriver, NetDriver, SetupTier, SockCfg, SockType, TcpDriver,
};
use hio_uring::UringDriver;

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(20);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(5);

/// Payload of one exchange, in bytes.
const MSG_LEN: usize = 64;

/// Messages the echo loop carries per connection.
const MSG_CNT: usize = 1024;

/// Builds the payload of one exchange from its sequence number.
fn payload(seq: usize) -> [u8; MSG_LEN] {
  [seq as u8; MSG_LEN]
}

/// Descriptors the process currently holds.
fn fd_cnt() -> usize {
  read_dir("/proc/self/fd")
    .expect("the tests need /proc")
    .count()
}

#[test]
fn sustained_64b_echo_keeps_one_receive_entry() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("open listener");
  let listener = driver.sock_adopt(unbound).expect("adopt listener");
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("address"))
    .expect("bind");
  driver.tcp_listen(&listener, 16).expect("listen");
  let local = driver.tcp_local_addr(&listener).expect("local address");

  let peer = thread::spawn(move || {
    let mut stream = TcpStream::connect(local).expect("client connect");
    for seq in 0..MSG_CNT {
      let sent = payload(seq);
      stream.write_all(&sent).expect("client write");
      let mut echo = [0u8; MSG_LEN];
      stream.read_exact(&mut echo).expect("client read");
      assert_eq!(echo, sent, "the echo of message {seq} was corrupted");
    }
  });

  let (unbound, _peer_addr) =
    block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let conn = driver.sock_adopt(unbound).expect("adopt connection");
  let pool = driver.buf_pool_new(8, MSG_LEN as u32).expect("buffer pool");

  for seq in 0..MSG_CNT {
    let buf = block_on(&driver, driver.tcp_recv_managed(&conn, &pool)).expect("managed receive");
    if seq == 0 {
      assert!(
        pool.pbuf_active(),
        "BufRing must be active for managed multishot receive"
      );
    }
    assert_eq!(buf.len(), MSG_LEN, "one 64-byte message per completion");
    assert_eq!(&buf[..], &payload(seq), "the payload order is preserved");
    assert!(
      driver.recv_multi_armed_cnt() > 0,
      "multishot receive must stay armed on seq={seq} without falling back to single-shot"
    );
    let (res, _buf) = block_on(&driver, driver.tcp_send(&conn, buf.to_vec()));
    assert_eq!(res.expect("echo send"), MSG_LEN);
  }
  assert_eq!(
    pool.enobuf_cnt(),
    0,
    "8-slot BufRing must sustain 64B echo without ENOBUF fallback"
  );
  assert!(
    driver.recv_multi_submit_cnt() >= 1,
    "multishot receive must submit >= 1 SQE"
  );
  assert!(
    driver.recv_multi_complete_cnt() >= MSG_CNT as u64,
    "multishot receive must reap >= MSG_CNT CQEs"
  );

  peer.join().expect("peer thread");
  block_on(&driver, driver.sock_close(conn)).expect("close connection");
  block_on(&driver, driver.sock_close(listener)).expect("close listener");
}

/// Closing a live connection retires its armed receive entry.
///
/// The same loop already holds a multishot accept entry on the listener, so the
/// close path runs the accept decoder before the receive decoder. The receive
/// tag must survive the accept decoder, otherwise the entry stays armed with
/// its descriptor reference and the connection is never closed.
#[test]
fn closing_a_connection_retires_its_armed_receive_entry() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("open listener");
  let listener = driver.sock_adopt(unbound).expect("adopt listener");
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("address"))
    .expect("bind");
  driver.tcp_listen(&listener, 16).expect("listen");
  let local = driver.tcp_local_addr(&listener).expect("local address");

  // The peer stays connected and quiet, so only the local close can retire the
  // armed receive entry.
  let (hold_tx, hold_rx) = mpsc::channel::<()>();
  let peer = thread::spawn(move || {
    let _stream = TcpStream::connect(local).expect("client connect");
    let _ = hold_rx.recv();
  });

  let (unbound, _peer_addr) =
    block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let conn = driver.sock_adopt(unbound).expect("adopt connection");
  let pool = driver.buf_pool_new(8, MSG_LEN as u32).expect("buffer pool");

  // One poll arms the entry; the caller then leaves it without consuming it.
  {
    let mut recv = pin!(driver.tcp_recv_managed(&conn, &pool));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      matches!(recv.as_mut().poll(&mut cx), Poll::Pending),
      "an idle peer parks the managed receive"
    );
  }
  assert!(
    pool.pbuf_active(),
    "BufRing must be active after arming managed receive"
  );
  for _ in 0..8 {
    if driver.recv_multi_armed_cnt() > 0 {
      break;
    }
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait");
  }
  assert!(
    driver.recv_multi_armed_cnt() > 0,
    "multishot receive must arm before close check"
  );
  assert!(
    driver.recv_multi_submit_cnt() >= 1,
    "armed multishot receive must submit >= 1 SQE"
  );

  let fd_before = fd_cnt();
  block_on(&driver, driver.sock_close(conn)).expect("close connection");
  let deadline = Instant::now() + OP_TIMEOUT;
  while driver.recv_multi_armed_cnt() > 0 {
    assert!(
      Instant::now() < deadline,
      "the closed connection's receive entry stays armed"
    );
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait");
  }
  assert!(
    driver.recv_multi_complete_cnt() >= 1,
    "retired multishot receive must reap >= 1 CQE"
  );
  assert!(
    fd_cnt() < fd_before,
    "closing the connection released its descriptor"
  );

  hold_tx.send(()).expect("release peer");
  peer.join().expect("peer thread");
  block_on(&driver, driver.sock_close(listener)).expect("close listener");
}

/// A form rejection that lands after the caller dropped its future must still
/// release the descriptor.
///
/// A listening socket rejects `recv` with `EINVAL`, which retires the multishot
/// form for the loop exactly like an old kernel does. The retired entry belongs
/// to a caller that is already gone, so nothing polls it again: it has to be
/// drained and pruned at the rejection, or its descriptor reference keeps the
/// socket pinned to the loop and `try_detach_sock` blocks forever.
#[test]
fn a_rejected_form_releases_a_dropped_receive_entry() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("open listener");
  let mut listener = driver.sock_adopt(unbound).expect("adopt listener");
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("address"))
    .expect("bind");
  driver.tcp_listen(&listener, 16).expect("listen");
  let pool = driver.buf_pool_new(8, MSG_LEN as u32).expect("buffer pool");

  // One poll arms the entry; the caller then leaves without consuming it.
  {
    let mut recv = pin!(driver.tcp_recv_managed(&listener, &pool));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      recv.as_mut().poll(&mut cx).is_pending(),
      "the arm parks on a listening socket"
    );
  }
  assert!(
    pool.pbuf_active(),
    "BufRing must be active for listener rejection check"
  );

  let deadline = Instant::now() + OP_TIMEOUT;
  loop {
    match driver.try_detach_sock(listener) {
      Ok((fd, _domain)) => {
        drop(fd);
        break;
      }
      Err((sock, err)) => {
        assert_eq!(err.kind(), ErrorKind::WouldBlock);
        assert!(
          Instant::now() < deadline,
          "the dropped receive entry never released its descriptor"
        );
        listener = sock;
        driver.submit_wait(Some(WAIT_SLICE)).expect("wait");
      }
    }
  }
  assert_eq!(
    driver.recv_multi_armed_cnt(),
    0,
    "the rejected entry leaves no armed request"
  );
}

/// Payload the kernel selected before a settle-detach cancel must survive.
///
/// The cooperative-taskrun tier completes the armed receive while the test
/// thread sleeps, leaving its completion unreaped. The detach then pauses and
/// cancels the entry instead of closing it, so the payload returns to the next
/// managed receive instead of being discarded with the entry.
#[test]
fn settle_detach_preserves_payload_selected_before_the_cancel() {
  let cfg = DriverCfg {
    setup_tier: SetupTier::Portable,
    ..DriverCfg::new()
  };
  let (driver, _wake) = UringDriver::new(&cfg).expect("io_uring driver");
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("open listener");
  let listener = driver.sock_adopt(unbound).expect("adopt listener");
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("address"))
    .expect("bind");
  driver.tcp_listen(&listener, 16).expect("listen");
  let local = driver.tcp_local_addr(&listener).expect("local address");

  // The peer connects first and only writes after the receive entry is armed,
  // so the payload lands inside the detach cancel window.
  let (go_tx, go_rx) = mpsc::channel::<()>();
  let (hold_tx, hold_rx) = mpsc::channel::<()>();
  let peer = thread::spawn(move || {
    let mut stream = TcpStream::connect(local).expect("client connect");
    let _ = go_rx.recv();
    stream.write_all(&payload(7)).expect("client write");
    let _ = hold_rx.recv();
  });

  let (unbound, _peer_addr) =
    block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let conn = driver.sock_adopt(unbound).expect("adopt connection");
  let pool = driver.buf_pool_new(8, MSG_LEN as u32).expect("buffer pool");

  // One poll opens the multishot receive entry; the caller then leaves it.
  {
    let mut recv = pin!(driver.tcp_recv_managed(&conn, &pool));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      recv.as_mut().poll(&mut cx).is_pending(),
      "an idle peer parks the managed receive"
    );
  }
  assert!(
    pool.pbuf_active(),
    "BufRing must be active for settle-detach check"
  );
  let deadline = Instant::now() + OP_TIMEOUT;
  while driver.recv_multi_armed_cnt() == 0 {
    assert!(Instant::now() < deadline, "the receive entry never armed");
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait");
  }

  go_tx.send(()).expect("release peer");
  // Let the cooperative task work complete the receive into a provided block
  // without reaping its completion.
  thread::sleep(Duration::from_millis(50));

  let conn = match block_on(&driver, driver.sock_settle_detach(conn)) {
    Ok((fd, _domain)) => {
      drop(fd);
      panic!("the settle detached while the kernel held selected payload");
    }
    Err((conn, err)) => {
      assert_eq!(
        err.kind(),
        ErrorKind::WouldBlock,
        "preserved payload reports WouldBlock"
      );
      conn
    }
  };
  let buf = block_on(&driver, driver.tcp_recv_managed(&conn, &pool)).expect("preserved receive");
  assert_eq!(
    &buf[..],
    &payload(7),
    "the payload selected before the cancel is preserved"
  );

  hold_tx.send(()).expect("release peer");
  peer.join().expect("peer thread");
  block_on(&driver, driver.sock_close(conn)).expect("close connection");
  block_on(&driver, driver.sock_close(listener)).expect("close listener");
}

#[test]
fn raw_tcp_recv_returns_ebusy_while_managed_recv_preserves_order() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("open listener");
  let listener = driver.sock_adopt(unbound).expect("adopt listener");
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("address"))
    .expect("bind");
  driver.tcp_listen(&listener, 8).expect("listen");
  let local = driver.tcp_local_addr(&listener).expect("local address");

  let total = MSG_LEN * 4;
  let expected: Vec<u8> = (0..total)
    .map(|i| (i.wrapping_mul(17) & 0xff) as u8)
    .collect();
  let to_send = expected.clone();
  let peer = thread::spawn(move || {
    let mut stream = TcpStream::connect(local).expect("client connect");
    stream.write_all(&to_send).expect("client write");
  });

  let (unbound, _) = block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let conn = driver.sock_adopt(unbound).expect("adopt connection");
  let pool = driver.buf_pool_new(8, MSG_LEN as u32).expect("buffer pool");

  let mut received = Vec::with_capacity(total);
  let first = block_on(&driver, driver.tcp_recv_managed(&conn, &pool)).expect("first managed recv");
  assert!(!first.is_empty());
  received.extend_from_slice(&first);

  let (raw_res, _) = block_on(&driver, driver.tcp_recv(&conn, vec![0u8; 16]));
  let err = raw_res.expect_err("raw tcp_recv must reject socket with active multishot receive");
  assert_eq!(err.raw_os_error(), Some(libc::EBUSY));

  while received.len() < total {
    let next =
      block_on(&driver, driver.tcp_recv_managed(&conn, &pool)).expect("subsequent managed recv");
    assert!(!next.is_empty(), "unexpected EOF at {}", received.len());
    received.extend_from_slice(&next);
  }
  assert_eq!(received, expected);

  peer.join().expect("peer thread");
  block_on(&driver, driver.sock_close(conn)).expect("close connection");
  block_on(&driver, driver.sock_close(listener)).expect("close listener");
}
