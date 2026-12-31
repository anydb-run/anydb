#![cfg(all(target_os = "macos", feature = "tcp"))]

//! Integration tests of the direct per-socket readiness state.
//!
//! The suite pins the two contracts of the lazy readiness design: a plain read
//! may use the optimistic adoption bit while a managed receive must wait for
//! the kernel byte hint, and a socket closed before its staged `EV_ADD` changes
//! reached the kernel leaves nothing behind for a later adoption to inherit.

use std::{
  future::Future,
  io,
  net::{SocketAddr, TcpListener, TcpStream},
  os::fd::{AsRawFd, RawFd},
  pin::pin,
  task::{Context, Poll, Waker},
  thread::yield_now,
  time::{Duration, Instant},
};

use hio_buf::SizeClass;
use hio_mac::{MacDriver, MacPlatform};
use hio_trait::{
  Domain, DriverCfg, IoBuf, IoDriver, IoError, IoResult, NetDriver, Platform, SockCfg, SockType,
  TcpDriver,
};

#[path = "support/net.rs"]
mod net;
mod support;

use net::{TEST_TIMEOUT, block_on, poll_once};
use support::{open_fd_cnt, process_guard};

/// Socket handle of the macOS driver.
type Sock = <MacDriver as NetDriver>::Sock;

/// Managed buffer pool of the macOS driver.
type BufPool = <MacDriver as NetDriver>::BufPool;

/// Listener backlog used by the connection tests.
const BACKLOG: i32 = 128;

/// Payload one client queues before its accepted peer is adopted.
const PAYLOAD_LEN: usize = 512;

/// Opens, binds and listens on a loopback socket.
fn listen(driver: &MacDriver, cfg: SockCfg) -> (Sock, SocketAddr) {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &cfg)
    .expect("open the listener");
  let sock = driver.sock_adopt(unbound).expect("adopt the listener");
  driver
    .tcp_bind(&sock, "127.0.0.1:0".parse().expect("loopback address"))
    .expect("bind the listener");
  driver.tcp_listen(&sock, BACKLOG).expect("listen");
  let addr = driver
    .tcp_local_addr(&sock)
    .expect("read the bound address");
  (sock, addr)
}

/// Sends every byte of `data`, honouring partial writes.
async fn send_all(driver: &MacDriver, sock: &Sock, data: &[u8]) -> IoResult<usize> {
  let mut sent = 0;
  while sent < data.len() {
    let (res, _buf) = driver.tcp_send(sock, data[sent..].to_vec()).await;
    let n = res?;
    if n == 0 {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::WriteZero,
        "the peer accepted no byte",
      )));
    }
    sent += n;
  }
  Ok(sent)
}

/// Payload used by the readiness tests.
fn payload() -> Vec<u8> {
  (0..PAYLOAD_LEN).map(|idx| (idx % 251) as u8).collect()
}

/// Waits until `fd` reports at least `want` readable bytes.
///
/// The probe never touches the loop: it reads `FIONREAD` directly, so the
/// staged `EV_ADD` changes stay pending while the loopback delivery finishes in
/// the kernel.
fn wait_readable(fd: RawFd, want: usize) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    let mut avail: libc::c_int = 0;
    // SAFETY: `fd` is a live socket and `avail` is one writable `c_int`, which
    // is exactly the argument `FIONREAD` writes.
    let rc = unsafe { libc::ioctl(fd, libc::FIONREAD as _, &raw mut avail) };
    if rc == 0 && avail.max(0) as usize >= want {
      return;
    }
    assert!(
      Instant::now() < deadline,
      "the loopback payload never reached the socket buffer"
    );
    yield_now();
  }
}

#[test]
fn plain_read_trusts_assumed_bit_while_managed_waits_for_kernel() {
  let _guard = process_guard();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let pool = driver
    .buf_pool_new(16, 65_536)
    .expect("create the managed pool");
  let (listener, addr) = listen(&driver, SockCfg::new());
  let data = payload();

  // The client queues the whole payload before its peer is accepted, so the
  // accepted socket owns bytes while its filters are still staged.
  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the client"),
    )
    .expect("adopt the client");
  block_on(&driver, &wake, driver.tcp_connect(&client, addr)).expect("connect the client");
  block_on(&driver, &wake, send_all(&driver, &client, &data)).expect("send the payload");
  let (unbound, _) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  // Settle the loop so the accepted handle is the only staged registration.
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("settle the loop");
  let server = driver.sock_adopt(unbound).expect("adopt the server");
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "adoption stages only the read filter up front"
  );
  // The send returns once the bytes left this process, not once the peer's
  // kernel queued them, so wait for the delivery without running the loop.
  wait_readable(server.as_raw_fd(), data.len());
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "the readiness probe must not submit the staged changes"
  );

  // A plain read accepts the optimistic adoption bit and reaches the kernel on
  // the first poll, without any event having been harvested for this socket.
  let Poll::Ready((res, buf)) = poll_once(&wake, driver.tcp_recv(&server, vec![0u8; 1024])) else {
    panic!("the optimistic read bit must let a queued payload through");
  };
  assert_eq!(res.expect("plain read"), data.len());
  assert_eq!(&buf[..data.len()], data.as_slice());
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "a plain read must not submit the staged changes"
  );
  // The plain read path is done with this pair.
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");

  // A managed receive ignores the optimistic bit: it parks until the kernel
  // delivers its own read edge with a byte hint, then rents the matching tier.
  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the second client"),
    )
    .expect("adopt the second client");
  block_on(&driver, &wake, driver.tcp_connect(&client, addr)).expect("connect the second client");
  block_on(&driver, &wake, send_all(&driver, &client, &data)).expect("send the second payload");
  let (unbound, _) = block_on(&driver, &wake, driver.tcp_accept_unbound(&listener))
    .expect("accept the second client");
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("settle the loop again");
  let server = driver.sock_adopt(unbound).expect("adopt the second server");

  let pending = poll_once(&wake, driver.tcp_recv_managed(&server, &pool));
  assert!(
    pending.is_pending(),
    "a managed receive must ignore the optimistic read bit"
  );
  assert_eq!(
    rented_block_cnt(&pool),
    0,
    "a parked managed receive must rent no block"
  );

  // The turn that flushes the staged filters also delivers the kernel edge.
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("flush the staged filters");
  let buf = block_on(&driver, &wake, driver.tcp_recv_managed(&server, &pool))
    .expect("receive the managed block");
  assert_eq!(
    buf.class(),
    SizeClass::K1,
    "the kernel byte hint must select the smallest covering tier"
  );
  assert_eq!(
    buf.buf_len(),
    data.len(),
    "the whole payload must be visible"
  );
  assert_eq!(buf.as_init(), data.as_slice());

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the second server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the second client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(pool);
  drop(driver);
  drop(wake);
}

/// Blocks rented by `pool` across every size class.
fn rented_block_cnt(pool: &BufPool) -> usize {
  [
    SizeClass::K1,
    SizeClass::K2,
    SizeClass::K4,
    SizeClass::K16,
    SizeClass::K64,
  ]
  .iter()
  .map(|&class| pool.live_block_cnt(class))
  .sum()
}

#[test]
fn early_close_purges_staged_registration() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

  // A handle dropped before any turn must leave neither a staged change nor a
  // live slot behind.
  let dropped = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the dropped socket"),
    )
    .expect("adopt the dropped socket");
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "adoption stages only the read filter up front"
  );
  assert_eq!(driver.ready_live_cnt(), 1, "the handle owns one slot");
  drop(dropped);
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "an early drop only marks the staged filter for the next submission"
  );
  assert_eq!(driver.ready_live_cnt(), 0, "the slot must be released");

  // The next adoption stages only its own filter, and the following submission
  // drops the stale change so it can never point a recycled descriptor number
  // at the closed handle's key.
  let kept = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the kept socket"),
    )
    .expect("adopt the kept socket");
  assert_eq!(
    driver.pending_change_cnt(),
    2,
    "the stale and the fresh filter are both staged"
  );
  // Submitting compacts the stale change and registers exactly the live handle.
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("submit the kept registration");
  assert_eq!(
    driver.pending_change_cnt(),
    0,
    "the accepted batch must leave the staged list"
  );
  block_on(&driver, &wake, driver.sock_close(kept)).expect("close the kept socket");

  // The explicit close path performs the same purge before the descriptor goes.
  let closing = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the closed socket"),
    )
    .expect("adopt the closed socket");
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "adoption stages only the read filter up front"
  );
  block_on(&driver, &wake, driver.sock_close(closing)).expect("close before any submit");
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "an explicit close only marks the staged filter"
  );
  assert_eq!(
    driver
      .flush_submit()
      .expect("compact the released registration"),
    0,
    "compaction leaves no change to submit"
  );
  assert_eq!(
    driver.pending_change_cnt(),
    0,
    "the released read filter is gone before the next registration"
  );
  assert_eq!(driver.ready_live_cnt(), 0, "no slot may stay live");
  assert!(
    driver.has_dirty_reclaim(),
    "the kept segment must ask for one reclaim pass"
  );
  driver.reclaim_idle();
  assert_eq!(driver.ready_seg_cnt(), 0, "the idle pass frees the segment");
  assert!(
    !driver.has_dirty_reclaim(),
    "a reclaimed loop must stop asking for reclaim"
  );

  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

/// A socket that outlives its loop must fail the wait instead of parking.
///
/// Nothing can arm or deliver kernel readiness for a destroyed loop, so a
/// residual handle that parks would wait forever: this is the shape the audit
/// found in `arm_write` and the readiness wait entries.
#[test]
fn residual_socket_fails_after_the_loop_is_gone() {
  use hio_reactor::net::{sock_from_std_tcp, wait_read};

  let _guard = process_guard();
  let (driver, _wake) = MacPlatform::new_driver(&DriverCfg::new()).expect("create the loop");
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the bound address");
  let _peer = TcpStream::connect(addr).expect("connect the peer");
  let (stream, _) = listener.accept().expect("accept the connection");
  let sock = sock_from_std_tcp(&*driver, stream).expect("adopt the connection");
  // An empty cache plus a dead owner is exactly the shape that used to park.
  sock.ready().clear(!0);
  drop(driver);
  let mut future = pin!(wait_read(&sock, hio_reactor::READ_MASK));
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  match future.as_mut().poll(&mut cx) {
    Poll::Ready(Err(_)) => {}
    Poll::Ready(Ok(bits)) => panic!("a dead loop reported readiness {bits:#x}"),
    Poll::Pending => panic!("a dead loop parked the wait instead of failing it"),
  }
}
