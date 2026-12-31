#![cfg(all(target_os = "linux", feature = "tcp"))]
#![cfg(all(feature = "uring", not(miri)))]

//! Loopback tests for provided-buffer receives and zero-copy sends.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
pub mod support;

use std::{
  cell::Cell,
  fs::read_to_string,
  future::Future,
  io,
  net::SocketAddr,
  os::fd::RawFd,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  thread,
  time::Instant,
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxSock};
use hio_trait::{
  Domain, DriverCfg, IoBuf, IoDriver, IoError, NetDriver, Shutdown, SockCfg, SockType, TcpDriver,
};
use hio_uring::op_code;
use libc::{RLIM_INFINITY, RLIMIT_MEMLOCK, getrlimit, rlimit};
use support::{OP_TIMEOUT, WAIT_SLICE, block_on, uring};

/// Capability bit for `CAP_IPC_LOCK` in `/proc/self/status` `CapEff`.
const CAP_IPC_LOCK_BIT: u32 = 14;

/// Creates an `io_uring`-backed driver without silent fallback or skip.
fn require_uring(cfg: DriverCfg) -> Rc<LinuxDriver> {
  LinuxDriver::with_backend(&cfg, LinuxBackend::IoUring)
    .expect("io_uring driver creation failed")
    .0
}

/// Returns whether `CAP_IPC_LOCK` is active in the current thread's `CapEff`.
fn has_cap_ipc_lock() -> bool {
  let Ok(status) =
    read_to_string("/proc/thread-self/status").or_else(|_| read_to_string("/proc/self/status"))
  else {
    return false;
  };
  for line in status.lines() {
    if let Some(hex) = line.strip_prefix("CapEff:")
      && let Ok(mask) = u64::from_str_radix(hex.trim(), 16)
    {
      return (mask & (1_u64 << CAP_IPC_LOCK_BIT)) != 0;
    }
  }
  false
}

/// Returns whether the calling thread can pin `bytes` without hitting `RLIMIT_MEMLOCK`.
fn memlock_allows(bytes: usize) -> bool {
  if has_cap_ipc_lock() {
    return true;
  }
  let mut lim = rlimit {
    rlim_cur: 0,
    rlim_max: 0,
  };
  // SAFETY: `lim` is aligned writable storage for `libc::rlimit`.
  if unsafe { getrlimit(RLIMIT_MEMLOCK, &raw mut lim) } != 0 {
    return false;
  }
  lim.rlim_cur == RLIM_INFINITY || lim.rlim_cur >= bytes as u64
}

/// Waits until every slot and every armed multishot receive entry is released
/// after canceled, orphaned or closed operations.
fn pump_until_idle(driver: &LinuxDriver) {
  let deadline = Instant::now() + OP_TIMEOUT;
  while driver.live_slot_cnt() > 0 || uring(driver).recv_multi_armed_cnt() > 0 {
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
    assert!(
      Instant::now() < deadline,
      "orphaned operation never completed"
    );
  }
}

/// Sends `payload` while the receive entry stays unpolled, and waits for both
/// the send and the selected-block completion.
///
/// The send stays staged: `submit_wait` submits it and reports both
/// completions, while `flush_submit` would reap and discard their count.
fn send_while_unpolled(
  driver: &LinuxDriver,
  sock: &LinuxSock,
  payload: &[u8],
  cx: &mut Context<'_>,
) {
  let mut send_fut = pin!(driver.tcp_send(sock, payload.to_vec()));
  assert!(
    send_fut.as_mut().poll(cx).is_pending(),
    "send resolved before its completion"
  );
  let deadline = Instant::now() + OP_TIMEOUT;
  let mut done = 0usize;
  while done < 2 {
    done += driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
    assert!(Instant::now() < deadline, "loopback byte never completed");
  }
  match send_fut.as_mut().poll(cx) {
    Poll::Ready((res, _sent)) => {
      res.expect("send failed");
    }
    Poll::Pending => panic!("send completion was reaped but the future stayed pending"),
  }
}

/// Opens one IPv4 stream socket adopted by `driver`.
fn open_client(driver: &LinuxDriver, cfg: SockCfg) -> LinuxSock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &cfg)
    .expect("socket open failed");
  driver.sock_adopt(unbound).expect("adopt failed")
}

/// Binds and listens on an ephemeral loopback port.
fn listen_v4(driver: &LinuxDriver, cfg: SockCfg) -> (LinuxSock, SocketAddr) {
  let sock = open_client(driver, cfg);
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("bad loopback address");
  driver.tcp_bind(&sock, addr).expect("bind failed");
  driver.tcp_listen(&sock, 128).expect("listen failed");
  let local = driver.tcp_local_addr(&sock).expect("local address failed");
  (sock, local)
}

/// Connects one fresh socket to `addr`.
fn connect_client(driver: &LinuxDriver, addr: SocketAddr, cfg: SockCfg) -> LinuxSock {
  let sock = open_client(driver, cfg);
  block_on(driver, driver.tcp_connect(&sock, addr)).expect("connect failed");
  sock
}

/// Accepts one connection and adopts it on the same loop.
fn accept_one(driver: &LinuxDriver, listener: &LinuxSock) -> LinuxSock {
  let (unbound, _peer) =
    block_on(driver, driver.tcp_accept_unbound(listener)).expect("accept failed");
  driver.sock_adopt(unbound).expect("adopt failed")
}

/// Builds one connected loopback pair owned by `driver`.
fn connected_pair(driver: &LinuxDriver, cfg: SockCfg) -> (LinuxSock, LinuxSock) {
  let (listener, addr) = listen_v4(driver, cfg);
  let client = connect_client(driver, addr, cfg);
  let server = accept_one(driver, &listener);
  (client, server)
}

#[test]
fn pbuf_ring_enobufs_self_heal_and_reclaim() {
  let driver = require_uring(DriverCfg::new());
  assert!(
    uring(&driver).supports_op(op_code::OP_ACCEPT),
    "io_uring must support IORING_OP_ACCEPT"
  );
  assert!(
    uring(&driver).supports_op(op_code::OP_RECV),
    "io_uring must support IORING_OP_RECV"
  );
  let (client, server) = connected_pair(&driver, SockCfg::new());
  assert!(
    !uring(&driver).accept_multi_off(),
    "multishot accept must stay enabled on Linux io_uring"
  );
  assert!(
    uring(&driver).accept_multi_submit_cnt() > 0,
    "multishot accept must submit at least one SQE"
  );
  assert!(
    uring(&driver).accept_multi_complete_cnt() > 0,
    "multishot accept must reap at least one CQE"
  );
  let pool = driver.buf_pool_new(4, 4096).expect("pool creation failed");

  // The first four receives hold one block each and empty the steady-state
  // ring; every later receive must be healed from the spare depth.
  const CHUNK_CNT: u8 = 16;
  const CHUNK_LEN: usize = 256;
  let mut expected = Vec::new();
  let mut held = Vec::new();
  for idx in 0..CHUNK_CNT {
    let chunk = vec![idx; CHUNK_LEN];
    let (res, _) = block_on(&driver, driver.tcp_send(&client, chunk.clone()));
    res.expect("send failed");
    expected.extend_from_slice(&chunk);
    let buf =
      block_on(&driver, driver.tcp_recv_managed(&server, &pool)).expect("managed receive failed");
    held.push(buf);
  }
  let mut got: Vec<u8> = held.iter().flat_map(|buf| buf.iter().copied()).collect();
  while got.len() < expected.len() {
    let buf = block_on(&driver, driver.tcp_recv_managed(&server, &pool))
      .expect("managed drain receive failed");
    got.extend_from_slice(&buf);
    held.push(buf);
  }

  assert!(
    pool
      .pbuf_active()
      .expect("provided buffer ring is unavailable"),
    "provided buffer ring is inactive"
  );
  // An incremental ring keeps one partially filled block across many
  // completions, so this workload never empties the published depth and the
  // self-healing burst only happens on a whole-block ring.
  if !pool
    .pbuf_inc()
    .expect("provided buffer ring is unavailable")
  {
    assert!(
      pool
        .enobuf_cnt()
        .expect("provided buffer ring is unavailable")
        > 0,
      "no ENOBUFS burst was forced"
    );
  }
  assert_eq!(got, expected, "managed receives lost or reordered bytes");
  assert!(
    uring(&driver).recv_multi_submit_cnt() > 0,
    "multishot receive must submit at least one SQE"
  );
  assert!(
    uring(&driver).recv_multi_complete_cnt() > 0,
    "multishot receive must reap at least one CQE"
  );
  if uring(&driver).fixed_fd_active() {
    assert!(
      uring(&driver).fixed_fd_op_cnt() > 0,
      "registered fixed-fd table must drive IOSQE_FIXED_FILE submissions"
    );
  }

  drop(held);
  driver.reclaim_idle();
  assert_eq!(pool.live_buf_cnt(), 0, "rented buffers survived their drop");
  // Every block of this size belongs to one arena, so nothing beyond it stays
  // mapped once the burst drained back to the steady-state depth.
  assert!(
    pool.mapped_byte_cnt() <= 64 * 4096,
    "the burst kept excess arenas mapped"
  );

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn pbuf_ring_cancel_recv_recycles_bid_no_leak() {
  let driver = require_uring(DriverCfg::new());
  assert!(
    uring(&driver).supports_op(op_code::OP_RECV),
    "io_uring must support IORING_OP_RECV"
  );
  let (client, server) = connected_pair(&driver, SockCfg::new());
  let pool = driver.buf_pool_new(4, 4096).expect("pool creation failed");
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  // Settle the receive form before the recycling loop. A kernel without the
  // multishot entry rejects it on the first flush and retires it, so the warmup
  // completes through the single-shot path; a kernel that accepts it leaves the
  // entry armed for the next caller instead.
  let (res, _) = block_on(&driver, driver.tcp_send(&client, vec![0xaa]));
  res.expect("warmup send failed");
  let warm = block_on(&driver, driver.tcp_recv_managed(&server, &pool))
    .expect("warmup managed receive failed");
  assert_eq!(&warm[..], &[0xaa][..], "warmup receive changed the byte");
  drop(warm);
  assert_eq!(pool.live_buf_cnt(), 0, "warmup receive kept its rental");

  // (a) A completion lands while the future is never polled again, so the
  // selected identifier must return to the ring. The loop runs past the
  // steady-state depth, proving every recycled block is reused instead of the
  // ring running out and needing a spare.
  const DROP_CNT: usize = 6;
  for idx in 0..DROP_CNT {
    {
      let mut recv_fut = pin!(driver.tcp_recv_managed(&server, &pool));
      assert!(recv_fut.as_mut().poll(&mut cx).is_pending());
      // An empty socket keeps the armed receive in flight, so this flush only
      // submits that one entry and harvests nothing.
      driver.flush_submit().expect("flush failed");
      assert_eq!(
        driver.live_slot_cnt() + uring(&driver).recv_multi_armed_cnt(),
        1,
        "armed receive owns neither a slot nor a multishot entry"
      );

      // One loopback byte makes the kernel select a block and complete the
      // armed receive while the receive future stays unpolled.
      send_while_unpolled(&driver, &client, &[idx as u8], &mut cx);
      // `recv_fut` drops here without a second poll. A single-shot entry
      // recycles its completed block on drop, while a multishot entry keeps
      // the queued block for the next caller.
    }
    if uring(&driver).recv_multi_armed_cnt() > 0 {
      // The block the kernel selected survives the dropped caller, so the next
      // receive harvests and releases it instead of the ring losing a rental.
      let buf = block_on(&driver, driver.tcp_recv_managed(&server, &pool))
        .expect("queued multishot block was lost");
      assert_eq!(buf.len(), 1, "queued multishot block lost its byte");
      drop(buf);
    }
    assert_eq!(driver.live_slot_cnt(), 0, "completed receive kept its slot");
    assert_eq!(pool.live_buf_cnt(), 0, "completed receive kept its rental");
  }
  assert_eq!(
    pool
      .enobuf_cnt()
      .expect("provided buffer ring is unavailable"),
    0,
    "steady-state ring ran out of blocks during drop recycling"
  );
  // A multishot entry outlives its callers and stays armed between iterations.
  assert!(
    uring(&driver).recv_multi_armed_cnt() > 0,
    "multishot receive must stay armed without falling back to single-shot"
  );
  assert!(
    uring(&driver).recv_multi_submit_cnt() > 0,
    "multishot receive must submit at least one SQE"
  );
  assert!(
    uring(&driver).recv_multi_complete_cnt() >= DROP_CNT as u64,
    "multishot receive must complete every dropped receive burst"
  );

  // (b) The future disappears while the receive is still in flight, so the
  // orphaned request and whatever block the kernel selects must return cleanly.
  {
    let mut fut = pin!(driver.tcp_recv_managed(&server, &pool));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    driver.flush_submit().expect("flush failed");
  }
  // The armed entry selects one block per delivery, and the dropped caller never
  // harvests either, so the next receives return them in order.
  send_while_unpolled(&driver, &client, b"late", &mut cx);
  send_while_unpolled(&driver, &client, b"next", &mut cx);
  let mut got = Vec::new();
  for _ in 0..2 {
    let buf = block_on(&driver, driver.tcp_recv_managed(&server, &pool))
      .expect("queued multishot block was lost");
    got.extend_from_slice(&buf);
  }
  assert_eq!(&got[..], &b"latenext"[..], "queued blocks lost bytes");
  assert_eq!(pool.live_buf_cnt(), 0, "queued blocks kept their rental");

  // (c) A block can land in a multishot entry no caller polls. Closing the
  // connection must return it and retire the armed entry instead of leaking
  // either.
  send_while_unpolled(&driver, &client, b"tail", &mut cx);
  assert!(
    pool.live_buf_cnt() > 0,
    "the unpolled receive never queued its block"
  );

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
  // The close above detaches the connection; pumping retires the armed entry
  // and returns the block nobody harvested.
  pump_until_idle(&driver);
  assert_eq!(
    uring(&driver).recv_multi_armed_cnt(),
    0,
    "closed socket kept its multishot entry armed"
  );
  assert_eq!(driver.live_slot_cnt(), 0, "closed socket kept a slot");
  assert_eq!(pool.live_buf_cnt(), 0, "close leaked the queued block");
}

#[test]
fn pbuf_ring_eof_returns_empty_buf_no_leak() {
  let driver = require_uring(DriverCfg::new());
  assert!(
    uring(&driver).supports_op(op_code::OP_RECV),
    "io_uring must support IORING_OP_RECV"
  );
  let (client, server) = connected_pair(&driver, SockCfg::new());
  let pool = driver.buf_pool_new(4, 4096).expect("pool creation failed");

  // A half-close turns the next provided-buffer receive into a graceful end of
  // stream, which the kernel completes without selecting a block.
  block_on(&driver, driver.tcp_shutdown(&client, Shutdown::Write)).expect("shutdown failed");
  let buf = block_on(&driver, driver.tcp_recv_managed(&server, &pool)).expect("eof receive failed");
  assert!(buf.is_empty(), "end of stream returned bytes");
  assert!(
    uring(&driver).recv_multi_submit_cnt() > 0,
    "eof managed receive must submit multishot receive SQE"
  );
  assert!(
    uring(&driver).recv_multi_complete_cnt() > 0,
    "eof managed receive must reap multishot receive CQE"
  );
  drop(buf);
  assert_eq!(pool.live_buf_cnt(), 0, "eof buffer leaked its rental");

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

#[test]
fn tcp_send_zc_large_transfer_and_small_fallback() {
  let driver = require_uring(DriverCfg::new());
  assert!(
    uring(&driver).supports_op(op_code::OP_SEND_ZC),
    "kernel must support IORING_OP_SEND_ZC"
  );
  let cfg = SockCfg::new()
    .with_snd_buf(Some(1 << 20))
    .with_rcv_buf(Some(1 << 20));
  let (client, server) = connected_pair(&driver, cfg);

  // A 64 KiB payload crosses the zero-copy threshold; a partial completion only
  // sends a prefix, so the remaining slice advances in place until complete.
  const LEN: usize = 64 * 1024;
  let pattern: Vec<u8> = (0..LEN).map(|idx| (idx % 251) as u8).collect();
  let drops = Rc::new(Cell::new(0usize));
  let zc_submit_before = uring(&driver).send_zc_submit_cnt();
  let zc_complete_before = uring(&driver).send_zc_complete_cnt();
  let zc_enomem_before = uring(&driver).send_zc_enomem_cnt();
  let mut tx_buf = DropTrackBuf::new(pattern.clone(), Rc::clone(&drops));
  let mut sent = 0usize;
  while !tx_buf.is_done() {
    let (res, back) = block_on(&driver, driver.tcp_send_zc(&client, tx_buf));
    let cnt = res.expect("zero-copy send failed");
    assert!(cnt > 0, "zero-copy send made no progress");
    tx_buf = back;
    tx_buf.advance(cnt);
    sent += cnt;
  }
  assert_eq!(sent, LEN);
  drop(tx_buf);
  assert_eq!(
    drops.get(),
    1,
    "large zero-copy buffer must drop exactly once"
  );
  assert!(
    uring(&driver).send_zc_enabled(),
    "OP_SEND_ZC must stay enabled after large transfer"
  );
  let zc_submit_delta = uring(&driver).send_zc_submit_cnt() - zc_submit_before;
  let zc_complete_delta = uring(&driver).send_zc_complete_cnt() - zc_complete_before;
  assert!(
    zc_submit_delta > 0,
    "64 KiB tcp_send_zc must submit at least one OP_SEND_ZC SQE"
  );
  assert!(
    zc_complete_delta >= zc_submit_delta,
    "every submitted OP_SEND_ZC SQE must complete"
  );
  if memlock_allows(LEN) {
    assert_eq!(
      uring(&driver).send_zc_enomem_cnt(),
      zc_enomem_before,
      "OP_SEND_ZC must not fall back with -ENOMEM when memlock allows pinning"
    );
    assert!(
      zc_complete_delta >= zc_submit_delta * 2,
      "successful OP_SEND_ZC must deliver both initial CQE and NOTIF CQE"
    );
  }

  let mut got = Vec::with_capacity(LEN);
  while got.len() < LEN {
    let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 8192]));
    let cnt = res.expect("large receive failed");
    assert!(cnt > 0, "large receive made no progress");
    got.extend_from_slice(&buf[..cnt]);
  }
  assert_eq!(got, pattern, "zero-copy transfer changed the payload");

  // A short payload stays below the threshold and takes the plain send path.
  let small_submit_before = uring(&driver).send_zc_submit_cnt();
  let small = b"tiny-zc-fallback".to_vec();
  let small_len = small.len();
  let (res, buf) = block_on(&driver, driver.tcp_send_zc(&client, small));
  assert_eq!(res.expect("small send failed"), small_len);
  assert_eq!(
    uring(&driver).send_zc_submit_cnt(),
    small_submit_before,
    "payload below SEND_ZC_MIN_LEN must bypass OP_SEND_ZC"
  );
  assert_eq!(&buf[..small_len], b"tiny-zc-fallback");
  let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 32]));
  let cnt = res.expect("small receive failed");
  assert_eq!(&buf[..cnt], b"tiny-zc-fallback");

  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}

/// Owned buffer that tracks exact drop count and supports slice advancement.
struct DropTrackBuf {
  /// Payload handed to the kernel.
  data: Vec<u8>,
  /// Consumed byte prefix across partial zero-copy sends.
  off: usize,
  /// Incremented each time an owner value drops.
  drops: Rc<Cell<usize>>,
}

impl DropTrackBuf {
  /// Wraps `data` with drop counter `drops`.
  fn new(data: Vec<u8>, drops: Rc<Cell<usize>>) -> Self {
    Self {
      data,
      off: 0,
      drops,
    }
  }

  /// Advances past `cnt` transmitted bytes.
  fn advance(&mut self, cnt: usize) {
    let next = self
      .off
      .checked_add(cnt)
      .expect("zero-copy advance overflowed");
    assert!(next <= self.data.len(), "zero-copy advance exceeded buffer");
    self.off = next;
  }

  /// Returns `true` once every byte has been handed off.
  fn is_done(&self) -> bool {
    self.off >= self.data.len()
  }
}

impl Drop for DropTrackBuf {
  fn drop(&mut self) {
    self.drops.set(self.drops.get() + 1);
  }
}

// SAFETY: `data` stays at a fixed heap allocation across `into_raw` until
// `from_raw` restores ownership to the caller, and `off <= data.len()` holds.
unsafe impl IoBuf for DropTrackBuf {
  type Raw = Self;

  fn as_init(&self) -> &[u8] {
    &self.data[self.off..]
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let slice = self.as_init();
    let ptr = slice.as_ptr();
    let len = slice.len();
    (self, ptr, len)
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

/// Reads `len` bytes from a duplicate of `fd` until the deadline.
///
/// The socket stays non-blocking, so the poll below waits for readiness before
/// each read instead of turning the shared description blocking.
fn spawn_drain(fd: RawFd, len: usize) -> thread::JoinHandle<usize> {
  // SAFETY: `fd` is a live socket descriptor, and `dup` returns a fresh
  // descriptor with its own owner or a negative value.
  let dup = unsafe { libc::dup(fd) };
  assert!(dup >= 0, "descriptor duplication failed");
  thread::spawn(move || {
    let mut buf = vec![0u8; 65_536];
    let mut total = 0usize;
    let deadline = Instant::now() + OP_TIMEOUT;
    while total < len && Instant::now() < deadline {
      let mut pfd = libc::pollfd {
        fd: dup,
        events: libc::POLLIN,
        revents: 0,
      };
      // SAFETY: `pfd` is a live array of one entry the kernel may write.
      let ready = unsafe { libc::poll(&raw mut pfd, 1, 1_000) };
      if ready == 0 {
        continue;
      }
      if ready < 0 {
        if IoError::from(io::Error::last_os_error()).raw_os_error() == Some(libc::EINTR) {
          continue;
        }
        break;
      }
      // SAFETY: `buf` addresses `buf.len()` writable bytes, and `dup` is a live
      // descriptor owned by this thread.
      let got = unsafe { libc::read(dup, buf.as_mut_ptr().cast(), buf.len()) };
      if got > 0 {
        total += got as usize;
      } else if got == 0
        || IoError::from(io::Error::last_os_error()).raw_os_error() != Some(libc::EAGAIN)
      {
        break;
      }
    }
    // SAFETY: `dup` is this thread's own descriptor, closed once here.
    unsafe { libc::close(dup) };
    total
  })
}

#[test]
fn tcp_send_zc_drop_in_flight_holds_buf_until_notif() {
  let driver = require_uring(DriverCfg::new());
  assert!(
    uring(&driver).supports_op(op_code::OP_SEND_ZC),
    "kernel must support IORING_OP_SEND_ZC"
  );
  let cfg = SockCfg::new()
    .with_snd_buf(Some(1 << 20))
    .with_rcv_buf(Some(1 << 20));
  let (client, server) = connected_pair(&driver, cfg);
  const LEN: usize = 256 * 1024;
  let zc_submit_before = uring(&driver).send_zc_submit_cnt();
  let zc_complete_before = uring(&driver).send_zc_complete_cnt();
  let zc_enomem_before = uring(&driver).send_zc_enomem_cnt();

  // (1) A future that is never polled owns the payload until it is dropped.
  let unpolled = Rc::new(Cell::new(0usize));
  drop(driver.tcp_send_zc(
    &client,
    DropTrackBuf::new(vec![0x5a; LEN], Rc::clone(&unpolled)),
  ));
  assert_eq!(unpolled.get(), 1, "an unpolled send kept its buffer");

  // (2) A polled send is in flight when its future vanishes. The server does
  // not read yet, so its receive queue keeps the zero-copy skb references and
  // the notification is delayed until a drain starts.
  let drops = Rc::new(Cell::new(0usize));
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let staged = {
    let mut fut = pin!(driver.tcp_send_zc(
      &client,
      DropTrackBuf::new(vec![0x5a; LEN], Rc::clone(&drops))
    ));
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "zero-copy send finished before its stage-1 completion"
    );
    // Stage-1 (`MORE`) parks the slot in `PendingNotif` and keeps the future
    // pending until the notification arrives. The send is left staged so
    // `submit_wait` submits it and reports its completion exactly once.
    let deadline = Instant::now() + OP_TIMEOUT;
    while driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed") == 0 {
      assert!(
        Instant::now() < deadline,
        "zero-copy send stage-1 completion never arrived"
      );
    }
    assert!(
      driver.live_slot_cnt() > 0,
      "zero-copy send left no in-flight slot"
    );
    assert_eq!(
      drops.get(),
      0,
      "buffer was released while the kernel still owned it"
    );

    // A kernel that splits the notification keeps the future pending here; one
    // that does not resolves the send, in which case the buffer is released
    // with the resolved value instead.
    match fut.as_mut().poll(&mut cx) {
      Poll::Pending => true,
      Poll::Ready((res, buf)) => {
        res.expect("zero-copy send failed");
        drop(buf);
        false
      }
    }
    // Dropping `fut` here takes `PendingNotif -> OrphanNotif` on a kernel that
    // staged the notification, which must not release the payload.
  };
  if memlock_allows(LEN) {
    assert_eq!(
      uring(&driver).send_zc_enomem_cnt(),
      zc_enomem_before,
      "OP_SEND_ZC must not fall back with -ENOMEM when memlock allows pinning"
    );
    assert!(
      uring(&driver).send_zc_submit_cnt() > zc_submit_before,
      "in-flight OP_SEND_ZC must submit an SQE"
    );
    if !staged {
      // Loopback delivery may orphan-copy zero-copy frags into the receive queue
      // and publish NOTIF before the peer calls `read()`, which must still
      // account both stage-1 and NOTIF CQEs.
      assert!(
        uring(&driver).send_zc_complete_cnt() - zc_complete_before >= 2,
        "early-completed OP_SEND_ZC must complete both stage-1 CQE and NOTIF CQE"
      );
    }
  }
  if staged {
    assert!(
      driver.live_slot_cnt() > 0,
      "orphaned notification kept no in-flight slot"
    );
    assert_eq!(
      drops.get(),
      0,
      "pending notification released the buffer early"
    );
  }

  // Only now does the server read, letting the kernel finish with the pages and
  // publish the notification that finally releases the buffer.
  let drain = spawn_drain(server.raw_fd(), LEN);
  pump_until_idle(&driver);
  assert!(
    uring(&driver).send_zc_submit_cnt() > zc_submit_before,
    "in-flight OP_SEND_ZC must submit an SQE"
  );
  if staged {
    assert!(
      uring(&driver).send_zc_complete_cnt() - zc_complete_before >= 2,
      "orphaned OP_SEND_ZC must complete both stage-1 CQE and NOTIF CQE"
    );
  } else {
    assert!(
      uring(&driver).send_zc_complete_cnt() > zc_complete_before,
      "OP_SEND_ZC must record its completion"
    );
  }
  // Closing the client first makes a partial single-shot `OP_SEND_ZC` send FIN,
  // so the drain thread exits at EOF instead of blocking until `OP_TIMEOUT`.
  block_on(&driver, driver.sock_close(client)).expect("client close failed");
  let drained = drain.join().expect("drain thread panicked");
  assert!(
    (1..=LEN).contains(&drained),
    "zero-copy send transferred an unexpected byte count: {drained}"
  );
  assert_eq!(
    drops.get(),
    1,
    "buffer was not released once after the notification"
  );

  block_on(&driver, driver.sock_close(server)).expect("server close failed");
}
