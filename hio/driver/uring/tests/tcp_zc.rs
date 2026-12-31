#![cfg(all(target_os = "linux", feature = "tcp"))]
#![cfg(not(miri))]

//! Loopback tests for zero-copy send `-ENOMEM` fallback, exponential cooldown,
//! and recovery once `RLIMIT_MEMLOCK` pressure clears.

#[path = "support/drive.rs"]
mod drive;

use std::{
  cell::Cell,
  fs::read_to_string,
  future::Future,
  io::Error as IoError,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use drive::block_on;
use hio_trait::{
  Domain, DriverCfg, IoBuf, IoDriver, NetDriver, Shutdown, SockCfg, SockType, TcpDriver,
};
use hio_uring::{UringDriver, UringSock, op_code};
use libc::{
  EINVAL, ENOMEM, RLIMIT_MEMLOCK, SYS_capget, SYS_capset, c_int, getrlimit, rlimit, setrlimit,
  syscall,
};

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(5);

/// Capability bit for `CAP_IPC_LOCK` in `/proc/self/status` `CapEff`.
const CAP_IPC_LOCK_BIT: u32 = 14;

/// Payload threshold above which `tcp_send_zc` uses `IORING_OP_SEND_ZC`.
const SEND_ZC_MIN_LEN: usize = 16 * 1024;

/// Outcome of attempting to lower `RLIMIT_MEMLOCK` for the current process.
enum MemlockMode {
  /// Soft limit was lowered from `prev` and will be restored on drop.
  Lowered,
  /// Soft limit was already at or below the requested cap.
  AlreadyCapped,
  /// `getrlimit` or `setrlimit` failed with an OS errno.
  Failed(i32),
}

/// Restores `RLIMIT_MEMLOCK` soft limit on drop so test phases stay isolated.
struct MemlockGuard {
  prev: rlimit,
  mode: MemlockMode,
}

impl MemlockGuard {
  fn cap_bytes(limit: u64) -> Self {
    let mut prev = rlimit {
      rlim_cur: 0,
      rlim_max: 0,
    };
    // SAFETY: `prev` is aligned writable storage for `libc::rlimit`.
    if unsafe { getrlimit(RLIMIT_MEMLOCK, &raw mut prev) } != 0 {
      return Self {
        prev,
        mode: MemlockMode::Failed(IoError::last_os_error().raw_os_error().unwrap_or(EINVAL)),
      };
    }
    if prev.rlim_cur <= limit {
      return Self {
        prev,
        mode: MemlockMode::AlreadyCapped,
      };
    }
    let capped = rlimit {
      rlim_cur: limit,
      rlim_max: prev.rlim_max,
    };
    // SAFETY: `limit < prev.rlim_cur <= prev.rlim_max`, so lowering the soft limit is valid.
    if unsafe { setrlimit(RLIMIT_MEMLOCK, &raw const capped) } != 0 {
      return Self {
        prev,
        mode: MemlockMode::Failed(IoError::last_os_error().raw_os_error().unwrap_or(EINVAL)),
      };
    }
    Self {
      prev,
      mode: MemlockMode::Lowered,
    }
  }

  fn can_restore_above(&self, min_bytes: u64) -> bool {
    matches!(self.mode, MemlockMode::Lowered) && self.prev.rlim_cur >= min_bytes
  }
}

impl Drop for MemlockGuard {
  fn drop(&mut self) {
    if matches!(self.mode, MemlockMode::Lowered) {
      // SAFETY: restoring the original soft limit (`<= rlim_max`) is valid.
      unsafe {
        setrlimit(RLIMIT_MEMLOCK, &raw const self.prev);
      }
    }
  }
}

/// Owned buffer that tracks exact drop count across zero-copy and fallback paths.
struct DropTrackBuf {
  data: Vec<u8>,
  off: usize,
  drops: Rc<Cell<usize>>,
}

impl DropTrackBuf {
  fn new(data: Vec<u8>, drops: Rc<Cell<usize>>) -> Self {
    Self {
      data,
      off: 0,
      drops,
    }
  }

  fn advance(&mut self, cnt: usize) {
    self.off += cnt;
  }

  fn is_done(&self) -> bool {
    self.off >= self.data.len()
  }
}

impl Drop for DropTrackBuf {
  fn drop(&mut self) {
    self.drops.set(self.drops.get() + 1);
  }
}

// SAFETY: `data` stays at a fixed heap address across `into_raw` until `from_raw`
// returns ownership to the caller.
unsafe impl IoBuf for DropTrackBuf {
  type Raw = Self;

  fn as_init(&self) -> &[u8] {
    &self.data[self.off..]
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let ptr = self.as_init().as_ptr();
    let len = self.as_init().len();
    (self, ptr, len)
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;

#[repr(C)]
struct CapHeader {
  version: u32,
  pid: c_int,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct CapData {
  effective: u32,
  permitted: u32,
  inheritable: u32,
}

fn has_cap_ipc_lock() -> bool {
  // `SYS_capset(pid = 0)` updates the calling thread's capability mask, while
  // `/proc/self/status` reports the process thread-group leader.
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

/// Drops `CAP_IPC_LOCK` from the calling thread's capability sets so
/// `RLIMIT_MEMLOCK` enforcement can be verified even when running as `root`.
fn drop_cap_ipc_lock() {
  let mut hdr = CapHeader {
    version: LINUX_CAPABILITY_VERSION_3,
    pid: 0,
  };
  let mut data = [CapData::default(); 2];
  // SAFETY: `hdr` and `data` are valid aligned Linux v3 capability buffers for `pid = 0`.
  let rc = unsafe { syscall(SYS_capget, &raw mut hdr, data.as_mut_ptr()) };
  assert_eq!(rc, 0, "capget failed: {}", IoError::last_os_error());
  let mask = !(1_u32 << CAP_IPC_LOCK_BIT);
  data[0].effective &= mask;
  data[0].permitted &= mask;
  data[0].inheritable &= mask;
  // SAFETY: `hdr` and `data` hold the modified capability sets from `capget`.
  let rc = unsafe { syscall(SYS_capset, &raw mut hdr, data.as_ptr()) };
  assert_eq!(
    rc,
    0,
    "capset failed while dropping CAP_IPC_LOCK: {}",
    IoError::last_os_error()
  );
  assert!(
    !has_cap_ipc_lock(),
    "CAP_IPC_LOCK remained in CapEff after capset"
  );
}

fn make_pattern(len: usize, seed: usize) -> Vec<u8> {
  (0..len)
    .map(|idx| (((idx + seed) * 17 + 3) % 251) as u8)
    .collect()
}

/// Sends `pattern` inside a [`DropTrackBuf`], verifies every received byte on
/// `server`, asserts exact single drop semantics, and returns the count of
/// `tcp_send_zc` calls whose remaining payload was `>= SEND_ZC_MIN_LEN`.
fn send_tracked_all(
  driver: &UringDriver,
  client: &UringSock,
  server: &UringSock,
  pattern: &[u8],
  drops: &Rc<Cell<usize>>,
) -> usize {
  let mut buf = DropTrackBuf::new(pattern.to_vec(), Rc::clone(drops));
  let mut recv_scratch = vec![0u8; 8192];
  let mut eligible_calls = 0usize;
  let mut sent = 0usize;
  let mut got = 0usize;
  while !buf.is_done() || got < sent {
    if !buf.is_done() {
      if buf.as_init().len() >= SEND_ZC_MIN_LEN {
        eligible_calls += 1;
      }
      let (res, back) = block_on(driver, driver.tcp_send_zc(client, buf));
      let cnt = res.expect("zero-copy send failed");
      assert!(cnt > 0, "zero-copy send made no progress");
      buf = back;
      buf.advance(cnt);
      sent += cnt;
    }
    while got < sent {
      let (res, back) = block_on(driver, driver.tcp_recv(server, recv_scratch));
      let cnt = res.expect("loopback receive failed");
      assert!(cnt > 0, "loopback receive made no progress");
      assert_eq!(
        &back[..cnt],
        &pattern[got..got + cnt],
        "loopback payload mismatch"
      );
      got += cnt;
      recv_scratch = back;
    }
  }
  let drops_before = drops.get();
  drop(buf);
  assert_eq!(
    drops.get(),
    drops_before + 1,
    "owned buffer must drop exactly once after send completion"
  );
  eligible_calls
}

/// Opens a connected loopback `(listener, client, server)` triple on `driver`.
fn open_connected_pair(driver: &UringDriver) -> (UringSock, UringSock, UringSock) {
  let listener_ub = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("open listener");
  let listener = driver.sock_adopt(listener_ub).expect("adopt listener");
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("loopback addr"))
    .expect("bind listener");
  driver.tcp_listen(&listener, 16).expect("listen");
  let local = driver.tcp_local_addr(&listener).expect("local addr");

  let client_ub = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open client");
  let client = driver.sock_adopt(client_ub).expect("adopt client");
  block_on(driver, driver.tcp_connect(&client, local)).expect("connect");
  let (srv_ub, _) = block_on(driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let server = driver.sock_adopt(srv_ub).expect("adopt server");
  (listener, client, server)
}

/// Polls 1000 concurrent 64 KiB `tcp_send_zc` calls in one event-loop turn once
/// cooldown has expired, verifying only 1 probe enters `OP_SEND_ZC` while the
/// remaining 999 bypass directly to `tcp_send`.
fn verify_concurrent_probe_wave(
  driver: &UringDriver,
  client: &UringSock,
  server: &UringSock,
  pattern: &[u8],
  drops: &Rc<Cell<usize>>,
) {
  const WAVE_CNT: usize = 1000;
  let enomem_before = driver.send_zc_enomem_cnt();
  let skip_before = driver.send_zc_cooldown_skip_cnt();
  let drops_before = drops.get();

  let mut cx = Context::from_waker(Waker::noop());
  let mut pending = Vec::with_capacity(WAVE_CNT);
  for _ in 0..WAVE_CNT {
    let buf = DropTrackBuf::new(pattern.to_vec(), Rc::clone(drops));
    let mut fut = Box::pin(driver.tcp_send_zc(client, buf));
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "initial poll of send future must yield pending"
    );
    pending.push(fut);
  }

  // Immediately after polling the whole wave in one turn, only the sole probe
  // may hold `probing == true`; all remaining 999 must have bypassed.
  assert!(
    driver.send_zc_probing(),
    "concurrent wave at cooldown boundary must hold single in-flight probe"
  );
  assert_eq!(
    driver.send_zc_enomem_cnt() - enomem_before,
    0,
    "probe failure must not settle before second poll"
  );
  assert_eq!(
    driver.send_zc_cooldown_skip_cnt() - skip_before,
    (WAVE_CNT - 1) as u64,
    "all 999 concurrent calls must bypass OP_SEND_ZC while probe is in flight"
  );

  // Drive every queued send to completion while draining the loopback receiver.
  let mut recv_scratch = Some(vec![0u8; 64 * 1024]);
  let mut recv_fut = None;
  let mut total_got = 0usize;
  let mut total_eligible = WAVE_CNT;
  let target_bytes = WAVE_CNT * pattern.len();
  let deadline = Instant::now() + Duration::from_secs(15);
  let mut idx = 0usize;
  while !pending.is_empty() || total_got < target_bytes {
    assert!(
      Instant::now() < deadline,
      "concurrent 1000-send wave did not finish in time (pending={}, got={total_got}/{target_bytes})",
      pending.len()
    );
    if total_got < target_bytes {
      let mut drained = false;
      loop {
        let mut fut = match recv_fut.take() {
          Some(fut) => fut,
          None => {
            Box::pin(driver.tcp_recv(server, recv_scratch.take().expect("recv scratch missing")))
          }
        };
        match fut.as_mut().poll(&mut cx) {
          Poll::Ready((res, back)) => {
            let cnt = res.expect("concurrent wave recv failed");
            assert!(cnt > 0, "concurrent wave recv EOF");
            total_got += cnt;
            recv_scratch = Some(back);
            drained = true;
            if total_got >= target_bytes {
              break;
            }
          }
          Poll::Pending => {
            recv_fut = Some(fut);
            break;
          }
        }
      }
      if drained && pending.is_empty() {
        continue;
      }
    }

    if idx < pending.len() {
      if let Poll::Ready((res, mut back)) = pending[idx].as_mut().poll(&mut cx) {
        let cnt = res.expect("concurrent wave send failed");
        assert!(cnt > 0, "concurrent wave send made no progress");
        back.advance(cnt);
        if back.is_done() {
          drop(pending.swap_remove(idx));
          drop(back);
        } else {
          if back.as_init().len() >= SEND_ZC_MIN_LEN {
            total_eligible += 1;
          }
          let mut next_fut = Box::pin(driver.tcp_send_zc(client, back));
          let _ = next_fut.as_mut().poll(&mut cx);
          pending[idx] = next_fut;
          idx += 1;
        }
      } else {
        idx += 1;
      }
      continue;
    }
    idx = 0;

    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
  }

  assert!(
    !driver.send_zc_probing(),
    "completed wave must release in-flight probing sentinel"
  );
  let enomem_delta = driver.send_zc_enomem_cnt() - enomem_before;
  let skip_delta = driver.send_zc_cooldown_skip_cnt() - skip_before;
  let extra_probes = (total_eligible - WAVE_CNT) / 256;
  assert!(
    (1..=1 + extra_probes as u64).contains(&enomem_delta),
    "1000 concurrent calls at cooldown boundary must emit 1 probe per window (got {enomem_delta} out of {total_eligible} calls)"
  );
  assert_eq!(
    enomem_delta + skip_delta,
    total_eligible as u64,
    "every eligible large send must account to either -ENOMEM fallback or cooldown skip"
  );
  assert_eq!(drops.get(), drops_before + WAVE_CNT);
}

/// Drains remaining cooldown skips one-by-one until `send_zc_cooldown_rem() == 0`.
fn drain_cooldown(
  driver: &UringDriver,
  client: &UringSock,
  server: &UringSock,
  pattern: &[u8],
  drops: &Rc<Cell<usize>>,
) {
  while driver.send_zc_cooldown_rem() > 0 {
    send_tracked_all(driver, client, server, pattern, drops);
  }
}

/// Drops an in-flight probe future before completion and verifies `probing`
/// resets immediately so subsequent sends recover once memlock is restored.
fn verify_probe_drop_resets_and_recovers(
  driver: &UringDriver,
  client: &UringSock,
  server: &UringSock,
  pattern: &[u8],
  drops: &Rc<Cell<usize>>,
) {
  let guard = MemlockGuard::cap_bytes(0);
  assert!(
    !matches!(guard.mode, MemlockMode::Failed(_)),
    "lowering RLIMIT_MEMLOCK must remain allowed"
  );
  drain_cooldown(driver, client, server, pattern, drops);
  if driver.send_zc_enomem_cnt() == 0 {
    send_tracked_all(driver, client, server, pattern, drops);
    drain_cooldown(driver, client, server, pattern, drops);
  }
  assert_eq!(driver.send_zc_cooldown_rem(), 0);

  let drops_before = drops.get();
  let mut cx = Context::from_waker(Waker::noop());
  let buf = DropTrackBuf::new(pattern.to_vec(), Rc::clone(drops));
  let mut fut = Box::pin(driver.tcp_send_zc(client, buf));
  assert!(
    fut.as_mut().poll(&mut cx).is_pending(),
    "in-flight probe must yield pending on first poll"
  );
  assert!(
    driver.send_zc_probing(),
    "pending probe must hold probing sentinel"
  );
  drop(fut);
  assert!(
    !driver.send_zc_probing(),
    "dropping probe future must immediately clear probing sentinel"
  );

  let deadline = Instant::now() + OP_TIMEOUT;
  while driver.live_slot_cnt() > 0 {
    assert!(Instant::now() < deadline, "orphaned probe slot leaked");
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
  }
  assert_eq!(
    drops.get(),
    drops_before + 1,
    "orphaned probe buffer must drop exactly once after ring completion"
  );

  drop(guard);
  send_tracked_all(driver, client, server, pattern, drops);
  assert!(
    !driver.send_zc_probing(),
    "post-drop recovery probe must leave probing false"
  );
  assert_eq!(
    driver.send_zc_cooldown_rem(),
    0,
    "restored memlock must clear backoff after aborted probe"
  );
}

/// Completes a post-cooldown probe with `-EPIPE` (non-`-ENOMEM` error) and
/// verifies `probing` resets and subsequent restored transfers recover full ZC.
fn verify_probe_non_enomem_err_resets_and_recovers(
  driver: &UringDriver,
  client: &UringSock,
  server: &UringSock,
  pattern: &[u8],
  drops: &Rc<Cell<usize>>,
) {
  let guard = MemlockGuard::cap_bytes(0);
  assert!(
    !matches!(guard.mode, MemlockMode::Failed(_)),
    "lowering RLIMIT_MEMLOCK must remain allowed"
  );
  send_tracked_all(driver, client, server, pattern, drops);
  drain_cooldown(driver, client, server, pattern, drops);
  assert_eq!(driver.send_zc_cooldown_rem(), 0);
  // Restore memlock before probing the shutdown socket so the kernel reaches
  // the socket write check and fails with `-EPIPE` rather than `-ENOMEM`.
  drop(guard);

  let (tmp_listener, tmp_client, tmp_server) = open_connected_pair(driver);
  block_on(driver, driver.tcp_shutdown(&tmp_client, Shutdown::Write)).expect("shutdown write");
  let drops_before = drops.get();
  let buf = DropTrackBuf::new(pattern.to_vec(), Rc::clone(drops));
  let (res, back) = block_on(driver, driver.tcp_send_zc(&tmp_client, buf));
  let err = res.expect_err("send on write-shutdown socket must fail");
  assert_ne!(
    err.raw_os_error(),
    Some(ENOMEM),
    "shutdown probe must fail with non-ENOMEM socket error"
  );
  drop(back);
  assert_eq!(drops.get(), drops_before + 1);
  assert!(
    !driver.send_zc_probing(),
    "non-ENOMEM probe failure must clear probing sentinel"
  );
  assert!(driver.send_zc_enabled());
  block_on(driver, driver.sock_close(tmp_client)).expect("close tmp client");
  block_on(driver, driver.sock_close(tmp_server)).expect("close tmp server");
  block_on(driver, driver.sock_close(tmp_listener)).expect("close tmp listener");

  // Subsequent healthy transfer clears backoff and resumes full concurrent ZC.
  send_tracked_all(driver, client, server, pattern, drops);
  assert_eq!(driver.send_zc_cooldown_rem(), 0);
  assert!(!driver.send_zc_probing());
  let skip_before = driver.send_zc_cooldown_skip_cnt();
  send_tracked_all(driver, client, server, pattern, drops);
  assert_eq!(driver.send_zc_cooldown_skip_cnt(), skip_before);
}

/// Runs healthy baseline, 1000-send `-ENOMEM` logarithmic backoff, and
/// post-restore `OP_SEND_ZC` recovery sequentially inside one test binary so
/// process-global `RLIMIT_MEMLOCK` changes cannot race concurrent tests.
#[test]
fn tcp_send_zc_falls_back_on_memlock_enomem_backs_off_and_recovers() {
  // Drop CAP_IPC_LOCK before `io_uring_setup` (since the kernel caches ring
  // memory-accounting capability at ring creation) so Phase 2 enforces
  // `RLIMIT_MEMLOCK = 0` while Phase 1 proves normal `RLIMIT_MEMLOCK` works.
  if has_cap_ipc_lock() {
    drop_cap_ipc_lock();
  }

  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  assert!(
    driver.supports_op(op_code::OP_SEND_ZC),
    "kernel must support IORING_OP_SEND_ZC"
  );

  let (listener, client, server) = open_connected_pair(&driver);

  const LEN: usize = 64 * 1024;
  let pat0 = make_pattern(LEN, 0);
  let drops = Rc::new(Cell::new(0usize));

  // 1. Healthy baseline proves OP_SEND_ZC stays enabled with zero cooldown skips
  // across repeated >16 KiB zero-copy transfers regardless of CAP_IPC_LOCK.
  for round in 0..8usize {
    let pat = make_pattern(LEN, round);
    let calls = send_tracked_all(&driver, &client, &server, &pat, &drops);
    assert!(calls >= 1, "baseline transfer must exercise SEND_ZC path");
    assert_eq!(drops.get(), round + 1);
  }
  assert!(driver.send_zc_enabled());
  assert_eq!(driver.send_zc_enomem_cnt(), 0);
  assert_eq!(driver.send_zc_cooldown_skip_cnt(), 0);
  assert_eq!(driver.send_zc_cooldown_rem(), 0);
  assert!(
    driver.send_zc_submit_cnt() >= 8,
    "healthy baseline must submit >= 8 OP_SEND_ZC SQEs"
  );
  assert!(
    driver.send_zc_complete_cnt() >= 8,
    "healthy baseline must reap >= 8 OP_SEND_ZC CQEs"
  );

  // 2. Cap RLIMIT_MEMLOCK to 0 so OP_SEND_ZC consistently fails with -ENOMEM.
  let guard = MemlockGuard::cap_bytes(0);
  if let MemlockMode::Failed(code) = guard.mode {
    panic!("unable to lower RLIMIT_MEMLOCK (errno={code})");
  }

  let enomem_base = driver.send_zc_enomem_cnt();
  let skip_base = driver.send_zc_cooldown_skip_cnt();
  let first_calls = send_tracked_all(&driver, &client, &server, &pat0, &drops);
  assert_eq!(drops.get(), 9);
  let first_enomem = driver.send_zc_enomem_cnt() - enomem_base;
  assert!(
    first_enomem >= 1,
    "capped RLIMIT_MEMLOCK must trigger -ENOMEM fallback (calls={first_calls})"
  );
  assert!(
    driver.send_zc_cooldown_rem() > 0,
    "-ENOMEM fallback must arm cooldown backoff"
  );

  let mut total_eligible = first_calls;
  for iter in 1..1000usize {
    let pat = make_pattern(LEN, iter & 0xff);
    total_eligible += send_tracked_all(&driver, &client, &server, &pat, &drops);
  }
  assert_eq!(drops.get(), 1008);

  let enomem_delta = driver.send_zc_enomem_cnt() - enomem_base;
  let skip_delta = driver.send_zc_cooldown_skip_cnt() - skip_base;
  assert!(
    (2..=16).contains(&enomem_delta),
    "1000 sends under sustained -ENOMEM must probe logarithmically (got {enomem_delta} out of {total_eligible} calls)"
  );
  assert_eq!(
    enomem_delta + skip_delta,
    total_eligible as u64,
    "every eligible large send must either hit -ENOMEM fallback or skip via cooldown"
  );
  assert!(
    driver.send_zc_enabled(),
    "-ENOMEM backoff must not permanently disable OP_SEND_ZC"
  );

  // 2b. Concurrent 1000-send wave at cooldown boundary must emit only 1 probe.
  drain_cooldown(&driver, &client, &server, &pat0, &drops);
  verify_concurrent_probe_wave(&driver, &client, &server, &pat0, &drops);

  // 3. Restore RLIMIT_MEMLOCK and verify cooldown probes recover OP_SEND_ZC.
  let can_recover = guard.can_restore_above(LEN as u64);
  drop(guard);
  assert!(
    can_recover,
    "initial RLIMIT_MEMLOCK must be >= 64 KiB to verify recovery"
  );

  let probe_budget = driver.send_zc_cooldown_rem() as usize + 2;
  let enomem_before_rec = driver.send_zc_enomem_cnt();
  let drops_before_rec = drops.get();
  for _ in 0..probe_budget {
    send_tracked_all(&driver, &client, &server, &pat0, &drops);
  }
  assert_eq!(drops.get(), drops_before_rec + probe_budget);
  assert_eq!(
    driver.send_zc_enomem_cnt(),
    enomem_before_rec,
    "restored RLIMIT_MEMLOCK must clear -ENOMEM on probe"
  );
  assert_eq!(
    driver.send_zc_cooldown_rem(),
    0,
    "successful probe must clear remaining cooldown"
  );

  let skip_after_rec = driver.send_zc_cooldown_skip_cnt();
  send_tracked_all(&driver, &client, &server, &pat0, &drops);
  assert_eq!(drops.get(), drops_before_rec + probe_budget + 1);
  assert_eq!(
    driver.send_zc_cooldown_skip_cnt(),
    skip_after_rec,
    "recovered core must not bypass OP_SEND_ZC"
  );

  // Briefly re-cap RLIMIT_MEMLOCK to confirm OP_SEND_ZC is genuinely active again.
  {
    let recheck = MemlockGuard::cap_bytes(0);
    assert!(
      !matches!(recheck.mode, MemlockMode::Failed(_)),
      "re-capping RLIMIT_MEMLOCK must remain allowed"
    );
    let before = driver.send_zc_enomem_cnt();
    send_tracked_all(&driver, &client, &server, &pat0, &drops);
    assert_eq!(
      driver.send_zc_enomem_cnt(),
      before + 1,
      "re-capping RLIMIT_MEMLOCK after recovery must reach OP_SEND_ZC again"
    );
    assert_eq!(drops.get(), drops_before_rec + probe_budget + 2);
    drop(recheck);
  }

  // 4. Probe dropped in-flight and non-ENOMEM probe error must never wedge probing.
  verify_probe_drop_resets_and_recovers(&driver, &client, &server, &pat0, &drops);
  verify_probe_non_enomem_err_resets_and_recovers(&driver, &client, &server, &pat0, &drops);
  assert!(
    driver.send_zc_submit_cnt() > 8,
    "recovery phases must submit additional OP_SEND_ZC SQEs"
  );
  assert!(
    driver.send_zc_complete_cnt() > 8,
    "recovery phases must reap additional OP_SEND_ZC CQEs"
  );

  block_on(&driver, driver.sock_close(client)).expect("close client");
  block_on(&driver, driver.sock_close(server)).expect("close server");
  block_on(&driver, driver.sock_close(listener)).expect("close listener");
}
