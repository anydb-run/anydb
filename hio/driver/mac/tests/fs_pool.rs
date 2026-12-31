#![cfg(all(target_os = "macos", feature = "fs"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests share process-wide fixtures across threads with a lock and counters"
)]

//! Integration tests of the lazily started macOS disk pool.
//!
//! The suite pins the observable contract of the pool: no disk thread and no
//! thread state exists before the first file operation, a user-initiated
//! worker starts on demand and exits with the pool, a burst larger than the
//! submission ring still completes and wakes the parked loop through
//! `EVFILT_USER`, a job cancelled before the worker picks it up is
//! short-circuited, and every `!Send` payload drops on the core that created it.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  cell::{Cell, RefCell, UnsafeCell},
  fs::{self, OpenOptions},
  future::Future,
  io,
  mem::{MaybeUninit, size_of},
  os::fd::AsRawFd,
  path::{Path, PathBuf},
  pin::pin,
  process, ptr,
  rc::Rc,
  sync::atomic::{AtomicBool, Ordering},
  task::{Context, Poll, Waker},
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use hio_fsblock::{FsFuture, FsOp, FsOutcome, FsPool};
use hio_mac::MacDriver;
use hio_test_support::tmp_path;
use hio_trait::{
  DriverCfg, FsDriver, FsExtDriver, IntoPathView, IoDriver, IoError, IoResult, OpenOpt,
};
use libc::{PROC_PIDTHREADINFO, c_int, c_void, proc_pidinfo, proc_threadinfo};

mod support;
use support::{open_fd_cnt, process_guard};

/// Quality-of-service class of the disk worker, from `sys/qos.h`.
const QOS_CLASS_USER_INITIATED: u32 = 0x19;

/// Wall-clock bound of one asynchronous test step.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Time the loop is given to park before a gated worker is released.
const ARM_WAIT: Duration = Duration::from_millis(50);

/// Poll interval of a gated callback while its gate is closed.
const GATE_POLL: Duration = Duration::from_millis(1);

/// Operations of the ring-overflow burst, twice `RING_CAP`.
const BURST_CNT: usize = 512;

/// Operations handed to `submit_batch`; the rest go through `submit`.
const BATCH_CNT: usize = 400;

/// Futures dropped while their jobs are still queued.
const CANCEL_CNT: usize = 128;

/// Job slots of the submission ring of the pool.
const RING_CAP: usize = 256;

/// First queued job that stays staged while the worker holds the gate job.
///
/// The worker pops the gate job first, so the ring admits `RING_CAP` further
/// jobs and every later one waits in the staging queue.
const STAGE_FIRST: usize = RING_CAP + 1;

/// Jobs of the staging test, enough to stage `RING_CAP` of them.
const STAGE_CNT: usize = RING_CAP * 2 + 1;

/// Jobs of the idle-reclaim test, above the idle buffer capacity.
const RECLAIM_CNT: usize = 320;

/// Byte count of one positional file operation.
const FILE_LEN: usize = 4096;

/// Byte pattern written to and read back from the temporary file.
const PATTERN: u8 = 0x5a;

/// Thread list flavor of `proc_pidinfo`, from `sys/proc_info.h`.
///
/// `libc` exports every neighbouring flavor but not this one.
const PROC_PIDLISTTHREADS: c_int = 6;

/// Name the disk pool gives its worker thread.
const WORKER_NAME: &[u8] = b"hio-mac-fs";

/// Gate of the ring-overflow burst.
static BURST_GATE: AtomicBool = AtomicBool::new(false);

/// Set once the gated burst job entered its callback.
static BURST_ENTERED: AtomicBool = AtomicBool::new(false);

/// Gate of the cancellation test.
static CANCEL_GATE: AtomicBool = AtomicBool::new(false);

/// Gate of the staging tests.
static STAGE_GATE: AtomicBool = AtomicBool::new(false);

/// Set once a gated staging job entered its callback.
static STAGE_ENTERED: AtomicBool = AtomicBool::new(false);

/// Gate of the re-entrancy test.
static REENTRANT_GATE: AtomicBool = AtomicBool::new(false);

/// Set once the gated re-entrancy job entered its callback.
static REENTRANT_ENTERED: AtomicBool = AtomicBool::new(false);

/// Number of disk-pool workers that this process currently runs.
///
/// The whole thread table is listed and every thread named `hio-mac-fs` is
/// counted, so the harness threads that a parallel `cargo test` spawns and
/// joins around the measured body cannot perturb the result.
fn fs_pool_worker_cnt() -> usize {
  let pid = process::id() as c_int;
  let info_size = size_of::<proc_threadinfo>() as c_int;
  // SAFETY: a null buffer with a zero size only asks for the required bytes.
  let need = unsafe { proc_pidinfo(pid, PROC_PIDLISTTHREADS, 0, ptr::null_mut(), 0) };
  assert!(need >= 0, "the kernel must report the thread table");
  // Slack absorbs the threads that appear between the two calls.
  let cap = (need as usize / size_of::<u64>()) + 64;
  let mut tid_li = vec![0u64; cap];
  // SAFETY: the buffer holds `cap` thread identifiers, which is the byte count
  // passed alongside it, and the kernel writes at most that many.
  let written = unsafe {
    proc_pidinfo(
      pid,
      PROC_PIDLISTTHREADS,
      0,
      tid_li.as_mut_ptr().cast::<c_void>(),
      (cap * size_of::<u64>()) as c_int,
    )
  };
  assert!(written >= 0, "the kernel must list the thread identifiers");
  let cnt = (written as usize / size_of::<u64>()).min(cap);
  tid_li[..cnt]
    .iter()
    .filter(|&&tid| {
      let mut info = MaybeUninit::<proc_threadinfo>::zeroed();
      // SAFETY: `info` is a zeroed writable `proc_threadinfo` whose exact byte
      // count is passed, and the tid comes from the table of this process.
      let got = unsafe {
        proc_pidinfo(
          pid,
          PROC_PIDTHREADINFO,
          tid,
          info.as_mut_ptr().cast::<c_void>(),
          info_size,
        )
      };
      // A sibling harness thread may exit between the listing and this call.
      if got != info_size {
        return false;
      }
      // SAFETY: the call above filled the whole struct before returning.
      let info = unsafe { info.assume_init() };
      info
        .pth_name
        .iter()
        .take_while(|&&ch| ch != 0)
        .map(|&ch| ch as u8)
        .eq(WORKER_NAME.iter().copied())
    })
    .count()
}

/// Waits until this process runs `want` disk-pool workers.
///
/// Darwin reaps a terminated kernel thread asynchronously, so a joined worker
/// can stay listed for a moment after `join` returned, and the worker of a
/// test that just released `PROCESS_LOCK` can still be listed here.
fn wait_worker_cnt(want: usize) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while fs_pool_worker_cnt() != want {
    assert!(
      Instant::now() < deadline,
      "the process must run {want} disk workers"
    );
    thread::sleep(GATE_POLL);
  }
}

/// Path whose byte length exceeds the inline buffer of the open primitive.
fn long_path(root: &Path) -> PathBuf {
  let dir = root.join("a".repeat(180)).join("b".repeat(120));
  fs::create_dir_all(&dir).expect("create the nested directory");
  let path = dir.join("long.bin");
  assert!(
    path.to_str().expect("the temporary path is UTF-8").len() >= 256,
    "the probe path must not fit the inline buffer"
  );
  path
}

/// Options of an open that creates or truncates a read-write file.
fn open_rw() -> OpenOpt {
  OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true)
    .with_truncate(true)
}

/// Drives `fut` on this core until it is ready.
///
/// Every pending poll parks the loop in `submit_wait`, so the worker reaches
/// the core only through its `EVFILT_USER` wake.
fn block_on<F: Future>(driver: &MacDriver, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    driver
      .submit_wait(Some(TEST_TIMEOUT))
      .expect("drive the loop");
  }
}

/// Waits until the pool reports no slot and no in-flight job.
fn drain_to_idle(driver: &MacDriver, pool: &FsPool) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while pool.live_slot_cnt() != 0 || pool.in_flight_cnt() != 0 {
    assert!(
      Instant::now() < deadline,
      "the pool did not settle: {} live, {} in flight",
      pool.live_slot_cnt(),
      pool.in_flight_cnt(),
    );
    driver
      .submit_wait(Some(TEST_TIMEOUT))
      .expect("drain the completions");
  }
}

/// Doubles its argument.
fn scale_cb(arg: usize) -> IoResult<usize> {
  Ok(arg * 2)
}

/// Blocks until the burst gate opens.
fn burst_gate_cb(_arg: usize) -> IoResult<usize> {
  BURST_ENTERED.store(true, Ordering::Release);
  wait_gate(&BURST_GATE)
}

/// Blocks until the cancel gate opens.
fn cancel_gate_cb(_arg: usize) -> IoResult<usize> {
  wait_gate(&CANCEL_GATE)
}

/// Blocks until the staging gate opens.
fn stage_gate_cb(_arg: usize) -> IoResult<usize> {
  STAGE_ENTERED.store(true, Ordering::Release);
  wait_gate(&STAGE_GATE)
}

/// Blocks until the re-entrancy gate opens.
fn reentrant_gate_cb(_arg: usize) -> IoResult<usize> {
  REENTRANT_ENTERED.store(true, Ordering::Release);
  wait_gate(&REENTRANT_GATE)
}

/// Spins until a flag is set, failing after the test timeout.
fn wait_flag(flag: &AtomicBool) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while !flag.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "the flag must be set in time");
    thread::sleep(GATE_POLL);
  }
}

/// Spins on `gate` with a bounded wait.
fn wait_gate(gate: &AtomicBool) -> IoResult<usize> {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while !gate.load(Ordering::Acquire) {
    if Instant::now() >= deadline {
      return Err(IoError::from(io::Error::from(io::ErrorKind::TimedOut)));
    }
    thread::sleep(GATE_POLL);
  }
  Ok(0)
}

/// Payload that refuses to leave the core that created it.
struct LocalOwner {
  /// Thread that must run the destructor.
  main: ThreadId,
  /// Destructors already run.
  drop_cnt: Rc<Cell<usize>>,
}

impl Drop for LocalOwner {
  fn drop(&mut self) {
    assert_eq!(
      thread::current().id(),
      self.main,
      "a !Send owner must drop on the core that created it"
    );
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

/// `!Send` file buffer that also checks its destructor thread.
struct LocalSlice {
  /// Thread that must run the destructor.
  main: ThreadId,
  /// Destructors already run.
  drop_cnt: Rc<Cell<usize>>,
  /// Bytes the operation reads from or writes into.
  data: Rc<UnsafeCell<[u8; FILE_LEN]>>,
}

impl LocalSlice {
  /// Writable view of the buffer.
  fn ptr(&self) -> *mut u8 {
    self.data.get().cast()
  }

  /// Readable view of the buffer.
  fn const_ptr(&self) -> *const u8 {
    Rc::as_ptr(&self.data).cast()
  }
}

impl Drop for LocalSlice {
  fn drop(&mut self) {
    assert_eq!(
      thread::current().id(),
      self.main,
      "a !Send buffer must drop on the core that created it"
    );
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

/// `!Send` owner that re-enters the pool from its destructor.
///
/// The destructor runs inside the completion drain, so the pool must have
/// released its state borrow before the payload drops.
struct ReentrantOwner {
  /// Thread that must run the destructor.
  main: ThreadId,
  /// Pool the destructor calls back into.
  pool: Rc<FsPool>,
  /// Destructors already run.
  drop_cnt: Rc<Cell<usize>>,
  /// Futures submitted by the destructor, driven by the test afterwards.
  reentrant_li: Rc<RefCell<Vec<FsFuture<()>>>>,
}

impl Drop for ReentrantOwner {
  fn drop(&mut self) {
    assert_eq!(
      thread::current().id(),
      self.main,
      "a re-entrant owner must drop on the core that created it"
    );
    // Both calls borrow the pool state again: a live drain borrow would panic.
    let _ = self.pool.live_slot_cnt();
    let fut = self.pool.submit(FsOp::task(|| Ok(0)), ());
    self.reentrant_li.borrow_mut().push(fut);
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

#[test]
fn lazy_startup_zero_thread_until_first_op() {
  let _guard = process_guard();
  wait_worker_cnt(0);
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  assert!(
    !driver.fs_pool_started(),
    "a fresh network driver must not have a disk pool"
  );
  assert_eq!(
    fs_pool_worker_cnt(),
    0,
    "a network-only driver must own no disk worker"
  );

  let worker_qos = {
    let pool = driver
      .fs_pool()
      .expect("start the pool on the first operation");
    assert!(
      driver.fs_pool_started(),
      "the first file operation must start the pool"
    );
    let (outcome, owner) = block_on(&driver, pool.submit(FsOp::task(|| Ok(0)), 7usize));
    assert!(
      matches!(outcome, FsOutcome::Ok(0)),
      "a nop must report zero bytes"
    );
    assert_eq!(owner, 7, "the future must hand the payload back");
    assert_eq!(pool.live_slot_cnt(), 0, "a harvested slot must be free");
    assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
    // The round trip runs on the worker, so its startup trampoline has already
    // set the thread name and probed the QoS class by now.
    assert_eq!(
      fs_pool_worker_cnt(),
      1,
      "the pool must own exactly one worker"
    );
    pool.worker_qos()
  };
  assert_eq!(
    worker_qos, QOS_CLASS_USER_INITIATED,
    "the worker must run at user-initiated priority"
  );

  // The pool owns the only worker, and the driver owns the pool, so dropping
  // the driver joins the worker and removes it from the thread table.
  drop(driver);
  wait_worker_cnt(0);
}

#[test]
fn batch_burst_exceeding_ring_and_evfilt_user_wake() {
  let _guard = process_guard();
  BURST_GATE.store(false, Ordering::Release);
  BURST_ENTERED.store(false, Ordering::Release);
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let pool = driver.fs_pool().expect("start the pool");

  let mut job_li = Vec::with_capacity(BATCH_CNT);
  job_li.push((FsOp::task(move || burst_gate_cb(0)), 0usize));
  job_li.extend((1..BATCH_CNT).map(|idx| (FsOp::task(move || scale_cb(idx)), idx)));
  let mut fut_li = pool.submit_batch(job_li);
  fut_li
    .extend((BATCH_CNT..BURST_CNT).map(|idx| pool.submit(FsOp::task(move || scale_cb(idx)), idx)));
  // The release thread waits for the gated job to actually run before giving
  // the loop time to park, so a busy machine cannot open the gate too early and
  // let the whole burst finish without an `EVFILT_USER` wake.
  let release = thread::spawn(|| {
    while !BURST_ENTERED.load(Ordering::Acquire) {
      thread::sleep(GATE_POLL);
    }
    thread::sleep(ARM_WAIT);
    BURST_GATE.store(true, Ordering::Release);
  });
  // One turn parks the loop and harvests the arming wake.
  driver
    .submit_wait(Some(TEST_TIMEOUT))
    .expect("park the loop for the burst");
  release.join().expect("release the gated job");

  let mut done_cnt = 0;
  for fut in fut_li {
    let (outcome, idx) = block_on(&driver, fut);
    let expected = if idx == 0 { 0 } else { idx * 2 };
    assert!(
      matches!(outcome, FsOutcome::Ok(n) if n == expected),
      "job {idx} must report {expected}"
    );
    done_cnt += 1;
  }
  assert_eq!(done_cnt, BURST_CNT, "every job of the burst must finish");
  assert!(
    driver.wake_event_cnt() >= 1,
    "the burst must wake the parked loop through EVFILT_USER"
  );
  assert_eq!(pool.live_slot_cnt(), 0, "every slot must be free");
  assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
}

#[test]
fn atomic_cancel_short_circuit_and_non_send_orphan_cleanup() {
  let _guard = process_guard();
  CANCEL_GATE.store(false, Ordering::Release);
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let pool = driver.fs_pool().expect("start the pool");
  let drop_cnt = Rc::new(Cell::new(0));
  let main = thread::current().id();

  // The gate job is pushed first, so the worker reaches it before any queued
  // job and parks without ever touching the queued slots.
  let gate = pool.submit(
    FsOp::task(move || cancel_gate_cb(0)),
    LocalOwner {
      main,
      drop_cnt: Rc::clone(&drop_cnt),
    },
  );
  let mut queued = Vec::with_capacity(CANCEL_CNT);
  for _ in 0..CANCEL_CNT {
    queued.push(pool.submit(
      FsOp::task(move || scale_cb(1)),
      LocalOwner {
        main,
        drop_cnt: Rc::clone(&drop_cnt),
      },
    ));
  }
  // Every queued future is dropped while its job still waits behind the gate,
  // so the worker must short-circuit all of them.
  drop(queued);
  CANCEL_GATE.store(true, Ordering::Release);

  let (outcome, owner) = block_on(&driver, gate);
  assert!(
    matches!(outcome, FsOutcome::Ok(0)),
    "the gate job must still complete"
  );
  drop(owner);
  drain_to_idle(&driver, pool);
  assert_eq!(
    drop_cnt.get(),
    CANCEL_CNT + 1,
    "every queued payload must drop on this core"
  );
  assert!(
    pool.skipped_cancel_cnt() >= 100,
    "the worker must short-circuit the cancelled jobs"
  );
}

#[test]
fn pread_pwrite_roundtrip_and_cancel_safety() {
  let _guard = process_guard();
  let fd_before = open_fd_cnt();
  let path = tmp_path("mac-fs-pool");
  let file = OpenOptions::new()
    .read(true)
    .write(true)
    .create_new(true)
    .open(&path)
    .expect("create the temporary file");
  let fd = file.as_raw_fd();
  let drop_cnt = Rc::new(Cell::new(0));
  let main = thread::current().id();
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let pool = driver.fs_pool().expect("start the pool");

    // Write the pattern through a `!Send` buffer the worker only borrows.
    let wr = LocalSlice {
      main,
      drop_cnt: Rc::clone(&drop_cnt),
      data: Rc::new(UnsafeCell::new([PATTERN; FILE_LEN])),
    };
    let wr_ptr = wr.const_ptr();
    // SAFETY: `wr` keeps the buffer alive as the owner of the operation, `fd`
    // stays open for the whole block, and no other thread touches the bytes
    // while the write is in flight.
    let write_op = unsafe { FsOp::write_at(fd, wr_ptr, FILE_LEN, 0) };
    let (outcome, owner) = block_on(&driver, pool.submit(write_op, wr));
    assert!(
      matches!(outcome, FsOutcome::Ok(n) if n == FILE_LEN),
      "the write must store every byte"
    );
    drop(owner);

    // Read the pattern back into another `!Send` buffer. The cell is kept
    // beside the owner so the test can inspect it after the owner moved.
    let rd_cell = Rc::new(UnsafeCell::new([0u8; FILE_LEN]));
    let rd = LocalSlice {
      main,
      drop_cnt: Rc::clone(&drop_cnt),
      data: Rc::clone(&rd_cell),
    };
    let rd_ptr = rd.ptr();
    // SAFETY: `rd` keeps the destination alive as the owner of the operation,
    // `fd` stays open for the whole block, and the destination is exclusively
    // accessed until the future resolves.
    let read_op = unsafe { FsOp::read_at(fd, rd_ptr, FILE_LEN, 0) };
    let (outcome, owner) = block_on(&driver, pool.submit(read_op, rd));
    assert!(
      matches!(outcome, FsOutcome::Ok(n) if n == FILE_LEN),
      "the read must return every byte"
    );
    // SAFETY: the operation completed and no other thread touches the buffer,
    // which both the returned owner and `rd_cell` still keep alive.
    let read_back = unsafe { &*rd_cell.get() };
    assert!(
      read_back.iter().all(|&byte| byte == PATTERN),
      "the file must hold the written pattern"
    );
    drop(owner);

    // A read dropped while in flight must still release its `!Send` owner here.
    let cancel = LocalSlice {
      main,
      drop_cnt: Rc::clone(&drop_cnt),
      data: Rc::new(UnsafeCell::new([0u8; FILE_LEN])),
    };
    let cancel_ptr = cancel.ptr();
    // SAFETY: `cancel` keeps the destination alive until the orphan drops; the
    // pool drops the owner only after the worker is done with the buffer, and
    // the descriptor stays open for the whole block.
    let cancel_op = unsafe { FsOp::read_at(fd, cancel_ptr, FILE_LEN, 0) };
    let in_flight = pool.submit(cancel_op, cancel);
    drop(in_flight);
    drain_to_idle(&driver, pool);
    assert_eq!(
      drop_cnt.get(),
      3,
      "every buffer must drop on this core, cancelled ones included"
    );
    assert_eq!(pool.live_slot_cnt(), 0, "no slot may leak");
    assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
    drop(driver);
  }
  drop(file);
  fs::remove_file(&path).expect("remove the temporary file");
  assert_eq!(open_fd_cnt(), fd_before, "no descriptor may leak");
}

#[test]
fn staging_cancel_and_slot_reuse_skip() {
  let _guard = process_guard();
  STAGE_GATE.store(false, Ordering::Release);
  STAGE_ENTERED.store(false, Ordering::Release);
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let pool = driver.fs_pool().expect("start the pool");

  let mut fut_li = Vec::with_capacity(STAGE_CNT);
  fut_li.push(pool.submit(FsOp::task(move || stage_gate_cb(0)), 0usize));
  wait_flag(&STAGE_ENTERED);
  fut_li.extend((1..STAGE_CNT).map(|idx| pool.submit(FsOp::task(move || scale_cb(idx)), idx)));

  // The worker is parked in the gate, so every job beyond the ring capacity is
  // staged. Dropping those futures frees their slab slots before any of them
  // ever ran.
  let staged_li = fut_li.split_off(STAGE_FIRST);
  let reuse_cnt = staged_li.len();
  assert_eq!(
    reuse_cnt,
    STAGE_CNT - STAGE_FIRST,
    "every job beyond the ring must be staged"
  );
  drop(staged_li);

  // Fresh jobs reuse the freed slab indices with a bumped generation, so the
  // staging pump must skip the stale keys of the cancelled jobs.
  fut_li.extend((0..reuse_cnt).map(|off| {
    let arg = STAGE_CNT + off;
    pool.submit(FsOp::task(move || scale_cb(arg)), arg)
  }));

  STAGE_GATE.store(true, Ordering::Release);
  for fut in fut_li {
    let (outcome, arg) = block_on(&driver, fut);
    let expected = if arg == 0 { 0 } else { arg * 2 };
    assert!(
      matches!(outcome, FsOutcome::Ok(n) if n == expected),
      "job {arg} must report {expected}"
    );
  }
  drain_to_idle(&driver, pool);
  assert_eq!(pool.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
  assert!(
    pool.skipped_cancel_cnt() >= reuse_cnt as u64,
    "the staged futures must be skipped, not executed"
  );
}

#[test]
fn completed_future_drop_without_poll() {
  let _guard = process_guard();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let pool = driver.fs_pool().expect("start the pool");
  let drop_cnt = Rc::new(Cell::new(0));
  let main = thread::current().id();

  let fut = pool.submit(
    FsOp::task(|| Ok(0)),
    LocalOwner {
      main,
      drop_cnt: Rc::clone(&drop_cnt),
    },
  );
  // Drive the loop until the completion is drained, without ever polling the
  // future: its slot stays completed and owns the payload until the drop.
  let deadline = Instant::now() + TEST_TIMEOUT;
  while pool.in_flight_cnt() != 0 {
    assert!(
      Instant::now() < deadline,
      "the nop completion must be drained"
    );
    driver
      .submit_wait(Some(TEST_TIMEOUT))
      .expect("drain the completion");
  }
  assert_eq!(
    pool.live_slot_cnt(),
    1,
    "the unpolled slot must still be owned"
  );

  drop(fut);
  assert_eq!(
    drop_cnt.get(),
    1,
    "an unpolled payload must drop on this core"
  );
  assert_eq!(
    pool.live_slot_cnt(),
    0,
    "the completed slot must free on drop"
  );

  // The recycled index must return the new outcome, never the stored old one.
  let (outcome, owner) = block_on(
    &driver,
    pool.submit(FsOp::task(move || scale_cb(21)), 0usize),
  );
  assert!(
    matches!(outcome, FsOutcome::Ok(42)),
    "the recycled slot must report the new outcome"
  );
  assert_eq!(owner, 0, "the future must hand the payload back");
  drain_to_idle(&driver, pool);
  assert_eq!(pool.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
}

#[path = "fs_pool/extra.rs"]
mod extra;
