//! Offload and overlapped cancellation tests.

use std::{
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};

use super::*;

#[test]
fn file_close_completes_through_offload_drain() {
  let dir = TempDir::new("close_offload");
  let path = dir.path().join("close.bin");
  let driver = new_driver();
  let file = open_rw(&driver, &path);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut close = Box::pin(driver.file_close(file));
  assert!(
    close.as_mut().poll(&mut cx).is_pending(),
    "the last handle release must run on the offload worker"
  );
  assert_eq!(
    driver.fs_offload_pending_cnt(),
    1,
    "the close must own one offload slot"
  );
  block_on(&driver, close).expect("close the file through the worker");
  assert_eq!(
    driver.fs_offload_pending_cnt(),
    0,
    "the close must release its offload slot"
  );
}

#[test]
fn cancel_pending_offload_job() {
  let dir = TempDir::new("cancel_offload");
  let path = dir.path().join("cancel.bin");
  // The inline open answers on this thread, so the cancellation path needs a
  // driver that really hands `open` to the worker.
  let driver = WinDriver::new(&DriverCfg::new().with_inline_open(false))
    .expect("create the Windows driver")
    .0;
  let file = open_rw(&driver, &path);
  write_at(&driver, &file, 0, &payload(FILE_LEN));
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  // A metadata job completes only through the offload drain, so the first poll
  // is pending even when the worker already finished the call.
  {
    let mut future = pin!(driver.file_sync(&file, SyncMode::Full));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "the flush must be in flight"
    );
  }
  {
    let mut future = pin!(driver.file_alloc(&file, 0, ALLOC_LEN));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "the reservation must be in flight"
    );
  }
  {
    let mut future = pin!(driver.file_stat(&file));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "the metadata request must be in flight"
    );
  }
  // An open whose future vanished still creates the entry it asked for and
  // closes the handle it produced when the outcome is drained.
  let vanished = dir.path().join("vanished.bin");
  {
    let mut future = pin!(driver.file_open(vp(&vanished), open_create()));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "the open must be in flight"
    );
  }
  pump_until_idle(&driver);
  assert!(
    vanished.exists(),
    "the cancelled open must still create the entry"
  );
  assert_eq!(
    driver.fs_offload_pending_cnt(),
    0,
    "a cancelled job kept its slot"
  );
  assert_eq!(
    driver.fs_offload_orphan_cnt(),
    0,
    "a cancelled job kept its payload"
  );

  // The handle still works after every cancellation.
  write_at(&driver, &file, 0, b"tail");
  assert_eq!(read_at(&driver, &file, 0, 4), b"tail");
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

/// Cancels an overlapped read that the port already owns and closes the file
/// before the cancellation drains.
///
/// A regular cached file may answer `ReadFile` inline, so the pending read is
/// issued on an empty named pipe where the kernel has to park the request. The
/// handle still travels with the orphan payload until the completion arrives.
#[test]
fn cancel_pending_overlapped_read_with_close() {
  let driver = new_driver();
  let pipe_name = format!(r"\\.\pipe\hio_win_fs_cancel_{}", process::id());
  let wide: Vec<u16> = OsStr::new(&pipe_name).encode_wide().chain([0]).collect();
  // SAFETY: `wide` is a NUL-terminated name that stays alive for the call, the
  // optional security descriptor is null, and a success is a fresh handle owned
  // here. The server side stays synchronous so `ConnectNamedPipe` cannot post a
  // completion the loop would have to harvest.
  let server = unsafe {
    CreateNamedPipeW(
      wide.as_ptr(),
      PIPE_ACCESS_DUPLEX,
      PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT,
      1,
      0,
      0,
      0,
      ptr::null(),
    )
  };
  assert_ne!(server, INVALID_HANDLE_VALUE, "create the named pipe");

  // The driver opens the client end; its empty inbound queue keeps the read
  // pending. The connection is already established when the open returns, so
  // `ConnectNamedPipe` finishes immediately with `ERROR_PIPE_CONNECTED`.
  let file = block_on(
    &driver,
    driver.file_open(vp(Path::new(&pipe_name)), OpenOpt::new().with_read(true)),
  )
  .expect("open the pipe client");
  // SAFETY: `server` is the pipe handle created above and the null overlay asks
  // for the synchronous form.
  let _ = unsafe { ConnectNamedPipe(server, ptr::null_mut()) };

  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  {
    let mut future = pin!(driver.file_read_at(&file, vec![0u8; 64], 0));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "an empty pipe read must stay pending"
    );
  }
  block_on(&driver, driver.file_close(file))
    .expect("close the file while the overlapped read is orphaned");
  pump_until_idle(&driver);
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the slot of the cancelled read must be released"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "the overlapped cancellation must release its orphan"
  );

  // SAFETY: `server` is still the live pipe handle created above.
  let _ = unsafe { CloseHandle(server) };
}

/// Jobs queued in one burst before the loop harvests any completion.
const BURST_JOBS: usize = 1000;

/// Pause between two polls of a controlled barrier.
const GATE_POLL: Duration = Duration::from_millis(1);

/// Time a detached worker is given to exit before the test inspects its work.
const DETACH_SETTLE: Duration = Duration::from_millis(200);

/// Payload that reports every drop through a shared counter.
struct OrphanProbe {
  /// Drops observed so far.
  drop_cnt: Arc<AtomicUsize>,
}

impl Drop for OrphanProbe {
  fn drop(&mut self) {
    self.drop_cnt.fetch_add(1, Ordering::Relaxed);
  }
}

/// Barrier that holds a probe job inside the offload worker.
struct Gate {
  /// Set once the worker entered the job.
  started: AtomicBool,
  /// Set to let the job return.
  release: AtomicBool,
}

impl Gate {
  /// Creates a closed gate.
  fn new() -> Arc<Self> {
    Arc::new(Self {
      started: AtomicBool::new(false),
      release: AtomicBool::new(false),
    })
  }

  /// Waits until the worker entered the job it was handed.
  fn wait_started(&self) {
    let deadline = Instant::now() + TEST_TIMEOUT;
    while !self.started.load(Ordering::Acquire) {
      assert!(
        Instant::now() < deadline,
        "the worker never started the probe job"
      );
      thread::sleep(GATE_POLL);
    }
  }

  /// Lets the parked job return.
  fn release(&self) {
    self.release.store(true, Ordering::Release);
  }

  /// Reports the job as started and parks it until the gate is released.
  fn park(&self) {
    self.started.store(true, Ordering::Release);
    let deadline = Instant::now() + TEST_TIMEOUT;
    while !self.release.load(Ordering::Acquire) {
      assert!(
        Instant::now() < deadline,
        "the probe job was never released"
      );
      thread::sleep(GATE_POLL);
    }
  }
}

/// A worker that finishes within the teardown wait is joined, so the orphan
/// payload of the cancelled job drops exactly once.
#[test]
fn offload_teardown_joins_worker_and_releases_orphan() {
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let gate = Gate::new();
  let driver = new_driver();
  let worker_gate = Arc::clone(&gate);
  driver
    .fs_offload_probe_job(
      OrphanProbe {
        drop_cnt: Arc::clone(&drop_cnt),
      },
      move || {
        worker_gate.park();
        Ok(())
      },
    )
    .expect("queue the probe job");
  gate.wait_started();
  assert_eq!(
    driver.fs_offload_orphan_cnt(),
    1,
    "the cancelled job must orphan its payload"
  );
  assert_eq!(
    drop_cnt.load(Ordering::Relaxed),
    0,
    "the payload must wait for the job"
  );
  // The job ends inside the teardown wait, so the loop joins the worker instead
  // of detaching it and releases the payload on this thread.
  gate.release();
  drop(driver);
  assert_eq!(
    drop_cnt.load(Ordering::Relaxed),
    1,
    "a joined teardown must drop the orphan exactly once"
  );
}

/// A worker still parked past the teardown wait is detached: the handle keeping
/// the orphan payload alive is never released, and a job queued behind the
/// parked one never runs.
#[test]
fn offload_teardown_detaches_worker_and_keeps_orphan() {
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let exec_cnt = Arc::new(AtomicUsize::new(0));
  let gate = Gate::new();
  let driver = new_driver();
  let worker_gate = Arc::clone(&gate);
  driver
    .fs_offload_probe_job(
      OrphanProbe {
        drop_cnt: Arc::clone(&drop_cnt),
      },
      move || {
        worker_gate.park();
        Ok(())
      },
    )
    .expect("queue the blocked probe job");
  gate.wait_started();
  let queued_cnt = Arc::clone(&exec_cnt);
  driver
    .fs_offload_probe_job(
      OrphanProbe {
        drop_cnt: Arc::clone(&drop_cnt),
      },
      move || {
        queued_cnt.fetch_add(1, Ordering::Relaxed);
        Ok(())
      },
    )
    .expect("queue the probe job behind the blocked one");
  // The blocked call outlives the teardown wait, so the loop detaches the worker
  // and keeps the payload that call may still touch alive.
  drop(driver);
  assert_eq!(
    drop_cnt.load(Ordering::Relaxed),
    0,
    "a detached teardown must not drop an orphan"
  );
  gate.release();
  thread::sleep(DETACH_SETTLE);
  assert_eq!(
    exec_cnt.load(Ordering::Relaxed),
    0,
    "a queued job must never start after the pipe closed"
  );
  assert_eq!(
    drop_cnt.load(Ordering::Relaxed),
    0,
    "the detached worker keeps its orphan payloads alive"
  );
}

#[test]
fn offload_burst_coalesces_wakes() {
  let dir = TempDir::new("offload_burst");
  let path = dir.path().join("burst.bin");
  let driver = new_driver();
  let file = open_rw(&driver, &path);
  write_at(&driver, &file, 0, b"burst");
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  // Queue every job before the loop harvests, so the burst reuses one pending
  // wake instead of ringing the loop once per completion.
  let mut futures = Vec::with_capacity(BURST_JOBS);
  for _ in 0..BURST_JOBS {
    let mut future = Box::pin(driver.file_stat(&file));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "a metadata request must park on the worker"
    );
    futures.push(future);
  }

  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut remaining = BURST_JOBS;
  while remaining > 0 {
    futures.retain_mut(|future| match future.as_mut().poll(&mut cx) {
      Poll::Ready(res) => {
        res.expect("stat the open file during the burst");
        remaining -= 1;
        false
      }
      Poll::Pending => true,
    });
    if remaining > 0 {
      assert!(Instant::now() < deadline, "the burst never finished");
      driver
        .submit_wait(Some(WAIT_SLICE))
        .expect("drive the Windows loop");
    }
  }
  pump_until_idle(&driver);

  let wakes = driver.fs_offload_wake_cnt();
  assert!(wakes > 0, "the burst must wake the loop at least once");
  assert!(
    wakes < BURST_JOBS / 4,
    "a burst of {BURST_JOBS} completions must coalesce wakes, got {wakes}"
  );

  // Once the pending wake is consumed, a subsequent completion must claim a
  // fresh wake instead of leaving the later waiter parked.
  block_on(&driver, driver.file_stat(&file)).expect("stat after the burst drained");
  assert!(
    driver.fs_offload_wake_cnt() > wakes,
    "a completion after drain must claim a fresh wake"
  );
  drop(futures);
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

/// Submissions of the admission test, far above the in-flight bound.
const ADMIT_SUBMIT_CNT: usize = 100_000;

/// A worker parked on a blocking call admits no more jobs than the in-flight
/// bound: every later submission waits for a permit, so cancelled requests
/// leave no slot and no orphan payload beyond the bound, and both counts return
/// to zero once the parked call is released.
#[test]
fn offload_admission_bounds_cancelled_requests() {
  let dir = TempDir::new("offload_admit");
  let path = dir.path().join("admit.bin");
  let driver = new_driver();
  let file = open_rw(&driver, &path);
  let gate = Gate::new();
  let worker_gate = Arc::clone(&gate);
  driver
    .fs_offload_probe_job((), move || {
      worker_gate.park();
      Ok(())
    })
    .expect("queue the gated job");
  gate.wait_started();
  let limit = driver.fs_offload_inflight_max();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  for _ in 0..ADMIT_SUBMIT_CNT {
    // A request that meets a full budget parks on the admission wait, so
    // cancelling it right away leaves no slot behind.
    let mut future = pin!(driver.file_stat(&file));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "a metadata request must not answer while the worker is gated"
    );
  }
  let pending = driver.fs_offload_pending_cnt();
  assert!(pending > 0, "the gated requests must own some slot");
  assert!(
    pending <= limit,
    "the cancelled requests kept {pending} slots above the bound {limit}"
  );
  let orphan = driver.fs_offload_orphan_cnt();
  assert!(
    orphan <= limit,
    "the cancelled requests kept {orphan} orphan payloads above the bound {limit}"
  );

  gate.release();
  pump_until_idle(&driver);
  assert_eq!(
    driver.fs_offload_pending_cnt(),
    0,
    "the released worker must return every slot"
  );
  assert_eq!(
    driver.fs_offload_orphan_cnt(),
    0,
    "the released worker must release every orphan payload"
  );

  // Both paths still work once the budget drained.
  block_on(&driver, driver.file_stat(&file)).expect("stat after the bound drained");
  block_on(&driver, driver.file_close(file)).expect("close the file after the bound drained");
}
