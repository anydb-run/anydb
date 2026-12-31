//! Teardown of the blocking disk pool.

#![cfg(all(unix, not(miri)))]

use core::{
  pin::pin,
  sync::atomic::{AtomicBool, Ordering},
  task::{Context, Poll, Waker},
};
use std::{
  cell::{Cell, OnceCell},
  fs,
  future::Future,
  rc::Rc,
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use hio_fsblock::{
  FsBlockHost, FsPool, detached_worker_cnt,
  op::{file_open, file_readv_at},
};
use hio_test_support::tmp_path;
use hio_trait::{AuxDrain, IoResult, OpenOpt, PathView, RemoteWake};

/// Serializes the tests that observe the process-wide detach counter.
///
/// [`detached_worker_cnt`] counts workers across the whole process, so any test
/// that measures a delta must not run beside another test that detaches a
/// worker. The guard takes this flag on construction and releases it on drop,
/// which keeps a future test from masking the increment this one expects.
static DETACH_BUSY: AtomicBool = AtomicBool::new(false);

/// Exclusive hold on the detach counter measurement.
struct DetachGuard;

impl DetachGuard {
  /// Takes the flag, sleeping until the previous holder released it.
  fn acquire() -> Self {
    while DETACH_BUSY
      .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
      .is_err()
    {
      thread::sleep(Duration::from_millis(1));
    }
    Self
  }
}

impl Drop for DetachGuard {
  fn drop(&mut self) {
    DETACH_BUSY.store(false, Ordering::Release);
  }
}

/// Wake handle of a pool that no loop drives.
#[derive(Clone, Copy)]
struct NopWake;

impl RemoteWake for NopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Loop state the generic file operations reach through [`FsBlockHost`].
struct TestHost {
  /// Owner shared with the adopted file handles.
  owner: Rc<()>,
  /// Disk pool started on the first operation.
  pool: OnceCell<Rc<FsPool>>,
}

impl FsBlockHost for TestHost {
  type Owner = ();

  fn owner(&self) -> &Rc<Self::Owner> {
    &self.owner
  }

  fn fs_pool_started(&self) -> bool {
    self.pool.get().is_some()
  }

  fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    if self.pool.get().is_none() {
      let pool = FsPool::start(NopWake, "hio-fsblock-reclaim-test")?;
      let _ = self.pool.set(pool);
    }
    Ok(self.pool.get().expect("the pool was just stored"))
  }
}

/// Drives one future to completion, draining the pool on every pending poll.
fn block_on<F: Future>(future: F, pool: &Rc<FsPool>) -> F::Output {
  let mut future = pin!(future);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => {
        let _ = pool.drain();
        thread::yield_now();
      }
    }
  }
}

/// Owner that reports its release, standing in for a descriptor or a buffer.
struct DropProbe(Rc<Cell<bool>>);

impl Drop for DropProbe {
  fn drop(&mut self) {
    self.0.set(true);
  }
}

/// Blocks until `flag` is set, so a stuck worker fails the test instead of
/// hanging it.
fn wait_flag(flag: &AtomicBool) {
  let deadline = Instant::now() + Duration::from_secs(10);
  while !flag.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "the disk worker did not start");
    thread::sleep(Duration::from_millis(1));
  }
}

#[test]
fn detach_leaks_the_payload_a_running_job_still_uses() {
  // Hold the serialization flag for the whole measurement so no concurrent test
  // can move the process-wide detach counter.
  let _guard = DetachGuard::acquire();
  let pool = FsPool::start(NopWake, "hio-fsblock-detach-test").expect("start pool");
  let started = Arc::new(AtomicBool::new(false));
  let release = Arc::new(AtomicBool::new(false));
  let dropped = Rc::new(Cell::new(false));
  let worker_started = Arc::clone(&started);
  let worker_release = Arc::clone(&release);
  {
    let fut = pool.run_blocking_with(DropProbe(Rc::clone(&dropped)), move || {
      worker_started.store(true, Ordering::Release);
      // Hold the worker inside the call past the teardown wait.
      while !worker_release.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(1));
      }
      Ok(7u32)
    });
    let mut fut = pin!(fut);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "the task blocks");
    wait_flag(&started);
  }
  // The future dropped above and parked its slot owner beside the cancelled
  // slot, which the worker is now using for this very job.
  let detached_before = detached_worker_cnt();
  // The worker is still inside the closure, so teardown can only detach it.
  drop(pool);
  assert_eq!(
    detached_worker_cnt(),
    detached_before + 1,
    "teardown must detach exactly the worker stuck in a blocking call"
  );
  // Releasing the payload here would free the result slot the detached worker
  // writes and the descriptor or buffer it reads.
  assert!(!dropped.get(), "the cancelled payload must stay alive");
  release.store(true, Ordering::Release);
  thread::sleep(Duration::from_millis(20));
  assert!(
    !dropped.get(),
    "the leaked payload outlives the detached call"
  );
}

#[test]
fn idle_open_buffers_are_released_while_a_job_is_live() {
  let host = TestHost {
    owner: Rc::new(()),
    pool: OnceCell::new(),
  };
  let pool = Rc::clone(host.fs_pool().expect("the disk pool starts"));
  let path = tmp_path("reclaim");
  fs::write(&path, b"0123456789abcdef").expect("the temporary file is writable");
  // One open and one scatter read hand an idle path buffer and an idle segment
  // table back to the pool through the completion drain.
  let opt = OpenOpt::new().with_read(true);
  let handle = block_on(file_open(&host, PathView::from(path.as_path()), opt), &pool)
    .expect("the temporary file is openable");
  let buf_li = vec![vec![0u8; 4], vec![0u8; 12]];
  let (res, buf_li) = block_on(file_readv_at(&host, &handle, buf_li, 0), &pool);
  assert_eq!(res.expect("the scatter read succeeds"), 16);
  let read: Vec<u8> = buf_li.into_iter().flatten().collect();
  assert_eq!(read.as_slice(), b"0123456789abcdef".as_slice());
  drop(handle);
  let _ = fs::remove_file(&path);

  // One live job holds the only slab page, so the slab itself cannot be
  // reclaimed while the recycled buffers already can.
  let started = Arc::new(AtomicBool::new(false));
  let release = Arc::new(AtomicBool::new(false));
  let worker_started = Arc::clone(&started);
  let worker_release = Arc::clone(&release);
  let job = pool.run_blocking(move || {
    worker_started.store(true, Ordering::Release);
    while !worker_release.load(Ordering::Acquire) {
      thread::sleep(Duration::from_millis(1));
    }
    Ok(7u32)
  });
  let mut job = pin!(job);
  let mut cx = Context::from_waker(Waker::noop());
  assert!(
    job.as_mut().poll(&mut cx).is_pending(),
    "the job stays in flight while its release flag is clear"
  );
  wait_flag(&started);
  assert_eq!(
    pool.live_slot_cnt(),
    1,
    "the in-flight job owns the only live slot"
  );

  // The idle path and segment buffers are reclaimable while the job runs, and
  // one idle pass releases them even though the slot is still live.
  assert!(
    pool.has_dirty_reclaim(),
    "recycled path and iovec buffers are reclaimable state"
  );
  pool.reclaim_idle(0);
  assert!(
    !pool.has_dirty_reclaim(),
    "an idle pass released the buffers without waiting for the job"
  );

  release.store(true, Ordering::Release);
  let outcome = loop {
    match job.as_mut().poll(&mut cx) {
      Poll::Ready(out) => break out,
      Poll::Pending => {
        let _ = pool.drain();
        thread::yield_now();
      }
    }
  };
  assert_eq!(
    outcome.expect("the blocking job completes"),
    7u32,
    "the job reports its own result"
  );
  assert_eq!(
    pool.live_slot_cnt(),
    0,
    "the finished job released its slot"
  );

  // The drained slab keeps its now-empty page until an idle pass releases it.
  assert!(
    pool.has_dirty_reclaim(),
    "the empty slab page is reclaimable state"
  );
  pool.reclaim_idle(u64::MAX / 2);
  assert!(
    !pool.has_dirty_reclaim(),
    "a drained pool must not arm the reclaim deadline"
  );
}
