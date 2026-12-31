//! Lock-free job pipe between the offload loop and its worker thread.

use core::{
  hint,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::{
  io,
  panic::{AssertUnwindSafe, catch_unwind},
};

use hio_queue::{RawQueue, SpscSeg, park::Doorbell};
use hio_trait::{IoError, RemoteWake};

use super::{OffloadDone, OffloadJob, TXT_OFFLOAD_PANICKED};
use crate::wake::WinWake;

/// Lock-free job queue shared with the offload worker via `hio_queue`.
///
/// The admission budget bounds how many jobs wait here: a submission only
/// pushes after it was granted a permit.
pub(super) struct JobPipe {
  queue: SpscSeg<OffloadJob>,
  bell: Doorbell,
  pub(super) closed: AtomicBool,
  wake_pending: AtomicBool,
  /// Number of wake calls the worker issued for finished jobs.
  wake_cnt: AtomicUsize,
}

impl JobPipe {
  pub(super) fn new() -> Self {
    Self {
      queue: SpscSeg::new(),
      bell: Doorbell::new(),
      closed: AtomicBool::new(false),
      wake_pending: AtomicBool::new(false),
      wake_cnt: AtomicUsize::new(0),
    }
  }

  #[inline]
  pub(super) fn push(&self, job: OffloadJob) {
    // SAFETY: the loop side is the sole producer of this pipe.
    unsafe { self.queue.push(job) };
    self.bell.ring();
  }

  /// Pops the next job; only the offload worker consumes this pipe.
  #[inline]
  fn pop(&self) -> Option<OffloadJob> {
    // SAFETY: the worker thread is the sole consumer of `queue`.
    unsafe { self.queue.try_pop() }
  }

  pub(super) fn close(&self) {
    self.closed.store(true, Ordering::Release);
    self.bell.ring();
  }

  /// Records a finished job and reports whether the worker should wake the loop.
  ///
  /// A burst of completions sets the flag once: every later completion reuses
  /// the pending wake until the loop starts harvesting.
  #[inline]
  fn claim_wake(&self) -> bool {
    !self.wake_pending.swap(true, Ordering::SeqCst)
  }

  /// Clears the pending wake before one harvest pass.
  #[inline]
  pub(super) fn clear_wake(&self) {
    self.wake_pending.store(false, Ordering::SeqCst);
  }

  /// Consumes the pending wake and reports whether it was set.
  #[inline]
  pub(super) fn take_wake(&self) -> bool {
    self.wake_pending.swap(false, Ordering::SeqCst)
  }

  /// Wake calls issued by the worker so far.
  #[cfg(feature = "test-support")]
  #[inline]
  pub(super) fn wake_cnt(&self) -> usize {
    self.wake_cnt.load(Ordering::Relaxed)
  }

  fn pop_wait(&self) -> Option<OffloadJob> {
    loop {
      if self.closed.load(Ordering::Acquire) {
        // A closed pipe starts no further job: the loop that queued it is gone.
        return None;
      }
      if let Some(job) = self.pop() {
        return Some(job);
      }
      self.bell.arm();
      if let Some(job) = self.pop() {
        self.bell.disarm();
        return Some(job);
      }
      if self.closed.load(Ordering::Acquire) {
        self.bell.disarm();
        return None;
      }
      self.bell.wait_if_armed();
      self.bell.disarm();
    }
  }
}

/// Polls the job queue this many times before the worker parks.
///
/// A caller that opens one file and immediately issues another hands the second
/// job over within a few hundred nanoseconds, so a short spin keeps the worker
/// from arming and disarming its doorbell once per job.
const JOB_SPIN_CNT: u32 = 64;

/// Takes a queued job, spinning briefly so a burst never parks the worker
/// between two submissions.
fn spin_job(job_pipe: &JobPipe) -> Option<OffloadJob> {
  for _ in 0..JOB_SPIN_CNT {
    if job_pipe.closed.load(Ordering::Acquire) {
      return None;
    }
    if let Some(job) = job_pipe.pop() {
      return Some(job);
    }
    hint::spin_loop();
  }
  None
}

/// Runs one job on the worker and reports its outcome.
pub(super) fn worker_loop(job_pipe: &JobPipe, done_tx: &SpscSeg<OffloadDone>, wake: &WinWake) {
  loop {
    let job = match spin_job(job_pipe) {
      Some(job) => Some(job),
      None => job_pipe.pop_wait(),
    };
    let Some(job) = job else {
      return;
    };
    // A panicking operation must still report a completion, otherwise its slot
    // and payload would never be released.
    let outcome = match catch_unwind(AssertUnwindSafe(job.run)) {
      Ok(outcome) => outcome,
      Err(_) => Err(IoError::from(io::Error::other(TXT_OFFLOAD_PANICKED))),
    };
    // SAFETY: this worker is the sole producer of the done queue.
    unsafe {
      done_tx.push(OffloadDone {
        id: job.id,
        outcome,
      });
    }
    if job_pipe.claim_wake() {
      job_pipe.wake_cnt.fetch_add(1, Ordering::Relaxed);
      let _ = wake.wake();
    }
  }
}
