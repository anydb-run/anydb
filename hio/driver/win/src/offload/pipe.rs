//! Lock-free job pipe between the offload loop and its worker thread.

use std::{
  io,
  panic::{AssertUnwindSafe, catch_unwind},
};

use hio_queue::SpscWorkerChannel;
use hio_trait::{IoError, RemoteWake};

use super::{OffloadDone, OffloadJob, TXT_OFFLOAD_PANICKED};
use crate::wake::WinWake;

/// Bidirectional offload job and outcome channel backed by `hio_queue`.
pub(super) type JobPipe = SpscWorkerChannel<OffloadJob, OffloadDone>;

/// Runs jobs on the offload worker until `pipe` is closed.
pub(super) fn worker_loop(pipe: &JobPipe, wake: &WinWake) {
  let mut worked = false;
  // SAFETY: this worker thread is the sole consumer of `sub` and sole producer
  // of `done` inside `pipe`.
  while let Some(job) = unsafe { pipe.recv_sub(worked) } {
    worked = true;
    // A panicking operation must still report a completion, otherwise its slot
    // and payload would never be released.
    let outcome = match catch_unwind(AssertUnwindSafe(job.run)) {
      Ok(outcome) => outcome,
      Err(_) => Err(IoError::from(io::Error::other(TXT_OFFLOAD_PANICKED))),
    };
    // SAFETY: see above.
    unsafe {
      pipe.push_done(
        OffloadDone {
          id: job.id,
          outcome,
        },
        || wake.wake(),
      );
    }
  }
}
