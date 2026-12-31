//! Shared minimal park-driven executor scaffold for the example and integration tests.

use std::{
  future::Future,
  rc::Rc,
  thread::{self, Thread},
  time::Duration,
};

use hio_exec::Executor;
use hio_trait::{IoDriver, IoResult, RemoteWake};

// Minimal wake handle that unparks the thread owning the driver.
#[derive(Clone)]
struct ParkWake(Thread);

impl RemoteWake for ParkWake {
  fn wake(&self) -> IoResult<()> {
    self.0.unpark();
    Ok(())
  }
}

// Minimal single-threaded driver that parks until the next wake or timeout.
struct ParkDriver(Thread);

impl ParkDriver {
  fn current() -> Self {
    Self(thread::current())
  }
}

impl IoDriver for ParkDriver {
  type Wake = ParkWake;

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    match timeout {
      Some(dur) => thread::park_timeout(dur),
      None => thread::park(),
    }
    Ok(0)
  }

  fn local_wake(&self) -> Self::Wake {
    ParkWake(self.0.clone())
  }
}

/// Run a future to completion on the current thread with the park driver.
pub fn block_on<F: Future>(fut: F) -> IoResult<F::Output> {
  Executor::new(Rc::new(ParkDriver::current())).try_block_on(fut)
}
