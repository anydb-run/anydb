//! `compio` adapter over a single-threaded compio runtime.
//!
//! `compio` reaches task spawning only through a runtime method, so the
//! adapter publishes the active runtime on a thread-local while `drive`
//! polls: [`compio_spawn`] then works from any associated function exactly
//! like the free spawn entry of the other runtimes.

use std::{cell::RefCell, future::Future, rc::Rc, time::Duration};

use compio::{
  runtime::{JoinHandle, Runtime},
  time::sleep,
};

use crate::base::{Drive, JoinDrop, YieldOnce};

thread_local! {
  /// Runtime of the innermost `drive` call on this thread.
  static CURRENT: RefCell<Option<Rc<Runtime>>> = const { RefCell::new(None) };
}

/// Spawns on the runtime of the innermost `drive` call.
///
/// # Panics
///
/// Panics outside a driven body, which no registered scenario does.
pub(crate) fn compio_spawn<T: 'static>(fut: impl Future<Output = T> + 'static) -> JoinHandle<T> {
  CURRENT
    .with(|slot| slot.borrow().clone())
    .expect("compio spawn outside drive")
    .spawn(fut)
}

/// One single-threaded compio runtime, created once per case and reused
/// across every timed batch.
pub struct CompioRt {
  rt: Rc<Runtime>,
}

impl CompioRt {
  /// Builds the runtime with every driver enabled.
  pub fn new() -> Self {
    Self {
      rt: Rc::new(Runtime::new().expect("compio runtime")),
    }
  }
}

/// Clears the published runtime even when a scenario body panics.
struct CtxGuard;

impl Drop for CtxGuard {
  fn drop(&mut self) {
    CURRENT.with(|slot| *slot.borrow_mut() = None);
  }
}

impl Default for CompioRt {
  fn default() -> Self {
    Self::new()
  }
}

impl Drive for CompioRt {
  const NAME: &'static str = "compio";

  fn drive<F: Future + 'static>(&mut self, fut: F) -> F::Output {
    CURRENT.with(|slot| *slot.borrow_mut() = Some(Rc::clone(&self.rt)));
    let _guard = CtxGuard;
    self.rt.block_on(fut)
  }

  fn sleep(ns: u64) -> impl Future<Output = ()> {
    sleep(Duration::from_nanos(ns))
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static {
    JoinDrop {
      join: compio_spawn(fut),
    }
  }

  fn yield_once() -> impl Future<Output = ()> {
    YieldOnce { passed: false }
  }
}
