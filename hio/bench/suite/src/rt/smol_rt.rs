//! `smol` adapter over a local executor and the async-io reactor.
//!
//! `smol::spawn` reaches the global thread pool and demands a `Send` future,
//! while the shared scenarios hold `!Send` state on the driving thread. The
//! adapter therefore runs one `LocalExecutor` and publishes it on a
//! thread-local while `drive` polls, so [`Drive::spawn`] works like every
//! other adapter.

use std::{cell::RefCell, future::Future, rc::Rc, time::Duration};

use smol::{LocalExecutor, Timer};

use crate::base::{Drive, JoinDrop, YieldOnce};

thread_local! {
  /// Executor of the innermost `drive` call on this thread.
  static CURRENT: RefCell<Option<Rc<LocalExecutor<'static>>>> =
    const { RefCell::new(None) };
}

/// One local executor driven by `smol::block_on` on the calling thread.
pub struct SmolRt {
  ex: Rc<LocalExecutor<'static>>,
}

impl Default for SmolRt {
  fn default() -> Self {
    Self::new()
  }
}

impl SmolRt {
  /// Creates the executor.
  pub fn new() -> Self {
    Self {
      ex: Rc::new(LocalExecutor::new()),
    }
  }
}

/// Spawns on the executor of the innermost `drive` call.
///
/// # Panics
///
/// Panics outside a driven body, which no registered scenario does.
pub(crate) fn local_spawn<T: 'static>(fut: impl Future<Output = T> + 'static) -> smol::Task<T> {
  CURRENT
    .with(|slot| slot.borrow().clone())
    .expect("smol spawn outside drive")
    .spawn(fut)
}

/// Clears the published executor even when a scenario body panics.
struct CtxGuard;

impl Drop for CtxGuard {
  fn drop(&mut self) {
    CURRENT.with(|slot| *slot.borrow_mut() = None);
  }
}

impl Drive for SmolRt {
  const NAME: &'static str = "smol";

  fn drive<F: Future + 'static>(&mut self, fut: F) -> F::Output {
    CURRENT.with(|slot| *slot.borrow_mut() = Some(Rc::clone(&self.ex)));
    let _guard = CtxGuard;
    smol::block_on(self.ex.run(fut))
  }

  fn sleep(ns: u64) -> impl Future<Output = ()> {
    JoinDrop {
      join: Timer::after(Duration::from_nanos(ns)),
    }
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static {
    local_spawn(fut)
  }

  fn yield_once() -> impl Future<Output = ()> {
    YieldOnce { passed: false }
  }
}
