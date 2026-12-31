//! Linux-only adapter: `monoio` on the io_uring driver.

use std::{future::Future, time::Duration};

use monoio::{time, time::TimeDriver};

use crate::base::{Drive, YieldOnce};

/// One `monoio` runtime on the io_uring driver.
pub struct MonoioRt {
  rt: monoio::Runtime<TimeDriver<monoio::IoUringDriver>>,
}

impl MonoioRt {
  /// Builds the runtime with the default ring geometry.
  pub fn new() -> Self {
    Self {
      rt: monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .expect("monoio runtime"),
    }
  }
}

impl Default for MonoioRt {
  fn default() -> Self {
    Self::new()
  }
}

impl Drive for MonoioRt {
  const NAME: &'static str = "monoio";
  const TIMER_ARM_SAFE: bool = false;
  const YIELD_ROUNDTRIP: bool = false;

  fn drive<F: Future + 'static>(&mut self, fut: F) -> F::Output {
    self.rt.block_on(fut)
  }

  fn sleep(ns: u64) -> impl Future<Output = ()> {
    time::sleep(Duration::from_nanos(ns))
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static {
    monoio::spawn(fut)
  }

  fn yield_once() -> impl Future<Output = ()> {
    YieldOnce { passed: false }
  }
}
