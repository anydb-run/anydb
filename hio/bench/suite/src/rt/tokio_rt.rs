//! `tokio` adapters: one current-thread runtime with paused time and one
//! fixed-width multi-thread runtime.

use std::{future::Future, time::Duration};

use tokio::{
  runtime::{Builder, Runtime},
  task::{LocalSet, spawn_local, yield_now},
  time::sleep,
};

use crate::base::{Drive, JoinDrop};

/// Current-thread runtime with the time driver paused, so sleep scenes finish
/// on virtual time like the hio adapter.
pub struct TokioCt {
  rt: Runtime,
  local: LocalSet,
}

impl TokioCt {
  /// Builds the runtime with the time driver started paused, so timer
  /// scenes finish on virtual time.
  pub fn new() -> Self {
    Self::build(true)
  }

  /// Builds the runtime on the wall clock for scenes waiting on real IO.
  pub fn real() -> Self {
    Self::build(false)
  }

  /// Builds the runtime with every driver enabled.
  fn build(paused: bool) -> Self {
    let mut builder = Builder::new_current_thread();
    builder.enable_all();
    if paused {
      builder.start_paused(true);
    }
    Self {
      rt: builder.build().unwrap(),
      local: LocalSet::new(),
    }
  }
}

impl Default for TokioCt {
  fn default() -> Self {
    Self::new()
  }
}

impl Drive for TokioCt {
  const NAME: &'static str = "tokio-ct";
  const VIRTUAL_SLEEP: bool = true;

  fn drive<F: Future + 'static>(&mut self, fut: F) -> F::Output {
    let _scope = self.local.enter();
    let join = spawn_local(fut);
    self.local.block_on(&self.rt, async {
      // The profile aborts on panic, so the join error half is unreachable.
      join.await.unwrap()
    })
  }

  fn sleep(ns: u64) -> impl Future<Output = ()> {
    sleep(Duration::from_nanos(ns))
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static {
    JoinDrop {
      join: spawn_local(fut),
    }
  }

  fn yield_once() -> impl Future<Output = ()> {
    yield_now()
  }
}

/// Multi-thread runtime with a fixed worker width for comparable numbers.
///
/// The scenarios hold `!Send` state on the driving thread, so the adapter
/// drives them through a `LocalSet` while the worker threads below stay
/// available for the runtime internals.
pub struct TokioMt {
  rt: Runtime,
  local: LocalSet,
}

/// Worker thread count of the multi-thread adapter.
const WORKER_CNT: usize = 4;

impl TokioMt {
  /// Builds the runtime with the fixed worker width.
  pub fn new() -> Self {
    Self {
      rt: Builder::new_multi_thread()
        .worker_threads(WORKER_CNT)
        .enable_all()
        .build()
        .unwrap(),
      local: LocalSet::new(),
    }
  }
}

impl Default for TokioMt {
  fn default() -> Self {
    Self::new()
  }
}

impl Drive for TokioMt {
  const NAME: &'static str = "tokio-mt";
  const VIRTUAL_SLEEP: bool = false;

  fn spawn_worker(
    fut: impl Future<Output = ()> + Send + 'static,
  ) -> impl Future<Output = ()> + 'static {
    // The multi-thread runtime owns a work-stealing pool, so a `Send` body is
    // handed to it instead of the local set that would keep the task on the
    // driving thread and leave every worker idle.
    JoinDrop {
      join: tokio::spawn(fut),
    }
  }

  fn drive<F: Future + 'static>(&mut self, fut: F) -> F::Output {
    let _scope = self.local.enter();
    let join = spawn_local(fut);
    self.local.block_on(&self.rt, async {
      // The profile aborts on panic, so the join error half is unreachable.
      join.await.unwrap()
    })
  }

  fn sleep(ns: u64) -> impl Future<Output = ()> {
    sleep(Duration::from_nanos(ns))
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static {
    JoinDrop {
      join: spawn_local(fut),
    }
  }

  fn yield_once() -> impl Future<Output = ()> {
    yield_now()
  }
}
