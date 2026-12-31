//! Minimal `tokio` current-thread runtime for the protocol scenes.
//!
//! The TLS and DNS rows need one real `tokio` reactor to drive their rival
//! stacks without pulling every `tokio` scene of `bench-tokio` into a
//! standalone `bench-tls` or `bench-dns` build.

use std::future::Future;

use tokio::runtime::{Builder, Runtime};

/// One current-thread runtime with every driver enabled.
pub struct TokioSolo {
  /// Runtime that drives the scene body.
  rt: Runtime,
}

impl TokioSolo {
  /// Builds the runtime on the wall clock.
  pub fn new() -> Self {
    Self {
      rt: Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime"),
    }
  }

  /// Drives one scenario body to completion on this runtime.
  #[inline]
  pub fn drive<F: Future>(&self, fut: F) -> F::Output {
    self.rt.block_on(fut)
  }
}

impl Default for TokioSolo {
  fn default() -> Self {
    Self::new()
  }
}
