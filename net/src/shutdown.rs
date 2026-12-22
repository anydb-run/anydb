//! Event-driven graceful-shutdown latch backed by [`hio_conn::Shutdown`].

use hio::{conn::arm_shutdown, signal::SignalError};
use hio_conn::Shutdown as HioShutdown;

/// Shareable graceful-shutdown token.
#[derive(Clone, Default)]
pub struct Shutdown {
  /// Underlying protocol-agnostic shutdown latch.
  inner: HioShutdown,
}

impl Shutdown {
  /// Creates an idle token.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Exposes the underlying [`hio_conn::Shutdown`] token.
  #[inline]
  #[must_use]
  pub(crate) const fn inner(&self) -> &HioShutdown {
    &self.inner
  }

  /// Arms `SIGINT` and `SIGTERM` on the current core.
  ///
  /// # Errors
  ///
  /// Returns [`SignalError::NoRuntime`] outside an hio runtime, or the backend
  /// failure raised while installing the watch.
  #[inline]
  pub fn arm(&self) -> Result<(), SignalError> {
    arm_shutdown(&self.inner)
  }

  /// Whether a signal or a manual request already set the latch.
  #[inline]
  #[must_use]
  pub fn hit(&self) -> bool {
    self.inner.hit()
  }

  /// Sets the latch manually and wakes every waiter.
  #[inline]
  pub fn trigger(&self) {
    self.inner.trigger();
  }

  /// Builds a child latch that also fires when this parent stops.
  #[inline]
  #[must_use]
  pub fn child(&self) -> Self {
    Self {
      inner: self.inner.child(),
    }
  }

  /// Awaits the latch becoming hit.
  #[inline]
  pub async fn wait(&self) {
    self.inner.wait().await;
  }
}
