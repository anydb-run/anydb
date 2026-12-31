//! Restore guard for a raw value that must be handed back exactly once.
//!
//! A backend that decomposes an owner into a raw token hands the token to an
//! operation and rebuilds the owner on completion. If the future is cancelled
//! the rebuild never runs, so the token would leak its allocation. This guard
//! runs the rebuild from its own drop unless the caller explicitly disarms it.

use core::mem::ManuallyDrop;

use super::{IoBuf, IoVecBuf, IoVecBufMut, UdpBatch, UdpBatchMut};

/// Holds one raw value and restores it on drop unless disarmed.
///
/// `R` is the token a `split`/`into_raw` call produced and `F` rebuilds the
/// original owner from it. The guard is safe code on purpose: a backend only
/// names the reconstruction function, and the token is always released exactly
/// once whether the operation completes or its future is dropped.
pub struct RawGuard<R, F: FnOnce(R)> {
  /// Token waiting for its single restore.
  raw: ManuallyDrop<R>,
  /// Rebuild callback, or `None` after a disarm.
  restore: Option<F>,
}

impl<R, F: FnOnce(R)> RawGuard<R, F> {
  /// Arms the guard around one un-restored token.
  #[inline]
  pub const fn new(raw: R, restore: F) -> Self {
    Self {
      raw: ManuallyDrop::new(raw),
      restore: Some(restore),
    }
  }

  /// Hands the token back to the caller and disarms the guard.
  #[inline]
  pub fn disarm(mut self) -> R {
    self.restore = None;
    // SAFETY: the token is initialized exactly once and never taken while a
    // restore callback is armed, so this moves it out for the last time.
    unsafe { ManuallyDrop::take(&mut self.raw) }
  }
}

impl<R, F: FnOnce(R)> Drop for RawGuard<R, F> {
  fn drop(&mut self) {
    if let Some(restore) = self.restore.take() {
      // SAFETY: a live guard always holds its initialized token.
      restore(unsafe { ManuallyDrop::take(&mut self.raw) });
    }
  }
}

/// Generates a typed raw restore guard wrapping [`RawGuard`].
macro_rules! raw_guard_kind {
  (
    $(#[$meta:meta])*
    pub struct $name:ident<$trait:ident, $restore_fn:ident, $drop_fn:ident, $from_raw:ident>,
    $new_doc:expr,
    $restore_doc:expr
  ) => {
    $(#[$meta])*
    pub struct $name<B: $trait>(RawGuard<<B as $trait>::Raw, fn(<B as $trait>::Raw)>);

    impl<B: $trait> $name<B> {
      #[doc = $new_doc]
      #[inline]
      pub unsafe fn new(raw: B::Raw) -> Self {
        Self(RawGuard::new(raw, $drop_fn::<B> as fn(B::Raw)))
      }

      #[doc = $restore_doc]
      #[inline]
      pub unsafe fn $restore_fn(self) -> B {
        // SAFETY: forwarded from this method's contract; the token is un-restored.
        unsafe { B::$from_raw(self.0.disarm()) }
      }
    }

    /// Rebuilds and drops one un-restored token on orphan cleanup.
    fn $drop_fn<B: $trait>(raw: B::Raw) {
      // SAFETY: the guard restores a token produced by one un-restored split call.
      drop(unsafe { B::$from_raw(raw) });
    }
  };
}

raw_guard_kind!(
  /// Restore guard for one buffer decomposed into its raw token.
  pub struct BufRawGuard<IoBuf, into_buf, drop_buf_raw, from_raw>,
  "Wraps an un-restored token produced by `IoBuf::into_raw` or `IoBufMut::into_raw_mut`.\n\n# Safety\n\n`raw` must come from one split call on a `B` that has not been restored, and no other owner may free or write to that allocation.",
  "Rebuilds the owned buffer without running the drop guard.\n\n# Safety\n\nThe inner token must come from one matching split call and must not have been restored yet."
);

raw_guard_kind!(
  /// Restore guard for one scatter/gather readable vector decomposed into its raw token.
  pub struct VecRawGuard<IoVecBuf, into_vec, drop_vec_raw, from_raw>,
  "Wraps an un-restored token produced by `IoVecBuf::into_raw_vec`.\n\n# Safety\n\n`raw` must come from one `into_raw_vec` call on `B` that has not been restored yet.",
  "Rebuilds the owned vector without running the drop guard.\n\n# Safety\n\nThe inner token must come from one matching split call and must not have been restored yet."
);

raw_guard_kind!(
  /// Restore guard for one scatter/gather writable vector decomposed into its raw token.
  pub struct VecMutRawGuard<IoVecBufMut, into_vec, drop_vec_mut_raw, from_raw>,
  "Wraps an un-restored token produced by `IoVecBufMut::into_raw_mut_vec`.\n\n# Safety\n\n`raw` must come from one `into_raw_mut_vec` call on `B` that has not been restored yet.",
  "Rebuilds the owned vector without running the drop guard.\n\n# Safety\n\nThe inner token must come from one matching split call and must not have been restored yet."
);

raw_guard_kind!(
  /// Restore guard for one send datagram batch decomposed into its raw token.
  pub struct BatchRawGuard<UdpBatch, into_batch, drop_batch_raw, from_raw_batch>,
  "Wraps an un-restored token produced by `UdpBatch::into_raw_batch`.\n\n# Safety\n\n`raw` must come from one `into_raw_batch` call on `B` that has not been restored yet.",
  "Rebuilds the owned batch without running the drop guard.\n\n# Safety\n\nThe inner token must come from one matching split call and must not have been restored yet."
);

raw_guard_kind!(
  /// Restore guard for one receive datagram batch decomposed into its raw token.
  pub struct BatchMutRawGuard<UdpBatchMut, into_batch, drop_batch_mut_raw, from_raw_mut_batch>,
  "Wraps an un-restored token produced by `UdpBatchMut::into_raw_mut_batch`.\n\n# Safety\n\n`raw` must come from one `into_raw_mut_batch` call on `B` that has not been restored yet.",
  "Rebuilds the owned batch without running the drop guard.\n\n# Safety\n\nThe inner token must come from one matching split call and must not have been restored yet."
);
