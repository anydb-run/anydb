//! Type-pinned round-robin selector over homogeneous receivers.
//!
//! [`Select`] already collapses the polling sweep of one receiver family into a
//! single monomorphized call ([`crate::Select`]'s homogeneous operation table),
//! so a second selector implementation would only duplicate the bitmap, arming
//! and fairness protocol. [`TypedSelect`] instead pins the receiver type in its
//! signature: the marker makes every `add`/`recv` reject a foreign receiver at
//! compile time, while the runtime work is [`Select`] with
//! [`SelectMode::Rr`](crate::SelectMode::Rr) verbatim.
//!
//! The selector is therefore a type shell: same wake-up, arming and fairness,
//! no duplicated probe, claim or settle code to keep in sync.

use core::{future::Future, marker::PhantomData, time::Duration};

use crate::{
  error::{RecvErr, RecvTimeoutErr, SelectError, TryRecvErr},
  select::{Select, SelectMode, SelectRx, SelectToken},
};

/// Ready-slot token yielded by [`TypedSelect`] and consumed via `tok.recv(&rx)`.
///
/// `R` is the receiver type of every slot, so the type system already pins the
/// token to that receiver family. `recv` still checks the exact instance
/// address, catching a token handed to a sibling slot of the same type.
#[must_use = "call `tok.recv(&rx)` to consume the selected item"]
pub struct TypedToken<'a, R: SelectRx> {
  inner: SelectToken<'a>,
  _rx: PhantomData<&'a R>,
}

impl<'a, R: SelectRx> TypedToken<'a, R> {
  #[inline]
  fn new(inner: SelectToken<'a>) -> Self {
    Self {
      inner,
      _rx: PhantomData,
    }
  }

  /// Slot index assigned when the channel was added via [`TypedSelect::add`].
  #[inline]
  pub fn slot_idx(&self) -> usize {
    self.inner.slot_idx()
  }

  /// Reads the selected payload from the receiver that produced this token.
  ///
  /// # Panics
  ///
  /// Panics if `rx` is not the exact receiver instance bound to this token's slot.
  #[inline]
  pub fn recv(self, rx: &R) -> R::Item {
    self.inner.recv(rx)
  }
}

/// Fair round-robin selector over N receivers of one concrete type.
///
/// Semantics match [`Select`] with [`SelectMode::Rr`](crate::SelectMode::Rr);
/// the receiver type parameter only adds compile-time checking on top of it.
pub struct TypedSelect<'a, R: SelectRx> {
  inner: Select<'a>,
  _rx: PhantomData<&'a R>,
}

impl<R: SelectRx> Default for TypedSelect<'_, R> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<'a, R: SelectRx + 'a> TypedSelect<'a, R> {
  /// Creates an empty selector.
  pub fn new() -> Self {
    Self {
      inner: Select::new(SelectMode::Rr),
      _rx: PhantomData,
    }
  }

  /// Registers `rx` with this selector, returning its assigned `slot_idx`.
  ///
  /// # Errors
  ///
  /// See [`Select::add`]: a repeated receiver or a single-waiter receiver
  /// already bound elsewhere returns [`SelectError::AlreadySelected`].
  #[inline]
  pub fn add(&mut self, rx: &'a R) -> Result<usize, SelectError> {
    self.inner.add(rx)
  }

  /// Detaches and removes the channel at `slot_idx`; returns `false` if already inactive.
  #[inline]
  pub fn remove(&mut self, slot_idx: usize) -> bool {
    self.inner.remove(slot_idx)
  }

  /// Number of currently active (non-removed) registered channels.
  #[inline]
  pub fn active_cnt(&self) -> usize {
    self.inner.active_cnt()
  }

  /// Non-blocking probe over the registered channels in rotation order.
  #[inline]
  pub fn try_select(&mut self) -> Result<TypedToken<'a, R>, TryRecvErr> {
    self.inner.try_select().map(TypedToken::new)
  }

  /// Blocks until at least one registered channel has an item or all close.
  pub fn select(&mut self) -> Result<TypedToken<'a, R>, RecvErr> {
    self.inner.select().map(TypedToken::new)
  }

  /// Blocks for at most `dur` waiting for any registered channel to become ready.
  pub fn select_timeout(&mut self, dur: Duration) -> Result<TypedToken<'a, R>, RecvTimeoutErr> {
    self.inner.select_timeout(dur).map(TypedToken::new)
  }

  /// Asynchronously selects the next ready channel with zero per-poll heap allocations.
  pub async fn select_async(&mut self) -> Result<TypedToken<'a, R>, RecvErr> {
    self.inner.select_async().await.map(TypedToken::new)
  }

  /// Asynchronously selects racing against `timer`.
  pub async fn select_with_timer<'t, TF>(
    &mut self,
    timer: TF,
  ) -> Result<TypedToken<'a, R>, RecvTimeoutErr>
  where
    TF: Future<Output = ()> + 't,
  {
    self
      .inner
      .select_with_timer(timer)
      .await
      .map(TypedToken::new)
  }

  /// Asynchronously selects racing against `hio_exec`'s 4KB timing wheel (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub async fn select_timeout_async(
    &mut self,
    dur: Duration,
  ) -> Result<TypedToken<'a, R>, RecvTimeoutErr> {
    self
      .inner
      .select_timeout_async(dur)
      .await
      .map(TypedToken::new)
  }
}
