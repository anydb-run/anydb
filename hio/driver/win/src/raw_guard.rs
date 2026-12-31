//! Single restore point for a buffer decomposed into a raw token.
//!
//! Every network and file operation hands a buffer to the kernel as a raw
//! token and rebuilds the buffer on completion. A cancelled future never
//! reaches the rebuild, so [`hio_trait::RawGuard`] runs it from its drop path
//! instead. The guard only stores the token and one function pointer, so a
//! restore costs no allocation and no branch beyond the `Option` test.

use core::marker::PhantomData;

use hio_trait::{IoBuf, IoVecBuf, IoVecBufMut, RawGuard as TraitRawGuard};

/// Guard that restores one decomposed token and rebuilds its owner on drop.
///
/// The token and the rebuild function the matching [`RawOwner`] names are the
/// ones the shared [`hio_trait::RawGuard`] stores.
pub(crate) type RawGuard<R> = hio_trait::RawGuard<R, fn(R)>;

/// Rebuild rule of one decomposition trait.
///
/// The trait is implemented once per buffer contract, so the guard's drop path
/// rebuilds through the same `from_raw` a successful completion uses instead of
/// duplicating a destructor per call site.
pub(crate) trait RawOwner {
  /// Decomposed token the guard keeps.
  type Raw;
  /// Owner rebuilt from the token.
  type Owner;

  /// Rebuilds the owner from one un-restored token.
  fn rebuild(raw: Self::Raw) -> Self::Owner;
}

/// Rebuild rule of a readable buffer.
pub(crate) struct IoBufOwner<B>(PhantomData<B>);

impl<B: IoBuf> RawOwner for IoBufOwner<B> {
  type Raw = B::Raw;
  type Owner = B;

  #[inline]
  fn rebuild(raw: B::Raw) -> B {
    // SAFETY: the caller hands back one token of an un-restored `into_raw`, and
    // this call is its only rebuild.
    unsafe { B::from_raw(raw) }
  }
}

/// Rebuild rule of a readable scatter/gather buffer.
pub(crate) struct IoVecBufOwner<B>(PhantomData<B>);

impl<B: IoVecBuf> RawOwner for IoVecBufOwner<B> {
  type Raw = B::Raw;
  type Owner = B;

  #[inline]
  fn rebuild(raw: B::Raw) -> B {
    // SAFETY: the caller hands back one token of an un-restored `into_raw_vec`,
    // and this call is its only rebuild.
    unsafe { B::from_raw(raw) }
  }
}

/// Rebuild rule of a writable scatter/gather buffer.
pub(crate) struct IoVecBufMutOwner<B>(PhantomData<B>);

impl<B: IoVecBufMut> RawOwner for IoVecBufMutOwner<B> {
  type Raw = B::Raw;
  type Owner = B;

  #[inline]
  fn rebuild(raw: B::Raw) -> B {
    // SAFETY: the caller hands back one token of an un-restored
    // `into_raw_mut_vec`, and this call is its only rebuild.
    unsafe { B::from_raw(raw) }
  }
}

/// Drop callback of one [`RawOwner`].
#[inline]
fn drop_owner<O: RawOwner>(raw: O::Raw) {
  drop(O::rebuild(raw));
}

/// Arms the guard around one token produced by `O`'s decomposition.
#[inline]
pub(crate) fn guard_new<O: RawOwner>(raw: O::Raw) -> RawGuard<O::Raw> {
  TraitRawGuard::new(raw, drop_owner::<O> as fn(O::Raw))
}

/// Rebuilds the owner of a completed operation and disarms its guard.
#[inline]
pub(crate) fn guard_restore<O: RawOwner>(guard: RawGuard<O::Raw>) -> O::Owner {
  O::rebuild(guard.disarm())
}
