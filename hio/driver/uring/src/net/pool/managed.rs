//! The managed buffer handle and its `IoBuf`/`IoBufMut`/`SetLen` contracts.

use super::*;

/// Buffer rented from a [`UringBufPool`] and returned on drop.
///
/// The block itself lives in the pool's rental table for the whole rental, so a
/// handle is only the pool and its slot: 16 bytes, no matter which storage the
/// rental uses.
pub struct UringManagedBuf {
  /// Keeps the pool alive, counts the rental and frees its slot on drop.
  pub(super) guard: RentGuard,
}

impl Deref for UringManagedBuf {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &[u8] {
    self.guard.inner.rent_slice(self.guard.idx)
  }
}

impl AsRef<[u8]> for UringManagedBuf {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.guard.inner.rent_slice(self.guard.idx)
  }
}

/// Owner token of one [`UringManagedBuf`] handed to the kernel.
///
/// The block stays in the pool table while the kernel owns it, so an orphaned
/// token only has to free its slot instead of rebuilding a storage token.
pub struct ManagedBufRaw {
  /// Keeps the pool alive and frees the slot when the token is never restored.
  pub(super) guard: RentGuard,
}

// SAFETY: every access addresses the block the pool table owns for this exact
// rental, and that block address stays fixed until the rental drops.
unsafe impl IoBuf for UringManagedBuf {
  type Raw = ManagedBufRaw;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.guard.inner.rent_slice(self.guard.idx)
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let Self { guard } = self;
    let (ptr, len) = guard.inner.rent_addr_len(guard.idx);
    (ManagedBufRaw { guard }, ptr, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let ManagedBufRaw { guard } = raw;
    Self { guard }
  }
}

// SAFETY: any length up to the advertised capacity is representable, and the
// caller guarantees that the bytes below it are initialized.
unsafe impl SetLen for UringManagedBuf {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    self.guard.inner.rent_set_len(self.guard.idx, len);
  }
}

// SAFETY: `as_uninit` exposes the advertised capacity of the block this rental
// owns, and `into_raw_mut` moves the whole owner into the token.
unsafe impl IoBufMut for UringManagedBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let (ptr, len) = self.guard.inner.rent_uninit_addr_len(self.guard.idx);
    // SAFETY: the pool owns `len` writable bytes at `ptr` for this rental, and
    // the exclusive borrow of the handle keeps every other writer away.
    unsafe { from_raw_parts_mut(ptr, len) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.guard.inner.rent_cap(self.guard.idx)
  }

  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let Self { guard } = self;
    // The writable view is taken through the exclusive borrow of the rental,
    // so the returned address carries write provenance instead of being derived
    // from a read-only slice.
    let (ptr, cap) = guard.inner.rent_uninit_addr_len(guard.idx);
    (ManagedBufRaw { guard }, ptr.cast::<u8>(), cap)
  }
}
