//! Managed-buffer backing stores: plain pool blocks, heap vectors and
//! provided-ring slots and views.

use super::*;

/// Backing storage of one managed buffer.
pub(crate) enum BufStore {
  /// Block borrowed directly from the shared pool or the heap.
  Plain(PlainBufStore),
  /// Block selected by the kernel from a provided buffer ring.
  #[cfg(feature = "tcp")]
  Pbuf(PbufSlot),
  /// Read-only window into a provided-ring block the kernel still owns.
  #[cfg(feature = "tcp")]
  PbufView(PbufViewSlot),
}

impl BufStore {
  /// Visible initialized bytes.
  #[inline]
  pub(crate) fn as_slice(&self) -> &[u8] {
    match self {
      Self::Plain(store) => store.as_slice(),
      #[cfg(feature = "tcp")]
      Self::Pbuf(slot) => slot.as_slice(),
      #[cfg(feature = "tcp")]
      Self::PbufView(view) => view.as_slice(),
    }
  }

  /// Writable view of `len` bytes starting at the storage base.
  ///
  /// # Safety
  ///
  /// Every byte in `0..self.as_slice().len()` must stay initialized until the
  /// next `set_len`.
  #[inline]
  pub(crate) unsafe fn as_uninit(&mut self, len: usize) -> &mut [MaybeUninit<u8>] {
    match self {
      Self::Plain(store) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { store.as_uninit(len) }
      }
      #[cfg(feature = "tcp")]
      Self::Pbuf(slot) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { slot.as_uninit(len) }
      }
      // A window is read-only, so it advertises no writable bytes.
      #[cfg(feature = "tcp")]
      Self::PbufView(_) => &mut [],
    }
  }

  /// Sets the visible length, which the caller guarantees is initialized.
  #[inline]
  pub(crate) unsafe fn set_len(&mut self, len: usize) {
    match self {
      Self::Plain(store) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { store.set_len(len) };
      }
      #[cfg(feature = "tcp")]
      Self::Pbuf(slot) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { slot.set_len(len) };
      }
      // A window advertises a zero capacity, so the caller's clamped length
      // is zero and the read-only bytes stay untouched.
      #[cfg(feature = "tcp")]
      Self::PbufView(_) => {}
    }
  }
}

/// Storage of a block that does not belong to a provided buffer ring.
pub(crate) enum PlainBufStore {
  /// Block borrowed from the shared pool.
  Pooled(PooledBuf),
  /// Heap vector used when the requested length exceeds the largest class.
  Heap(Vec<u8>),
}

impl PlainBufStore {
  /// Visible initialized bytes.
  #[inline]
  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Pooled(buf) => buf.as_slice(),
      Self::Heap(vec) => vec.as_slice(),
    }
  }

  /// Base address and byte capacity of the underlying storage without taking
  /// a unique mutable slice over bytes that live zero-copy views may still read.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn base_ptr_cap(&self) -> (*const u8, usize) {
    match self {
      Self::Pooled(buf) => (buf.as_ptr(), buf.cap()),
      Self::Heap(vec) => (vec.as_ptr(), vec.capacity()),
    }
  }

  /// Writable view of `len` bytes starting at the storage base.
  ///
  /// # Safety
  ///
  /// Every byte in `0..self.as_slice().len()` must stay initialized until the
  /// next `set_len`.
  #[inline]
  pub(crate) unsafe fn as_uninit(&mut self, len: usize) -> &mut [MaybeUninit<u8>] {
    match self {
      // SAFETY: forwarded from this method's contract.
      Self::Pooled(buf) => unsafe { &mut IoBufMut::as_uninit(buf)[..len] },
      Self::Heap(vec) => {
        let ptr = vec.as_mut_ptr().cast::<MaybeUninit<u8>>();
        let cap = vec.capacity();
        // SAFETY: `ptr` addresses `cap` writable bytes owned by the vector.
        let all = unsafe { from_raw_parts_mut(ptr, cap) };
        &mut all[..len]
      }
    }
  }

  /// Sets the visible length, which the caller guarantees is initialized.
  #[inline]
  pub(crate) unsafe fn set_len(&mut self, len: usize) {
    match self {
      Self::Pooled(buf) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { buf.set_len(len) };
      }
      Self::Heap(vec) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { vec.set_len(len) };
      }
    }
  }
}

/// Managed-buffer storage for a block taken from a provided buffer ring.
#[cfg(feature = "tcp")]
pub(crate) struct PbufSlot {
  /// Block owned while this buffer is alive.
  pub(super) inner: Option<PlainBufStore>,
  /// Identifier the kernel selected.
  pub(super) bid: u16,
  /// Ring the block returns to on drop.
  pub(super) ring: Rc<PbufRing>,
}

#[cfg(feature = "tcp")]
impl PbufSlot {
  /// Visible initialized bytes.
  #[inline]
  fn as_slice(&self) -> &[u8] {
    match self.inner.as_ref() {
      Some(store) => store.as_slice(),
      None => &[],
    }
  }

  /// Writable view of `len` bytes starting at the storage base.
  ///
  /// # Safety
  ///
  /// Every byte in `0..self.as_slice().len()` must stay initialized until the
  /// next `set_len`.
  #[inline]
  unsafe fn as_uninit(&mut self, len: usize) -> &mut [MaybeUninit<u8>] {
    match self.inner.as_mut() {
      // SAFETY: forwarded from this method's contract.
      Some(store) => unsafe { store.as_uninit(len) },
      None => &mut [],
    }
  }

  /// Sets the visible length, which the caller guarantees is initialized.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    if let Some(store) = self.inner.as_mut() {
      // SAFETY: forwarded from this method's contract.
      unsafe { store.set_len(len) };
    }
  }
}

#[cfg(feature = "tcp")]
impl Drop for PbufSlot {
  #[inline]
  fn drop(&mut self) {
    let Some(store) = self.inner.take() else {
      return;
    };
    self.ring.recycle_store(self.bid, store);
  }
}

/// Read-only window into a provided-ring block the kernel still owns.
///
/// Incremental rings hand small completions out without a copy: the window
/// reads the fresh range of a block that stays in the ring, and its drop only
/// tells the ring that one reader left. The bytes must be consumed before the
/// entry harvests the block's last completion, which is when the block may be
/// re-published to the kernel and its bytes overwritten.
#[cfg(feature = "tcp")]
pub(crate) struct PbufViewSlot {
  /// Ring whose mapping holds the viewed bytes.
  pub(super) ring: Rc<PbufRing>,
  /// Block the window reads.
  pub(super) bid: u16,
  /// First byte of the window.
  pub(super) ptr: *const u8,
  /// Bytes in the window.
  pub(super) len: usize,
}

#[cfg(feature = "tcp")]
impl PbufViewSlot {
  /// Viewed bytes.
  #[inline]
  fn as_slice(&self) -> &[u8] {
    // SAFETY: the ring keeps its mapping alive while this handle holds it, and
    // the block cannot be re-published while a view counter names it, so the
    // window stays stable until this slot drops.
    unsafe { from_raw_parts(self.ptr, self.len) }
  }
}

#[cfg(feature = "tcp")]
impl Drop for PbufViewSlot {
  #[inline]
  fn drop(&mut self) {
    self.ring.release_view(self.bid);
  }
}
