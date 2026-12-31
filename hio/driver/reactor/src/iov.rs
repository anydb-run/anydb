//! Scatter/gather table shared by the readiness vector I/O paths.
//!
//! Every vector call parks its iovec table on the stack up to
//! [`INLINE_IOV_CNT`] entries and spills to the heap above that, so a common
//! small vector allocates nothing. Only the entries the decomposition fills are
//! initialized before the call, so a vector never pays for the untouched tail
//! of the inline table.

use std::{mem::MaybeUninit, ptr, slice};

use hio_trait::{IoSliceMutRaw, IoSliceRaw};

/// `iovec` entries kept on the stack for a scatter/gather call.
const INLINE_IOV_CNT: usize = 16;

/// One entry of an [`Iov`] table.
pub(crate) trait IovEntry: Copy {
  /// Slot contents a fresh table position starts as.
  const EMPTY: Self;
}

impl IovEntry for IoSliceRaw {
  const EMPTY: Self = IoSliceRaw::EMPTY;
}

impl IovEntry for IoSliceMutRaw {
  const EMPTY: Self = IoSliceMutRaw::EMPTY;
}

/// Table of `iovec` entries for one scatter/gather call.
///
/// The storage branch is shared by the read-only and writable tables; the
/// entry type only selects the layout of an entry. [`IovRaw`] and [`IovMut`]
/// name the two instantiations and add their own accessor.
pub(crate) struct Iov<T: IovEntry> {
  /// Inline entries used by a small vector.
  stack: [MaybeUninit<T>; INLINE_IOV_CNT],
  /// Heap entries used by a vector wider than the inline array.
  heap_li: Vec<T>,
  /// Whether `dst` selected the heap table for the active decomposition.
  on_heap: bool,
}

impl<T: IovEntry> Iov<T> {
  /// Empty table with the inline array ready and no heap allocation.
  pub(crate) fn new() -> Self {
    Self {
      stack: [const { MaybeUninit::uninit() }; INLINE_IOV_CNT],
      heap_li: Vec::new(),
      on_heap: false,
    }
  }

  /// Writable table sized for `seg_cnt` entries.
  pub(crate) fn dst(&mut self, seg_cnt: usize) -> &mut [T] {
    self.on_heap = seg_cnt > INLINE_IOV_CNT;
    if self.on_heap {
      self.heap_li.resize(seg_cnt, T::EMPTY);
      &mut self.heap_li[..]
    } else {
      let slots = &mut self.stack[..seg_cnt];
      for slot in slots.iter_mut() {
        slot.write(T::EMPTY);
      }
      // SAFETY: the loop above initialized exactly the returned prefix, and
      // `MaybeUninit<T>` has the layout of `T`.
      unsafe { &mut *(ptr::from_mut::<[MaybeUninit<T>]>(slots) as *mut [T]) }
    }
  }
}

/// Table of read-only slices offered to one send.
pub(crate) type IovRaw = Iov<IoSliceRaw>;

impl Iov<IoSliceRaw> {
  /// Entries the buffer decomposition filled.
  pub(crate) fn view(&self, written: usize) -> &[IoSliceRaw] {
    if self.on_heap {
      &self.heap_li[..written]
    } else {
      // SAFETY: `dst` initialized exactly the first `written` inline entries,
      // and `MaybeUninit<IoSliceRaw>` has the layout of `IoSliceRaw`.
      unsafe { slice::from_raw_parts(self.stack.as_ptr().cast::<IoSliceRaw>(), written) }
    }
  }
}

/// Table of writable slices offered to one receive.
pub(crate) type IovMut = Iov<IoSliceMutRaw>;

impl Iov<IoSliceMutRaw> {
  /// Base of the entries the buffer decomposition filled.
  ///
  /// The count itself is submitted separately, so only the storage branch
  /// chosen by [`Self::dst`] selects the pointer.
  pub(crate) fn ptr(&self) -> *const IoSliceMutRaw {
    if self.on_heap {
      self.heap_li.as_ptr()
    } else {
      self.stack.as_ptr().cast::<IoSliceMutRaw>()
    }
  }
}
