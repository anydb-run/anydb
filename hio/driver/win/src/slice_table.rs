//! Inline-or-heap slice tables shared by the scatter/gather paths.

/// Entries kept on the stack while a vector is decomposed.
pub(crate) const INLINE_IOV_CNT: usize = 16;

/// Builds the slice table of a scatter/gather call.
///
/// The table stays on the stack for up to [`INLINE_IOV_CNT`] entries and spills
/// into `heap_li` above that.
#[inline]
pub(crate) fn iov_dst<'a, S: Copy>(
  seg_cnt: usize,
  stack: &'a mut [S; INLINE_IOV_CNT],
  heap_li: &'a mut Option<Vec<S>>,
) -> &'a mut [S] {
  if seg_cnt <= INLINE_IOV_CNT {
    &mut stack[..seg_cnt]
  } else {
    // The vector is built only when the vector really exceeds the inline
    // window, so the common scatter/gather call allocates nothing.
    let heap = heap_li.get_or_insert_with(|| vec![stack[0]; seg_cnt]);
    heap.resize(seg_cnt, stack[0]);
    &mut heap[..]
  }
}

#[cfg(feature = "net")]
use std::{cell::RefCell, ptr, rc::Rc};

#[cfg(feature = "net")]
use hio_trait::{IoSliceMutRaw, IoSliceRaw};
#[cfg(feature = "net")]
use windows_sys::Win32::Networking::WinSock::WSABUF;

#[cfg(feature = "net")]
use crate::op_pool::{OpCell, OpPool};

/// Entry the kernel ignores until a decomposition fills the table.
#[cfg(feature = "net")]
const WSABUF_EMPTY: WSABUF = WSABUF {
  len: 0,
  buf: ptr::null_mut(),
};

#[cfg(feature = "net")]
thread_local! {
  /// Reusable entry tables for a pending scatter/gather call.
  static SEG_TABLE_POOL: Rc<RefCell<OpPool<InlineSeg>>> =
    Rc::new(RefCell::new(OpPool::new()));
}

/// Inline entry table and the byte count of one scatter/gather call.
///
/// Winsock keeps reading the entries and writes the byte count until the
/// completion arrives, so both live in a pooled cell whose address never moves.
#[cfg(feature = "net")]
#[repr(C)]
pub(crate) struct InlineSeg {
  /// Entries the kernel reads.
  buf: [WSABUF; INLINE_IOV_CNT],
  /// Byte count the call reports.
  #[cfg(feature = "tcp")]
  got: u32,
}

/// Heap entry table and the byte count of one long scatter/gather call.
///
/// The box keeps the byte count at a fixed address while the table moves with
/// the operation, exactly like the inline variant.
#[cfg(feature = "net")]
pub(crate) struct HeapSeg {
  /// Entries the kernel reads.
  buf: Vec<WSABUF>,
  /// Byte count the call reports.
  #[cfg(feature = "tcp")]
  got: u32,
}

/// Kernel-visible entry table of one scatter/gather call.
///
/// Winsock keeps reading the entries until the completion arrives, so the table
/// must outlive the future. An inline window lives in a pooled cell whose
/// address never moves; a vector longer than that window keeps its own
/// allocation, which travels with the payload in the same way.
#[cfg(feature = "net")]
pub(crate) enum SegTable {
  /// Up to [`INLINE_IOV_CNT`] entries in a pooled cell.
  Inline(OpCell<InlineSeg>),
  /// Longer tables in an allocation owned by the operation.
  Heap(Box<HeapSeg>),
}

#[cfg(feature = "net")]
impl SegTable {
  /// Builds the entry table of `seg_li`.
  pub(crate) fn build<T>(seg_li: &[T], conv: fn(&T) -> WSABUF) -> Self {
    if seg_li.len() <= INLINE_IOV_CNT {
      let mut table = OpPool::lend(
        &SEG_TABLE_POOL,
        InlineSeg {
          buf: [WSABUF_EMPTY; INLINE_IOV_CNT],
          #[cfg(feature = "tcp")]
          got: 0,
        },
      );
      for (dst, seg) in table.get_mut().buf.iter_mut().zip(seg_li) {
        *dst = conv(seg);
      }
      Self::Inline(table)
    } else {
      Self::Heap(Box::new(HeapSeg {
        buf: seg_li.iter().map(conv).collect(),
        #[cfg(feature = "tcp")]
        got: 0,
      }))
    }
  }

  /// Entries the kernel reads.
  #[inline]
  pub(crate) fn as_ptr(&self) -> *const WSABUF {
    match self {
      // SAFETY: the pooled cell keeps its address while the table is alive, and
      // deriving the entries from that raw address borrows only `buf`; a shared
      // borrow of the whole cell would cover the byte count the kernel writes
      // until the completion arrives.
      Self::Inline(cell) => unsafe { (*cell.ptr()).buf.as_ptr() },
      Self::Heap(heap) => heap.buf.as_ptr(),
    }
  }
}

/// Scatter/gather byte-count accessors, used by the vector I/O paths.
#[cfg(feature = "tcp")]
impl SegTable {
  /// Address the kernel reports the byte count into.
  ///
  /// The address stays valid while the table moves with the operation, so a
  /// cancelled call keeps a writable target until its completion arrives.
  #[inline]
  pub(crate) fn got_ptr(&mut self) -> *mut u32 {
    match self {
      // SAFETY: the pooled cell keeps its address for as long as the table is
      // alive, so the field address never dangles.
      Self::Inline(cell) => unsafe { &raw mut (*cell.ptr()).got },
      // The box owns the table, so its address survives a move of the enum.
      Self::Heap(heap) => &raw mut heap.got,
    }
  }

  /// Byte count the kernel reported.
  #[inline]
  pub(crate) fn got(&self) -> u32 {
    match self {
      Self::Inline(cell) => cell.get().got,
      Self::Heap(heap) => heap.got,
    }
  }
}

/// Converts one readable segment into the layout `WSASend` expects.
#[cfg(feature = "net")]
#[inline]
pub(crate) fn send_seg(seg: &IoSliceRaw) -> WSABUF {
  WSABUF {
    len: seg.len.min(u32::MAX as usize) as u32,
    buf: seg.ptr.cast_mut(),
  }
}

/// Converts one writable segment into the layout `WSARecv` expects.
#[cfg(feature = "net")]
#[inline]
pub(crate) fn recv_seg(seg: &IoSliceMutRaw) -> WSABUF {
  WSABUF {
    len: seg.len.min(u32::MAX as usize) as u32,
    buf: seg.ptr,
  }
}
