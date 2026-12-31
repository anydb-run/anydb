//! Behavior of the aligned buffer, the compact slice and the paired vector
//! under Tree Borrows and strict provenance.

use std::{
  cell::Cell,
  panic::{AssertUnwindSafe, catch_unwind},
  rc::Rc,
  slice::from_raw_parts,
};

use hio_buf::{
  ALIGN_4K, ALIGN_16K, AlignedBuf, BufError, IoBufExt, IoBufMutExt, IoPair, Slice, block_io_align,
  io_align,
};
use hio_trait::{IoBuf, IoBufMut, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut, SetLen};

#[test]
fn aligned_empty_and_capped() {
  let empty = AlignedBuf::with_cap(0);
  assert_eq!(empty.cap(), 0);
  assert_eq!(empty.len(), 0);
  assert!(empty.is_empty());
  assert_eq!(empty.as_ptr() as usize % ALIGN_4K, 0);
  assert!(empty.as_slice().is_empty());

  let buf = AlignedBuf::with_cap(ALIGN_4K * 2 + 17);
  assert_eq!(buf.cap(), ALIGN_4K * 2 + 17);
  assert_eq!(buf.len(), 0);
  assert!(buf.is_empty());
  assert_eq!(buf.as_ptr() as usize % ALIGN_4K, 0);

  // A mid-size allocation keeps the direct-I/O floor and its exact capacity.
  let even = AlignedBuf::with_cap(8192);
  assert_eq!(even.as_ptr() as usize % ALIGN_4K, 0);
  assert_eq!(even.cap(), 8192);
  assert!(even.is_empty());
}

#[test]
fn aligned_layout_overflow() {
  let err = AlignedBuf::try_with_cap(usize::MAX).unwrap_err();
  assert!(matches!(err, BufError::CapOverflow { cap } if cap == usize::MAX));
}

#[test]
fn aligned_zeroed_clear_truncate() {
  let mut buf = AlignedBuf::with_zeroed(64);
  assert_eq!(buf.len(), 64);
  assert_eq!(buf.as_slice(), &[0u8; 64][..]);
  buf.as_mut_slice()[3] = 9;
  assert_eq!(buf.as_slice()[3], 9);
  buf.truncate(3);
  assert_eq!(buf.len(), 3);
  buf.clear();
  assert!(buf.is_empty());
  assert!(buf.as_slice().is_empty());
}

#[test]
fn aligned_from_slice_and_deref() {
  let buf = AlignedBuf::from_slice(b"aligned bytes");
  assert_eq!(buf.len(), 13);
  assert_eq!(buf.cap(), 13);
  assert_eq!(buf.as_slice(), b"aligned bytes");
  assert_eq!(&*buf, b"aligned bytes");
  assert_eq!(buf.as_ref(), b"aligned bytes");
  assert_eq!(buf.as_ptr() as usize % ALIGN_4K, 0);
  assert!(AlignedBuf::from_slice(b"").is_empty());
}

#[test]
fn aligned_io_roundtrip() {
  let buf = AlignedBuf::from_slice(b"roundtrip");
  let (raw, head, len) = buf.into_raw();
  assert_eq!(len, 9);
  // SAFETY: the token owns the allocation and `head` is valid for `len` bytes.
  assert_eq!(unsafe { from_raw_parts(head, len) }, b"roundtrip");
  // SAFETY: `raw` came from the single `into_raw` call above.
  let buf = unsafe { AlignedBuf::from_raw(raw) };
  assert_eq!(buf.as_slice(), b"roundtrip");
  assert_eq!(buf.cap(), 9);
}

#[test]
fn aligned_into_raw_mut_writes_capacity() {
  let mut buf = AlignedBuf::with_cap(64);
  assert_eq!(IoBufMut::buf_cap(&buf), 64);
  // SAFETY: the view is only measured, never written.
  assert_eq!(unsafe { buf.as_uninit() }.len(), 64);
  let (raw, head, cap) = buf.into_raw_mut();
  assert_eq!(cap, 64);
  // SAFETY: the token keeps the allocation alive and `head` covers `cap`
  // writable bytes.
  unsafe { head.write_bytes(b'z', 24) };
  // SAFETY: `raw` came from the single `into_raw_mut` call above.
  let mut buf = unsafe { AlignedBuf::from_raw(raw) };
  // SAFETY: bytes `0..24` were just initialized.
  unsafe { buf.set_len(24) };
  assert_eq!(buf.as_slice(), &[b'z'; 24][..]);
  assert_eq!(buf.cap(), 64);
}

#[test]
fn slice_over_std_container() {
  let slice = Slice::new(vec![0u8, 1, 2, 3, 4, 5], 1, 5).unwrap();
  assert_eq!(slice.start(), 1);
  assert_eq!(slice.end(), 5);
  assert_eq!(slice.range(), 1..5);
  assert_eq!(slice.as_init(), &[1, 2, 3, 4]);
  assert_eq!(slice.into_inner(), vec![0, 1, 2, 3, 4, 5]);
}

#[test]
fn slice_over_boxed_string_and_static() {
  let boxed: Box<[u8]> = vec![0u8, 1, 2, 3, 4].into_boxed_slice();
  let slice = Slice::new(boxed, 1, 4).unwrap();
  assert_eq!(slice.as_init(), &[1, 2, 3]);

  let aligned = AlignedBuf::from_slice(b"0123456789");
  let slice = Slice::new(aligned, 3, 7).unwrap();
  assert_eq!(slice.as_init(), b"3456");
  assert_eq!(slice.into_inner().as_slice(), b"0123456789");

  let slice = Slice::new(String::from("hello slice"), 6, 11).unwrap();
  assert_eq!(slice.as_init(), b"slice");

  let stat: &'static [u8] = b"abcdef";
  let slice = Slice::new(stat, 1, 4).unwrap();
  assert_eq!(slice.as_init(), b"bcd");
  assert_eq!(slice.into_inner(), b"abcdef");
}

#[test]
fn slice_io_roundtrip() {
  let slice = Slice::new(vec![7u8; 8], 2, 6).unwrap();
  let (raw, head, len) = slice.into_raw();
  assert_eq!(len, 4);
  // SAFETY: the token owns the vector and `head` points at the visible start,
  // which is valid for `len` bytes.
  assert_eq!(unsafe { from_raw_parts(head, len) }, &[7; 4]);
  // SAFETY: `raw` came from the single `into_raw` call above.
  let slice = unsafe { Slice::<Vec<u8>>::from_raw(raw) };
  assert_eq!(slice.start(), 2);
  assert_eq!(slice.end(), 6);
  assert_eq!(slice.as_init(), &[7; 4]);
  assert_eq!(slice.into_inner().len(), 8);
}

#[test]
fn slice_nested_flatten() {
  // A nested view built on top of a slice keeps its offsets relative to that
  // slice until it is flattened.
  let parent = Slice::new(vec![9u8; 6], 1, 5).unwrap();
  let nested = Slice::new(parent, 1, 3).unwrap();
  assert_eq!(nested.as_init(), &[9, 9]);
  let flat = nested.flatten();
  assert_eq!((flat.start(), flat.end()), (2, 4));
  assert_eq!(flat.as_init(), &[9, 9]);

  // The extension trait builds a nested view too, and `flatten` collapses it.
  let outer = Slice::new(vec![4u8; 6], 0, 6).unwrap();
  let inner = outer.try_slice(2..5).unwrap();
  assert_eq!(inner.as_init(), &[4, 4, 4]);
  let flat = inner.flatten();
  assert_eq!((flat.start(), flat.end()), (2, 5));
  assert_eq!(flat.into_inner().len(), 6);
}

#[test]
fn slice_mut_cursor_advance() {
  let mut slice = Slice::new_mut(vec![7u8; 8], 2, 8).unwrap();
  assert_eq!(slice.start(), 2);
  assert_eq!(slice.end(), 8);
  assert_eq!(IoBufMut::buf_cap(&slice), 6);
  // SAFETY: the view is only measured, never written.
  assert_eq!(unsafe { slice.as_uninit() }.len(), 6);
  assert_eq!(slice.as_init(), &[7; 6]);

  let (raw, head, cap) = slice.into_raw_mut();
  assert_eq!(cap, 6);
  // SAFETY: the token keeps the vector alive and `head` covers `cap` writable
  // bytes starting at the visible start.
  unsafe { head.write_bytes(9, 6) };
  // SAFETY: `raw` came from the single `into_raw_mut` call above.
  let mut slice = unsafe { Slice::<Vec<u8>>::from_raw(raw) };
  // SAFETY: the first four bytes of the view were just initialized.
  unsafe { slice.set_len(4) };
  assert_eq!(slice.as_init(), &[9, 9, 9, 9]);
  let data = slice.into_inner();
  assert_eq!(data.len(), 6);
  assert_eq!(&data[..2], &[7, 7]);
}

#[test]
fn slice_mut_extension_chain() {
  let slice = Slice::new_mut(vec![0u8; 8], 1, 8).unwrap();
  let sub = slice.try_slice_mut(2..6).unwrap();
  assert_eq!((sub.start(), sub.end()), (2, 6));
  assert_eq!(IoBufMut::buf_cap(&sub), 4);
  let flat = sub.flatten();
  assert_eq!((flat.start(), flat.end()), (3, 7));
  assert_eq!(IoBufMut::buf_cap(&flat), 4);
  assert_eq!(flat.into_inner().len(), 8);
}

#[test]
fn rejected_view_returns_the_original_allocation() {
  let mut buf = Vec::with_capacity(16);
  buf.extend_from_slice(b"abc");
  let ptr = buf.as_ptr();
  let cap = buf.capacity();

  // A read cannot expose the tail, and a write cannot skip a gap.
  let (err, buf) = Slice::new_keep(buf, 0, 4).unwrap_err();
  assert!(matches!(err, BufError::SliceOutOfBound { limit: 3, .. }));
  let (err, buf) = Slice::new_mut_keep(buf, 4, cap).unwrap_err();
  assert!(matches!(err, BufError::SliceOutOfBound { limit: 3, .. }));
  assert_eq!(buf.as_ptr(), ptr);
  assert_eq!(buf, b"abc");

  let tail = Slice::new_mut_keep(buf, 3, cap).unwrap();
  assert_eq!(tail.buf_cap(), cap - 3);
  let prefix = Slice::new_keep(tail.into_inner(), 1, 3).unwrap();
  assert_eq!(prefix.as_init(), b"bc");
}

#[test]
fn slice_reject_span() {
  assert_eq!(
    Slice::new(vec![0u8; 4], 0, 5).unwrap_err(),
    BufError::SliceOutOfBound {
      start: 0,
      end: 5,
      limit: 4,
    }
  );
  assert_eq!(
    Slice::new(vec![0u8; 4], 3, 2).unwrap_err(),
    BufError::SliceOutOfBound {
      start: 3,
      end: 2,
      limit: 4,
    }
  );
  let over = u32::MAX as usize + 1;
  assert_eq!(
    Slice::new(vec![0u8; 4], 0, over).unwrap_err(),
    BufError::CapOverflow { cap: over }
  );

  // A mutable view may only start inside the initialized prefix.
  let buf = AlignedBuf::with_cap(16);
  assert!(matches!(
    Slice::new_mut(buf, 1, 2).unwrap_err(),
    BufError::SliceOutOfBound { .. }
  ));

  // But its end may reach into the writable tail.
  let buf = AlignedBuf::with_cap(16);
  let slice = Slice::new_mut(buf, 0, 16).unwrap();
  assert_eq!(IoBufMut::buf_cap(&slice), 16);

  // Re-slicing through the extension trait rejects an out-of-bound range.
  let err = Slice::new(vec![0u8; 4], 0, 2)
    .unwrap()
    .try_slice(1..3)
    .unwrap_err();
  assert!(matches!(err, BufError::SliceOutOfBound { .. }));
}

#[test]
fn pair_vec_read() {
  let pair = IoPair::new(vec![1u8, 2, 3], &b"xy"[..]);
  assert_eq!(IoVecBuf::vec_len(&pair), 2);
  assert_eq!(pair.total_len(), 5);

  let mut dst_li = [IoSliceRaw::EMPTY; 2];
  let (raw, written) = pair.into_raw_vec(&mut dst_li);
  assert_eq!(written, 2);
  // SAFETY: both entries point into allocations the tokens still own.
  let first = unsafe { from_raw_parts(dst_li[0].ptr, dst_li[0].len) };
  // SAFETY: same invariant for the second entry.
  let second = unsafe { from_raw_parts(dst_li[1].ptr, dst_li[1].len) };
  assert_eq!(first, &[1, 2, 3]);
  assert_eq!(second, b"xy");

  // SAFETY: `raw` came from the single `into_raw_vec` call above.
  let pair = unsafe { IoPair::<Vec<u8>, &'static [u8]>::from_raw(raw) };
  let (first, second) = pair.into_inner();
  assert_eq!(first, vec![1, 2, 3]);
  assert_eq!(second, b"xy");
}

#[test]
fn pair_vec_write() {
  let pair = IoPair::new(vec![0u8; 4], vec![1u8; 3]);
  assert_eq!(IoVecBufMut::total_cap(&pair), 7);

  let mut dst_li = [IoSliceMutRaw::EMPTY; 2];
  let (raw, written) = pair.into_raw_mut_vec(&mut dst_li);
  assert_eq!(written, 2);
  assert_eq!(dst_li[0].len, 4);
  assert_eq!(dst_li[1].len, 3);
  // SAFETY: the tokens keep both allocations alive and the first entry covers
  // its whole capacity.
  unsafe { dst_li[0].ptr.write_bytes(b'a', 4) };

  // SAFETY: `raw` came from the single `into_raw_mut_vec` call above.
  let mut pair = unsafe { <IoPair<Vec<u8>, Vec<u8>> as IoVecBufMut>::from_raw(raw) };
  // SAFETY: the first four bytes were just written and the second vector keeps
  // its three initialized bytes.
  unsafe { IoVecBufMut::set_vec_len(&mut pair, 6) };
  assert_eq!(IoVecBuf::vec_len(&pair), 2);
  assert_eq!(pair.0, vec![b'a'; 4]);
  assert_eq!(pair.1, vec![1u8; 2]);
}

#[test]
fn pair_set_len_stays_in_first() {
  let mut pair = IoPair::new(vec![0u8; 4], vec![1u8; 4]);
  // SAFETY: both vectors keep every byte initialized and only shrink.
  unsafe { IoVecBufMut::set_vec_len(&mut pair, 3) };
  assert_eq!(pair.0.len(), 3);
  assert_eq!(pair.1.len(), 0);
}

#[test]
fn pair_truncated_dst() {
  let pair = IoPair::new(vec![1u8; 2], vec![2u8; 2]);
  let (raw, written) = pair.into_raw_vec(&mut []);
  assert_eq!(written, 0);
  // SAFETY: `raw` came from the single `into_raw_vec` call above.
  let pair = unsafe { <IoPair<Vec<u8>, Vec<u8>> as IoVecBuf>::from_raw(raw) };
  assert_eq!(pair.0, vec![1u8; 2]);
  assert_eq!(pair.1, vec![2u8; 2]);

  let pair = IoPair::new(vec![1u8; 2], vec![2u8; 2]);
  let mut wide = [IoSliceRaw::EMPTY; 3];
  let (raw, written) = pair.into_raw_vec(&mut wide);
  assert_eq!(written, 2);
  assert!(wide[2].ptr.is_null());
  assert_eq!(wide[2].len, 0);
  // SAFETY: `raw` came from the single `into_raw_vec` call above.
  let pair = unsafe { <IoPair<Vec<u8>, Vec<u8>> as IoVecBuf>::from_raw(raw) };
  assert_eq!(pair.0, vec![1u8; 2]);

  let pair = IoPair::new(vec![1u8; 2], vec![2u8; 2]);
  let mut one = [IoSliceRaw::EMPTY; 1];
  let (raw, written) = pair.into_raw_vec(&mut one);
  assert_eq!(written, 1);
  assert_eq!(one[0].len, 2);
  // SAFETY: the token keeps the first allocation alive and the entry covers it.
  assert_eq!(unsafe { from_raw_parts(one[0].ptr, one[0].len) }, &[1, 1]);
  // SAFETY: `raw` came from the single `into_raw_vec` call above.
  let pair = unsafe { <IoPair<Vec<u8>, Vec<u8>> as IoVecBuf>::from_raw(raw) };
  assert_eq!(pair.1, vec![2u8; 2]);

  let pair = IoPair::new(vec![3u8; 2], vec![4u8; 2]);
  let mut none = [IoSliceMutRaw::EMPTY; 0];
  let (raw, written) = pair.into_raw_mut_vec(&mut none);
  assert_eq!(written, 0);
  // SAFETY: `raw` came from the single `into_raw_mut_vec` call above.
  let pair = unsafe { <IoPair<Vec<u8>, Vec<u8>> as IoVecBufMut>::from_raw(raw) };
  assert_eq!(pair.0, vec![3u8; 2]);
}

#[test]
fn pair_const_new_and_eq() {
  const PAIR: IoPair<u8, u8> = IoPair::new(1, 2);
  assert_eq!(PAIR.into_inner(), (1, 2));
  assert_eq!(PAIR, IoPair(1, 2));
}

/// Owner token that counts its own drops.
struct TrackRaw {
  drop_cnt: Rc<Cell<usize>>,
  data: Vec<u8>,
}

impl Drop for TrackRaw {
  fn drop(&mut self) {
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

/// First pair element whose token owns the tracked allocation.
struct TrackBuf {
  raw: TrackRaw,
}

// SAFETY: the token owns the allocation its address points at, so the address
// stays valid until `from_raw` rebuilds the buffer.
unsafe impl IoBuf for TrackBuf {
  type Raw = TrackRaw;

  fn as_init(&self) -> &[u8] {
    &self.raw.data
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let head = self.raw.data.as_ptr();
    let len = self.raw.data.len();
    (self.raw, head, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    Self { raw }
  }
}

/// Second pair element whose split always panics.
struct PanicBuf;

// SAFETY: `into_raw` panics before yielding any pointer or token.
unsafe impl IoBuf for PanicBuf {
  type Raw = ();

  fn as_init(&self) -> &[u8] {
    &[]
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    panic!("second split panics");
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  unsafe fn from_raw(_raw: Self::Raw) -> Self {
    Self
  }
}

#[test]
fn pair_guard_unwind_no_double_free() {
  let drop_cnt = Rc::new(Cell::new(0));
  let first = TrackBuf {
    raw: TrackRaw {
      drop_cnt: Rc::clone(&drop_cnt),
      data: vec![1, 2, 3],
    },
  };
  let pair = IoPair::new(first, PanicBuf);
  let mut dst_li = [IoSliceRaw::EMPTY; 2];
  let caught = catch_unwind(AssertUnwindSafe(|| {
    let _ = pair.into_raw_vec(&mut dst_li);
  }));
  assert!(caught.is_err());
  assert_eq!(drop_cnt.get(), 1);
}

#[test]
fn aligned_custom_16k_and_invalid_align() {
  let target_align = block_io_align().max(ALIGN_16K);
  let empty = AlignedBuf::try_with_cap_align(0, target_align).unwrap();
  assert_eq!(empty.align(), target_align);
  assert_eq!(empty.as_ptr().addr() % target_align, 0);

  let buf = AlignedBuf::with_cap_align(32 * 1024, target_align);
  assert_eq!(buf.align(), target_align);
  assert_eq!(buf.as_ptr().addr() % target_align, 0);

  let zeroed = AlignedBuf::with_zeroed_align(target_align, target_align);
  assert_eq!(zeroed.align(), target_align);
  assert_eq!(zeroed.len(), target_align);
  assert_eq!(zeroed.as_ptr().addr() % target_align, 0);

  let from = AlignedBuf::from_slice_align(b"custom-align", target_align);
  assert_eq!(from.align(), target_align);
  assert_eq!(from.as_slice(), b"custom-align");
  assert_eq!(from.as_ptr().addr() % target_align, 0);
  let (raw, ..) = from.into_raw();
  // SAFETY: `raw` came from `into_raw` above.
  let restored = unsafe { AlignedBuf::from_raw(raw) };
  assert_eq!(restored.align(), target_align);
  assert_eq!(restored.as_slice(), b"custom-align");

  assert!(matches!(
    AlignedBuf::try_with_cap_align(4096, 0),
    Err(BufError::InvalidAlign { align: 0, .. })
  ));
  assert!(matches!(
    AlignedBuf::try_with_cap_align(4096, 6000),
    Err(BufError::InvalidAlign { align: 6000, .. })
  ));
  if io_align() > 512 {
    assert!(matches!(
      AlignedBuf::try_with_cap_align(4096, 512),
      Err(BufError::InvalidAlign { align: 512, .. })
    ));
  }
}
