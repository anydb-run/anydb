//! Raw decomposition round trips for the buffer contracts.
//!
//! Miri with Tree Borrows and strict provenance runs this file, so every round
//! trip must hand the kernel a pointer with write and free provenance instead
//! of a retagged `Unique`.

pub(super) use std::{
  array::from_fn,
  cell::Cell,
  mem::{ManuallyDrop, MaybeUninit},
  net::{Ipv4Addr, SocketAddr, SocketAddrV4},
  panic::{AssertUnwindSafe, catch_unwind},
  ptr::{NonNull, copy_nonoverlapping, read, slice_from_raw_parts_mut},
  rc::Rc,
  slice::{from_raw_parts, from_raw_parts_mut},
};

pub(super) use hio_trait::{
  IoBuf, IoBufMut, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut, SetLen, UdpBatch, UdpBatchMut,
  UdpPktMeta, assert_size,
};

/// A 40-byte frame whose storage lives behind an owned raw pointer.
///
/// It mirrors `ikv_pool::OwnedFrame`: `type Raw = Self` keeps the whole handle
/// on the operation's stack frame instead of boxing the token, and the stored
/// `NonNull` keeps the data address stable across the move without any `Box`
/// reborrow that would disable the kernel's write permission.
pub(super) struct OwnedFrame {
  ptr: NonNull<u8>,
  len: usize,
}

/// Payload size of one frame.
pub(super) const FRAME_LEN: usize = 40;

impl OwnedFrame {
  fn new() -> Self {
    let boxed: Box<[u8; FRAME_LEN]> = Box::new([0; FRAME_LEN]);
    let head = Box::into_raw(boxed).cast::<u8>();
    // SAFETY: a boxed allocation is never null.
    let ptr = unsafe { NonNull::new_unchecked(head) };
    Self {
      ptr,
      len: FRAME_LEN,
    }
  }
}

impl Drop for OwnedFrame {
  fn drop(&mut self) {
    let wide = slice_from_raw_parts_mut(self.ptr.as_ptr(), FRAME_LEN);
    // SAFETY: the pointer came from `Box::into_raw` with the same layout and is
    // freed exactly once, when the last handle drops.
    drop(unsafe { Box::from_raw(wide) });
  }
}

// SAFETY: `into_raw` hands back the same handle as its token, and the stored
// raw pointer names the heap allocation that handle owns, so the address stays
// stable across the move.
unsafe impl IoBuf for OwnedFrame {
  type Raw = Self;

  fn as_init(&self) -> &[u8] {
    // SAFETY: the frame owns `FRAME_LEN` initialized bytes and `len` stays
    // within that bound.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len) }
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let len = self.len;
    let head = self.ptr.as_ptr().cast_const();
    (self, head, len)
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

// SAFETY: the length is checked against the fixed frame size, and the frame is
// zero filled when allocated.
unsafe impl SetLen for OwnedFrame {
  unsafe fn set_len(&mut self, len: usize) {
    assert!(len <= FRAME_LEN, "length exceeds the frame");
    self.len = len;
  }
}

// SAFETY: `into_raw_mut` keeps the same handle in `Raw` and exposes the whole
// zero-filled allocation for writes.
unsafe impl IoBufMut for OwnedFrame {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let head = self.ptr.as_ptr().cast::<MaybeUninit<u8>>();
    // SAFETY: the frame owns `FRAME_LEN` writable bytes.
    unsafe { from_raw_parts_mut(head, FRAME_LEN) }
  }

  fn buf_cap(&self) -> usize {
    FRAME_LEN
  }

  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let head = self.ptr.as_ptr();
    (self, head, FRAME_LEN)
  }
}

/// Byte size of one tracked element payload.
pub(super) const TRACK_LEN: usize = 8;

/// Tracked element whose token shares its layout.
///
/// `TrackRaw` names the same fields as `TrackBuf`, so `size_of` and `align_of`
/// match and a container can rewrite its element buffer in place.
pub(super) struct TrackBuf {
  ptr: NonNull<u8>,
  len: usize,
  made: Rc<Cell<usize>>,
  gone: Rc<Cell<usize>>,
  budget: Rc<Cell<usize>>,
}

/// Owner token of [`TrackBuf`], a different type with the same layout.
pub(super) struct TrackRaw {
  ptr: NonNull<u8>,
  len: usize,
  made: Rc<Cell<usize>>,
  gone: Rc<Cell<usize>>,
  budget: Rc<Cell<usize>>,
}

impl TrackBuf {
  fn new(made: &Rc<Cell<usize>>, gone: &Rc<Cell<usize>>, budget: &Rc<Cell<usize>>) -> Self {
    let boxed: Box<[u8; TRACK_LEN]> = Box::new([0; TRACK_LEN]);
    let head = Box::into_raw(boxed).cast::<u8>();
    // SAFETY: a boxed allocation is never null.
    let ptr = unsafe { NonNull::new_unchecked(head) };
    made.set(made.get() + 1);
    Self {
      ptr,
      len: TRACK_LEN,
      made: Rc::clone(made),
      gone: Rc::clone(gone),
      budget: Rc::clone(budget),
    }
  }

  /// Consumes one split permit, reporting whether the budget allowed it.
  fn permit(&self) -> bool {
    let left = self.budget.get();
    if left == 0 {
      return false;
    }
    self.budget.set(left - 1);
    true
  }

  /// Moves the handle and counters into a token without freeing the payload.
  fn into_token(self) -> (TrackRaw, *mut u8, usize) {
    let me = ManuallyDrop::new(self);
    let head = me.ptr.as_ptr();
    let len = me.len;
    let raw = TrackRaw {
      ptr: me.ptr,
      len,
      // SAFETY: `me` is never dropped, so reading each reference counted field
      // out of it transfers ownership exactly once and leaks no count.
      made: unsafe { read(&raw const me.made) },
      // SAFETY: same transfer as above.
      gone: unsafe { read(&raw const me.gone) },
      // SAFETY: same transfer as above.
      budget: unsafe { read(&raw const me.budget) },
    };
    (raw, head, len)
  }
}

impl Drop for TrackBuf {
  fn drop(&mut self) {
    let wide = slice_from_raw_parts_mut(self.ptr.as_ptr(), TRACK_LEN);
    // SAFETY: the pointer came from `Box::into_raw` with the same layout and is
    // freed exactly once, when the last handle drops.
    drop(unsafe { Box::from_raw(wide) });
    self.gone.set(self.gone.get() + 1);
  }
}

// SAFETY: `into_raw` moves the allocation handle into `TrackRaw`, and
// `from_raw` rebuilds the element from exactly that token.
unsafe impl IoBuf for TrackBuf {
  type Raw = TrackRaw;

  fn as_init(&self) -> &[u8] {
    // SAFETY: the element owns `TRACK_LEN` initialized bytes and `len` stays
    // within that bound.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len) }
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    assert!(self.permit(), "split budget exhausted");
    // The element still owns its allocation; `TrackRaw` takes it over.
    let (raw, head, len) = self.into_token();
    (raw, head.cast_const(), len)
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let TrackRaw {
      ptr,
      len,
      made,
      gone,
      budget,
    } = raw;
    Self {
      ptr,
      len,
      made,
      gone,
      budget,
    }
  }
}

// SAFETY: the length is checked against the fixed payload size, and the payload
// is zero filled when allocated.
unsafe impl SetLen for TrackBuf {
  unsafe fn set_len(&mut self, len: usize) {
    assert!(len <= TRACK_LEN, "length exceeds the payload");
    self.len = len;
  }
}

// SAFETY: `into_raw_mut` moves the allocation handle into `TrackRaw` and offers
// the whole payload for writes.
unsafe impl IoBufMut for TrackBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let head = self.ptr.as_ptr().cast::<MaybeUninit<u8>>();
    // SAFETY: the element owns `TRACK_LEN` writable bytes.
    unsafe { from_raw_parts_mut(head, TRACK_LEN) }
  }

  fn buf_cap(&self) -> usize {
    TRACK_LEN
  }

  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    assert!(self.permit(), "split budget exhausted");
    let (raw, head, _) = self.into_token();
    (raw, head, TRACK_LEN)
  }
}

/// Byte capacity of one wide element payload.
pub(super) const WIDE_CAP: usize = 16;

/// Tracked element whose token is narrower than the element.
///
/// `size_of::<WideBuf>()` (48) differs from `size_of::<WideRaw>()` (40), so a
/// container has to build a fresh token table instead of rewriting in place.
pub(super) struct WideBuf {
  ptr: NonNull<u8>,
  len: usize,
  cap: usize,
  made: Rc<Cell<usize>>,
  gone: Rc<Cell<usize>>,
  budget: Rc<Cell<usize>>,
}

/// Owner token of [`WideBuf`]; every wide buffer has the same capacity.
pub(super) struct WideRaw {
  ptr: NonNull<u8>,
  len: usize,
  made: Rc<Cell<usize>>,
  gone: Rc<Cell<usize>>,
  budget: Rc<Cell<usize>>,
}

impl WideBuf {
  fn new(
    len: usize,
    made: &Rc<Cell<usize>>,
    gone: &Rc<Cell<usize>>,
    budget: &Rc<Cell<usize>>,
  ) -> Self {
    let boxed: Box<[u8; WIDE_CAP]> = Box::new([0; WIDE_CAP]);
    let head = Box::into_raw(boxed).cast::<u8>();
    // SAFETY: a boxed allocation is never null.
    let ptr = unsafe { NonNull::new_unchecked(head) };
    made.set(made.get() + 1);
    Self {
      ptr,
      len,
      cap: WIDE_CAP,
      made: Rc::clone(made),
      gone: Rc::clone(gone),
      budget: Rc::clone(budget),
    }
  }

  /// Consumes one split permit, reporting whether the budget allowed it.
  fn permit(&self) -> bool {
    let left = self.budget.get();
    if left == 0 {
      return false;
    }
    self.budget.set(left - 1);
    true
  }

  /// Moves the handle and counters into a token without freeing the payload.
  fn into_token(self) -> (WideRaw, *mut u8, usize, usize) {
    let me = ManuallyDrop::new(self);
    let head = me.ptr.as_ptr();
    let len = me.len;
    let cap = me.cap;
    let raw = WideRaw {
      ptr: me.ptr,
      len,
      // SAFETY: `me` is never dropped, so reading each reference counted field
      // out of it transfers ownership exactly once and leaks no count.
      made: unsafe { read(&raw const me.made) },
      // SAFETY: same transfer as above.
      gone: unsafe { read(&raw const me.gone) },
      // SAFETY: same transfer as above.
      budget: unsafe { read(&raw const me.budget) },
    };
    (raw, head, len, cap)
  }
}

impl Drop for WideBuf {
  fn drop(&mut self) {
    let wide = slice_from_raw_parts_mut(self.ptr.as_ptr(), WIDE_CAP);
    // SAFETY: the pointer came from `Box::into_raw` with the same layout and is
    // freed exactly once, when the last handle drops.
    drop(unsafe { Box::from_raw(wide) });
    self.gone.set(self.gone.get() + 1);
  }
}

// SAFETY: `into_raw` moves the allocation handle into `WideRaw`, and `from_raw`
// rebuilds the element from exactly that token.
unsafe impl IoBuf for WideBuf {
  type Raw = WideRaw;

  fn as_init(&self) -> &[u8] {
    // SAFETY: the element owns `WIDE_CAP` initialized bytes and `len` stays
    // within that bound.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len) }
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    assert!(self.permit(), "split budget exhausted");
    let (raw, head, len, _) = self.into_token();
    (raw, head.cast_const(), len)
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let WideRaw {
      ptr,
      len,
      made,
      gone,
      budget,
    } = raw;
    Self {
      ptr,
      len,
      cap: WIDE_CAP,
      made,
      gone,
      budget,
    }
  }
}

// SAFETY: the length is checked against the fixed capacity, and the payload is
// zero filled when allocated.
unsafe impl SetLen for WideBuf {
  unsafe fn set_len(&mut self, len: usize) {
    assert!(len <= self.cap, "length exceeds the payload");
    self.len = len;
  }
}

// SAFETY: `into_raw_mut` moves the allocation handle into `WideRaw` and offers
// the whole capacity for writes.
unsafe impl IoBufMut for WideBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let head = self.ptr.as_ptr().cast::<MaybeUninit<u8>>();
    // SAFETY: the element owns `WIDE_CAP` writable bytes.
    unsafe { from_raw_parts_mut(head, self.cap) }
  }

  fn buf_cap(&self) -> usize {
    self.cap
  }

  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    assert!(self.permit(), "split budget exhausted");
    let (raw, head, _, cap) = self.into_token();
    (raw, head, cap)
  }
}

/// One created or destroyed element counter.
pub(super) type Counter = Rc<Cell<usize>>;

/// Fresh created and destroyed counters.
pub(super) fn count_new() -> (Counter, Counter) {
  (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)))
}

/// Asserts that every created tracked element was destroyed.
pub(super) fn assert_balanced(made: &Rc<Cell<usize>>, gone: &Rc<Cell<usize>>, n: usize) {
  assert_eq!(made.get(), n);
  assert_eq!(gone.get(), n);
}

/// Decomposes a read container and reports whether the split panicked.
pub(super) fn into_raw_panic<C: IoVecBuf>(container: C) -> bool {
  let mut dst_li = [IoSliceRaw::EMPTY; 3];
  catch_unwind(AssertUnwindSafe(|| {
    let _ = container.into_raw_vec(&mut dst_li);
  }))
  .is_err()
}

/// Decomposes a write container and reports whether the split panicked.
pub(super) fn into_raw_mut_panic<C: IoVecBufMut>(container: C) -> bool {
  let mut dst_li = [IoSliceMutRaw::EMPTY; 3];
  catch_unwind(AssertUnwindSafe(|| {
    let _ = container.into_raw_mut_vec(&mut dst_li);
  }))
  .is_err()
}

#[test]
fn vec_round_trip() {
  let data = b"hello raw".to_vec();
  let (raw, head, len) = data.into_raw();
  assert_eq!(len, 9);
  // SAFETY: `head` is valid for `len` readable bytes owned by `raw`.
  assert_eq!(unsafe { from_raw_parts(head, len) }, b"hello raw");
  // SAFETY: `raw` came from the matching `into_raw` call.
  let data = unsafe { Vec::<u8>::from_raw(raw) };
  assert_eq!(data, b"hello raw");
}

#[test]
fn vec_empty_round_trip() {
  let empty: Vec<u8> = Vec::new();
  let (raw, head, len) = empty.into_raw();
  assert_eq!(len, 0);
  // An empty vector keeps a dangling but non-null pointer.
  assert!(!head.is_null());
  // SAFETY: `raw` came from the matching `into_raw` call.
  let back = unsafe { Vec::<u8>::from_raw(raw) };
  assert!(back.is_empty());
}

#[test]
fn vec_mut_write_round_trip() {
  let mut buf = Vec::with_capacity(16);
  buf.extend_from_slice(b"abc");
  let cap = buf.capacity();
  let (raw, head, len) = buf.into_raw_mut();
  // A write buffer is offered its whole capacity, not only the initialized
  // prefix.
  assert_eq!(len, cap);
  assert!(cap >= 6);
  // SAFETY: `head` covers the whole capacity of the live allocation held by
  // `raw`, and the six bytes written stay within it.
  unsafe { copy_nonoverlapping(b"abcdef".as_ptr(), head, 6) };
  // SAFETY: `raw` came from the matching `into_raw_mut` call.
  let mut buf = unsafe { Vec::<u8>::from_raw(raw) };
  // SAFETY: bytes `3..6` were initialized above and fit the capacity.
  unsafe { buf.set_len(6) };
  assert_eq!(buf.as_slice(), b"abcdef");
}

#[test]
fn buf_view_match() {
  let mut buf = Vec::with_capacity(8);
  buf.extend_from_slice(b"ab");
  assert_eq!(buf.buf_len(), 2);
  assert_eq!(buf.buf_ptr(), buf.as_ptr());
  assert_eq!(buf.buf_mut_ptr(), buf.as_mut_ptr());
  assert_eq!(buf.buf_cap(), buf.capacity());
  // SAFETY: the view is only measured, never written.
  assert_eq!(unsafe { buf.as_uninit() }.len(), buf.capacity());
  assert!(!buf.is_empty());
  assert!(Vec::<u8>::new().is_empty());
}

#[test]
fn box_slice_round_trip() {
  let data: Box<[u8]> = b"boxed".to_vec().into_boxed_slice();
  let (raw, head, len) = data.into_raw();
  assert_eq!(len, 5);
  // SAFETY: `head` is valid for `len` readable bytes owned by `raw`.
  assert_eq!(unsafe { from_raw_parts(head, len) }, b"boxed");
  // SAFETY: `raw` came from the matching `into_raw` call.
  let data = unsafe { <Box<[u8]> as IoBuf>::from_raw(raw) };
  assert_eq!(&*data, b"boxed");
}

#[test]
fn box_slice_set_len_keeps_full_slice() {
  let mut data: Box<[u8]> = b"boxed".to_vec().into_boxed_slice();
  // SAFETY: `3 <= 5`, and the boxed slice is fully initialized.
  unsafe { data.set_len(3) };
  assert_eq!(data.buf_len(), 5);
  assert_eq!(data.buf_cap(), 5);
}

#[test]
fn box_array_zero_round_trip() {
  let zero: Box<[u8; 0]> = Box::new([]);
  let (raw, head, len) = zero.into_raw();
  assert_eq!(len, 0);
  assert!(!head.is_null());
  // SAFETY: `raw` came from the matching `into_raw` call.
  let zero = unsafe { <Box<[u8; 0]> as IoBuf>::from_raw(raw) };
  assert!(zero.as_slice().is_empty());
}

#[test]
fn box_array_round_trip() {
  let data: Box<[u8; 32]> = Box::new([0; 32]);
  let (raw, head, len) = data.into_raw_mut();
  assert_eq!(len, 32);
  // SAFETY: `head` covers all 32 writable bytes of the live allocation.
  unsafe { head.write_bytes(0x5a, 32) };
  // SAFETY: `raw` came from the matching `into_raw_mut` call.
  let mut data = unsafe { <Box<[u8; 32]> as IoBuf>::from_raw(raw) };
  // SAFETY: the whole array is within the capacity and was just written.
  unsafe { data.set_len(32) };
  assert_eq!(data.as_init(), [0x5a; 32]);
}

#[test]
fn string_round_trip() {
  let text = String::from("utf8 text");
  let expected = text.len();
  let (raw, head, len) = text.into_raw();
  assert_eq!(len, expected);
  // SAFETY: `head` is valid for `len` readable bytes owned by `raw`.
  assert_eq!(unsafe { from_raw_parts(head, len) }, b"utf8 text");
  // SAFETY: `raw` came from the matching `into_raw` call on a `String`.
  let text = unsafe { String::from_raw(raw) };
  assert_eq!(text, "utf8 text");
}

#[test]
fn static_slice_round_trip() {
  const BYTE: &[u8] = b"static bytes";
  let (raw, head, len) = BYTE.into_raw();
  assert_eq!(len, BYTE.len());
  // SAFETY: a `'static` slice stays valid for the whole program.
  assert_eq!(unsafe { from_raw_parts(head, len) }, BYTE);
  // SAFETY: `raw` is the same borrow that was decomposed.
  let back = unsafe { <&'static [u8]>::from_raw(raw) };
  assert_eq!(back, BYTE);
}

#[test]
fn static_str_round_trip() {
  const TEXT: &str = "static text";
  let expected = TEXT.as_bytes();
  let (raw, head, len) = TEXT.into_raw();
  assert_eq!(len, expected.len());
  // SAFETY: a `'static` string stays valid for the whole program.
  assert_eq!(unsafe { from_raw_parts(head, len) }, expected);
  // SAFETY: `raw` is the same borrow that was decomposed.
  let back = unsafe { <&'static str>::from_raw(raw) };
  assert_eq!(back, TEXT);
}

#[test]
fn empty_boundary_round_trip() {
  let text = String::new();
  let (raw, head, len) = text.into_raw();
  assert_eq!(len, 0);
  // An empty string keeps a dangling but non-null pointer.
  assert!(!head.is_null());
  // SAFETY: `raw` came from the matching `into_raw` call on a `String`.
  let text = unsafe { String::from_raw(raw) };
  assert!(text.is_empty());

  const EMPTY_BYTE: &[u8] = b"";
  let (raw, head, len) = EMPTY_BYTE.into_raw();
  assert_eq!(len, 0);
  // An empty slice still exposes a dangling but readable address.
  assert!(!head.is_null());
  // SAFETY: `raw` is the same borrow that was decomposed.
  let back = unsafe { <&'static [u8]>::from_raw(raw) };
  assert!(back.is_empty());

  const EMPTY_TEXT: &str = "";
  let (raw, _head, len) = EMPTY_TEXT.into_raw();
  assert_eq!(len, 0);
  // SAFETY: `raw` is the same borrow that was decomposed.
  let back = unsafe { <&'static str>::from_raw(raw) };
  assert!(back.is_empty());
}

#[test]
fn owned_frame_round_trip() {
  let frame = OwnedFrame::new();
  let (raw, head, len) = frame.into_raw_mut();
  assert_eq!(len, FRAME_LEN);
  // SAFETY: `head` covers the whole frame allocation owned by `raw`.
  unsafe { copy_nonoverlapping(b"frame".as_ptr(), head, 5) };
  // SAFETY: `raw` is the handle that `into_raw_mut` returned.
  let mut frame = unsafe { OwnedFrame::from_raw(raw) };
  // SAFETY: the first five bytes were initialized above and fit the frame.
  unsafe { frame.set_len(5) };
  assert_eq!(frame.as_init(), b"frame");
  // SAFETY: `3 <= FRAME_LEN`, and the bytes below it are initialized.
  unsafe { frame.set_len(3) };
  assert_eq!(frame.as_init(), b"fra");
}

#[test]
fn array_vec_decompose() {
  let buf_li = [b"one".to_vec(), b"two!".to_vec(), Vec::new()];
  assert_eq!(IoVecBuf::vec_len(&buf_li), 3);
  assert_eq!(buf_li.total_len(), 7);
  let mut dst_li = [IoSliceRaw::EMPTY; 3];
  let (raw, wrote) = buf_li.into_raw_vec(&mut dst_li);
  assert_eq!(wrote, 3);
  assert_eq!(dst_li[0].len, 3);
  assert_eq!(dst_li[1].len, 4);
  assert_eq!(dst_li[2].len, 0);
  // SAFETY: every entry stays valid while `raw` owns the element allocations.
  let first = unsafe { from_raw_parts(dst_li[0].ptr, dst_li[0].len) };
  assert_eq!(first, b"one");
  // SAFETY: the second entry stays valid for the same reason.
  let second = unsafe { from_raw_parts(dst_li[1].ptr, dst_li[1].len) };
  assert_eq!(second, b"two!");
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <[Vec<u8>; 3] as IoVecBuf>::from_raw(raw) };
  assert_eq!(buf_li[0], b"one");
  assert_eq!(buf_li[1], b"two!");
  assert!(buf_li[2].is_empty());
}

#[test]
fn array_vec_truncated_dst() {
  let buf_li = [b"a".to_vec(), b"bb".to_vec()];
  let mut dst_li = [IoSliceRaw::EMPTY];
  let (raw, wrote) = buf_li.into_raw_vec(&mut dst_li);
  // Only one entry fits, but the whole vector is still decomposed.
  assert_eq!(wrote, 1);
  assert_eq!(dst_li[0].len, 1);
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <[Vec<u8>; 2] as IoVecBuf>::from_raw(raw) };
  assert_eq!(buf_li[1], b"bb");
}

#[test]
fn vec_vec_decompose() {
  let buf_li = vec![b"alpha".to_vec(), b"beta".to_vec()];
  let mut dst_li = [IoSliceRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: the entry stays valid while `raw` owns the element allocations.
  let second = unsafe { from_raw_parts(dst_li[1].ptr, dst_li[1].len) };
  assert_eq!(second, b"beta");
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <Vec<Vec<u8>> as IoVecBuf>::from_raw(raw) };
  assert_eq!(buf_li[0], b"alpha");
  assert_eq!(buf_li[1], b"beta");
}

#[test]
fn vec_vec_empty_dst() {
  let buf_li = vec![b"x".to_vec()];
  let (raw, wrote) = buf_li.into_raw_vec(&mut []);
  assert_eq!(wrote, 0);
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <Vec<Vec<u8>> as IoVecBuf>::from_raw(raw) };
  assert_eq!(buf_li[0], b"x");
}

#[test]
fn box_slice_of_box_decompose() {
  let buf_li: Box<[Box<[u8]>]> = vec![
    b"box0".to_vec().into_boxed_slice(),
    b"box1!".to_vec().into_boxed_slice(),
  ]
  .into_boxed_slice();
  let mut dst_li = [IoSliceRaw::EMPTY; 2];
  let (raw, wrote) = buf_li.into_raw_vec(&mut dst_li);
  assert_eq!(wrote, 2);
  // SAFETY: every entry stays valid while `raw` owns the element allocations.
  let first = unsafe { from_raw_parts(dst_li[0].ptr, dst_li[0].len) };
  assert_eq!(first, b"box0");
  // SAFETY: `raw` came from the matching `into_raw_vec` call.
  let buf_li = unsafe { <Box<[Box<[u8]>]> as IoVecBuf>::from_raw(raw) };
  assert_eq!(&*buf_li[0], b"box0");
  assert_eq!(&*buf_li[1], b"box1!");
}

mod part2;
