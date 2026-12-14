//! Per-evaluation bump arena for values that outlive one operator.
//!
//! Arithmetic, comparisons and index predicates never touch this arena. Only
//! variable-length results (text, `numeric`, JSON) allocate. Bytes are copied
//! into reusable chunk buffers, while already-owned strings, vectors and byte
//! buffers are adopted without a second copy. References stay valid until
//! [`Scratch`] is reset or dropped: chunks are fixed-size `Box<[MaybeUninit]>`
//! allocations that are never reallocated or resized, so `reset` only rewinds
//! the cursors.
//!
//! Every chunk owns its allocation as a raw `NonNull<MaybeUninit<T>>`; data is
//! written and read through that pointer only. A chunk is never handed out as a
//! mutable slice, so a borrow previously returned for one region stays valid
//! while later allocations append to other regions of the same chunk.

use core::{
  cell::RefCell,
  mem::MaybeUninit,
  ptr::{self, NonNull},
  slice, str,
};

use anydb_base::{JsonbDoc, JsonbRef, SqlDecimal};

use crate::error::{Error, Result};

/// Bytes reserved by one fresh byte chunk.
const BYTE_CHUNK: usize = 4096;

/// One fixed-size bump chunk.
///
/// The backing allocation never moves or reallocates, so a pointer into a used
/// region stays valid for the lifetime of the chunk.
struct Chunk<T> {
  ptr: NonNull<MaybeUninit<T>>,
  cap: usize,
  used: usize,
}

impl<T> Chunk<T> {
  /// Allocates one chunk with room for `cap` items.
  fn new(cap: usize) -> Self {
    let boxed: Box<[MaybeUninit<T>]> = (0..cap).map(|_| MaybeUninit::uninit()).collect();
    // SAFETY: `Box::into_raw` never returns a null slice pointer.
    let ptr = unsafe { NonNull::new_unchecked(Box::into_raw(boxed).cast::<MaybeUninit<T>>()) };
    Self { ptr, cap, used: 0 }
  }

  /// Whether `len` more items fit in this chunk.
  #[inline]
  fn has_room(&self, len: usize) -> bool {
    self.cap - self.used >= len
  }

  /// Copies one slice into the used tail and returns its stable address.
  ///
  /// # Safety
  ///
  /// `self` must have room for `src.len()` items and `T` must be `Copy`.
  unsafe fn push_copy(&mut self, src: &[T], copy: unsafe fn(*mut T, *const T, usize)) -> *const T {
    // SAFETY: the caller guarantees room for the copied range.
    let at = unsafe { self.ptr.as_ptr().add(self.used).cast::<T>() };
    // SAFETY: the caller guarantees room and a valid `src`.
    unsafe { copy(at, src.as_ptr(), src.len()) };
    self.used += src.len();
    at
  }

  /// Writes one item into the used tail and returns its stable address.
  ///
  /// # Safety
  ///
  /// `self` must have room for one item.
  unsafe fn push_one(&mut self, value: T) -> *const T {
    // SAFETY: the caller guarantees room for one item.
    let at = unsafe { self.ptr.as_ptr().add(self.used).cast::<T>() };
    // SAFETY: `at` points at uninitialized storage owned by this chunk.
    unsafe { at.write(value) };
    self.used += 1;
    at
  }

  /// Drops every initialized item and rewinds the cursor.
  fn clear(&mut self) {
    if self.used == 0 {
      return;
    }
    // SAFETY: `0..used` is fully initialized; the allocation stays owned.
    unsafe {
      ptr::drop_in_place(ptr::slice_from_raw_parts_mut(
        self.ptr.as_ptr().cast::<T>(),
        self.used,
      ));
    }
    self.used = 0;
  }
}

impl<T> Drop for Chunk<T> {
  fn drop(&mut self) {
    self.clear();
    // SAFETY: the pointer was created by `Box::into_raw` with exactly `cap`
    // elements and is reconstructed once here.
    unsafe {
      drop(Box::from_raw(ptr::slice_from_raw_parts_mut(
        self.ptr.as_ptr(),
        self.cap,
      )));
    }
  }
}

/// Append-only bump chunks of one item type.
struct Bump<T> {
  chunk_li: Vec<Chunk<T>>,
  current: usize,
}

impl<T> Default for Bump<T> {
  fn default() -> Self {
    Self {
      chunk_li: Vec::new(),
      current: 0,
    }
  }
}

impl<T> Bump<T> {
  /// Finds or creates a chunk with room for `len` items.
  fn chunk_for(&mut self, len: usize) -> &mut Chunk<T> {
    let mut index = self.current;
    loop {
      if index >= self.chunk_li.len() {
        self.chunk_li.push(Chunk::new(len));
      }
      if self.chunk_li[index].has_room(len) {
        break;
      }
      index += 1;
    }
    self.current = index;
    &mut self.chunk_li[index]
  }

  /// Rewinds every chunk while keeping its allocation.
  fn reset(&mut self) {
    for chunk in &mut self.chunk_li {
      chunk.clear();
    }
    self.current = 0;
  }
}

/// Copies bytes, used as a monomorphized `copy_nonoverlapping` target.
///
/// # Safety
///
/// `dst` must be valid for `len` writes and `src` for `len` reads.
unsafe fn copy_u8(dst: *mut u8, src: *const u8, len: usize) {
  // SAFETY: the caller guarantees both ranges are valid for `len` elements.
  unsafe { ptr::copy_nonoverlapping(src, dst, len) };
}

/// Copies floats, used as a monomorphized `copy_nonoverlapping` target.
///
/// # Safety
///
/// `dst` must be valid for `len` writes and `src` for `len` reads.
unsafe fn copy_f32(dst: *mut f32, src: *const f32, len: usize) {
  // SAFETY: the caller guarantees both ranges are valid for `len` elements.
  unsafe { ptr::copy_nonoverlapping(src, dst, len) };
}

/// Growable storage shared by every allocator of one [`Scratch`].
#[derive(Default)]
struct Arena {
  bytes: Bump<u8>,
  vectors: Bump<f32>,
  numerics: Bump<SqlDecimal>,
  text_own_li: Vec<String>,
  raw_own_li: Vec<Vec<u8>>,
  vector_owned_li: Vec<Vec<f32>>,
}

/// Owns every allocated result of one evaluation.
#[derive(Default)]
pub(crate) struct Scratch {
  arena: RefCell<Arena>,
}

impl Scratch {
  /// Adopts an existing string without copying its bytes.
  pub(crate) fn alloc_text_owned(&self, text: String) -> &str {
    if text.is_empty() {
      return "";
    }
    let mut arena = self.arena.borrow_mut();
    arena.text_own_li.push(text);
    let Some(stored) = arena.text_own_li.last() else {
      return "";
    };
    let ptr = stored.as_ptr();
    let len = stored.len();
    drop(arena);
    // SAFETY: the string buffer lives in the arena and is never mutated again;
    // moving the `String` handle never moves its heap buffer.
    unsafe { str::from_utf8_unchecked(slice::from_raw_parts(ptr, len)) }
  }

  /// Adopts one validated JSONB document and returns a stable view over it.
  ///
  /// The copy is revalidated through [`JsonbRef::from_bytes`], so a corrupted
  /// arena write surfaces as an error instead of an unchecked view.
  ///
  /// Small documents are copied into an append-only byte chunk, whose address
  /// never changes for the lifetime of the arena. Large documents hand their
  /// own heap buffer to the arena, so the view never points into a moving SSO
  /// inline buffer. Every storage area is released by [`Self::reset`].
  pub(crate) fn alloc_jsonb_owned(&self, doc: JsonbDoc) -> Result<JsonbRef<'_>> {
    let len = doc.as_bytes().len();
    let raw = if len > BYTE_CHUNK {
      match doc.into_bytes().into_vec() {
        Ok(owned) => self.alloc_raw_owned(owned),
        Err(stored) => self.alloc_raw(stored.as_slice()),
      }
    } else {
      self.alloc_raw(doc.as_bytes())
    };
    // The arena copy is validated again through the public boundary; the
    // source document was already validated when it was constructed.
    JsonbRef::from_bytes(raw).ok_or(Error::Json("jsonb arena copy is invalid"))
  }

  /// Copies bytes into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_raw(&self, raw: &[u8]) -> &[u8] {
    if raw.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    let ptr = {
      let chunk = arena.bytes.chunk_for(raw.len());
      let start = chunk.used;
      // SAFETY: `chunk_for` guarantees room for `raw.len()` bytes.
      unsafe { chunk.push_copy(raw, copy_u8) };
      (chunk.ptr, start, raw.len())
    };
    drop(arena);
    // SAFETY: the chunk is append-only, never reallocates, and the written
    // range stays initialized until reset.
    unsafe { Chunk::borrow_ptr(ptr.0, ptr.1, ptr.2) }
  }

  /// Adopts an existing byte vector without copying its contents.
  pub(crate) fn alloc_raw_owned(&self, raw: Vec<u8>) -> &[u8] {
    if raw.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    arena.raw_own_li.push(raw);
    let Some(stored) = arena.raw_own_li.last() else {
      return &[];
    };
    let ptr = stored.as_ptr();
    let len = stored.len();
    drop(arena);
    // SAFETY: the byte buffer lives in the arena and is never mutated again.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Allocates a `numeric` value in the arena.
  pub(crate) fn alloc_numeric(&self, value: SqlDecimal) -> &SqlDecimal {
    let mut arena = self.arena.borrow_mut();
    let (chunk_ptr, start) = {
      let chunk = arena.numerics.chunk_for(1);
      let start = chunk.used;
      // SAFETY: `chunk_for` guarantees room for one value.
      unsafe { chunk.push_one(value) };
      (chunk.ptr, start)
    };
    drop(arena);
    // SAFETY: the numeric chunk is append-only and never reallocates; the slot
    // stays initialized until reset.
    unsafe { &*chunk_ptr.as_ptr().add(start).cast::<SqlDecimal>() }
  }

  /// Copies a `float4` vector slice into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    if value_li.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    let (chunk_ptr, start, len) = {
      let chunk = arena.vectors.chunk_for(value_li.len());
      let start = chunk.used;
      // SAFETY: `chunk_for` guarantees room for `value_li.len()` elements.
      unsafe { chunk.push_copy(value_li, copy_f32) };
      (chunk.ptr, start, value_li.len())
    };
    drop(arena);
    // SAFETY: the chunk is append-only, never reallocates, and the written
    // range stays initialized until reset.
    unsafe { Chunk::borrow_ptr(chunk_ptr, start, len) }
  }

  /// Adopts an already-owned vector without copying its elements.
  pub(crate) fn alloc_vector_owned(&self, value_li: Vec<f32>) -> &[f32] {
    if value_li.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    arena.vector_owned_li.push(value_li);
    let Some(stored) = arena.vector_owned_li.last() else {
      return &[];
    };
    let ptr = stored.as_ptr();
    let len = stored.len();
    drop(arena);
    // SAFETY: the vector buffer lives in the arena and is never mutated again.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Rewinds every cursor while keeping the backing chunk allocations.
  pub(crate) fn reset(&mut self) {
    let mut arena = self.arena.borrow_mut();
    arena.bytes.reset();
    arena.vectors.reset();
    arena.numerics.reset();
    arena.text_own_li.clear();
    arena.raw_own_li.clear();
    arena.vector_owned_li.clear();
  }
}

impl<T> Chunk<T> {
  /// Borrows `len` items from a chunk identified by its raw pointer.
  ///
  /// # Safety
  ///
  /// `ptr` must point at a live chunk allocation with `start + len` initialized
  /// items, and the chunk must not be reset while the borrow is used.
  unsafe fn borrow_ptr(ptr: NonNull<MaybeUninit<T>>, start: usize, len: usize) -> &'static [T] {
    // SAFETY: the caller guarantees the range is initialized and stable.
    unsafe { slice::from_raw_parts(ptr.as_ptr().add(start).cast::<T>(), len) }
  }
}
