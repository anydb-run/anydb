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
  result::Result as CoreResult,
  slice, str,
};

use anydb_base::{BitRef, JsonbDoc, JsonbRef, SqlDecimal, TsQueryRef, TsVectorRef};

use crate::error::{Error, Result};

/// Bytes reserved by one fresh byte chunk.
const BYTE_CHUNK: usize = 4096;
/// Floats reserved by one fresh vector chunk.
const VECTOR_CHUNK: usize = 256;
/// Decimals reserved by one fresh numeric chunk.
const NUMERIC_CHUNK: usize = 64;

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
    let boxed: Box<[MaybeUninit<T>]> = Box::new_uninit_slice(cap);
    let ptr = NonNull::from(Box::leak(boxed)).cast::<MaybeUninit<T>>();
    Self { ptr, cap, used: 0 }
  }

  /// Whether `len` more items fit in this chunk.
  #[inline]
  fn has_room(&self, len: usize) -> bool {
    self.cap - self.used >= len
  }

  /// Copies one slice into the used tail when capacity suffices and returns its stable pointer.
  fn push_slice(&mut self, src: &[T]) -> Option<(*const T, usize)>
  where
    T: Copy,
  {
    if !self.has_room(src.len()) {
      return None;
    }
    let len = src.len();
    // SAFETY: `has_room(len)` ensures `used + len <= cap` inside the owned allocation.
    let at = unsafe { self.ptr.as_ptr().add(self.used).cast::<T>() };
    // SAFETY: `src` and `at` are non-overlapping and valid for `len` `Copy` elements.
    unsafe { ptr::copy_nonoverlapping(src.as_ptr(), at, len) };
    self.used += len;
    Some((at, len))
  }

  /// Writes one item into the used tail when capacity suffices and returns its stable pointer.
  fn push_one(&mut self, value: T) -> CoreResult<*const T, T> {
    if !self.has_room(1) {
      return Err(value);
    }
    // SAFETY: `has_room(1)` ensures `used < cap` inside the owned allocation.
    let at = unsafe { self.ptr.as_ptr().add(self.used).cast::<T>() };
    // SAFETY: `at` points to uninitialized storage owned by this chunk.
    unsafe { at.write(value) };
    self.used += 1;
    Ok(at)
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
    // SAFETY: the pointer was created via `Box::leak` from a `Box<[MaybeUninit<T>]>`
    // of length `cap` and is reconstructed once here on drop.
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
  min_chunk: usize,
}

impl<T> Bump<T> {
  const fn with_min_chunk(min_chunk: usize) -> Self {
    Self {
      chunk_li: Vec::new(),
      current: 0,
      min_chunk,
    }
  }

  /// Copies `src` into an append-only chunk and returns its stable pointer and length.
  fn alloc_slice(&mut self, src: &[T]) -> (*const T, usize)
  where
    T: Copy,
  {
    let len = src.len();
    if len > self.min_chunk {
      let mut standalone = Chunk::new(len);
      let span = standalone.push_slice(src);
      self.chunk_li.push(standalone);
      if let Some(pair) = span {
        return pair;
      }
    }
    let mut index = self.current;
    loop {
      if index >= self.chunk_li.len() {
        self.chunk_li.push(Chunk::new(len.max(self.min_chunk)));
      }
      if let Some(span) = self.chunk_li[index].push_slice(src) {
        self.current = index;
        return span;
      }
      index += 1;
    }
  }

  /// Writes `value` into an append-only chunk and returns its stable pointer.
  fn alloc_one(&mut self, mut value: T) -> *const T {
    let mut index = self.current;
    loop {
      if index >= self.chunk_li.len() {
        self.chunk_li.push(Chunk::new(self.min_chunk.max(1)));
      }
      match self.chunk_li[index].push_one(value) {
        Ok(ptr) => {
          self.current = index;
          return ptr;
        }
        Err(returned) => {
          value = returned;
          index += 1;
        }
      }
    }
  }
}

/// Adopts `vec` into `store` and returns its heap buffer pointer and length.
fn adopt_vec<T>(store: &mut Vec<Vec<T>>, vec: Vec<T>) -> (*const T, usize) {
  let idx = store.len();
  store.push(vec);
  let stored = &store[idx];
  (stored.as_ptr(), stored.len())
}

/// Growable storage shared by every allocator of one [`Scratch`].
struct Arena {
  bytes: Bump<u8>,
  vectors: Bump<f32>,
  numerics: Bump<SqlDecimal>,
  text_own_li: Vec<String>,
  raw_own_li: Vec<Vec<u8>>,
  vector_owned_li: Vec<Vec<f32>>,
}

impl Default for Arena {
  fn default() -> Self {
    Self {
      bytes: Bump::with_min_chunk(BYTE_CHUNK),
      vectors: Bump::with_min_chunk(VECTOR_CHUNK),
      numerics: Bump::with_min_chunk(NUMERIC_CHUNK),
      text_own_li: Vec::new(),
      raw_own_li: Vec::new(),
      vector_owned_li: Vec::new(),
    }
  }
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
    // SAFETY: the string heap buffer stays owned and immutable in `arena` until
    // `Scratch` drops, and `String` always holds valid UTF-8.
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
      self.alloc_raw_owned(doc.into_bytes().into_vec())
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
    let (ptr, len) = arena.bytes.alloc_slice(raw);
    drop(arena);
    // SAFETY: `Chunk` never reallocates and stays initialized until `Scratch` drops.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Adopts an existing byte vector without copying its contents.
  pub(crate) fn alloc_raw_owned(&self, raw: Vec<u8>) -> &[u8] {
    if raw.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    let (ptr, len) = adopt_vec(&mut arena.raw_own_li, raw);
    drop(arena);
    // SAFETY: the vector heap buffer stays owned and immutable in `arena` until `Scratch` drops.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Allocates a `numeric` value in the arena.
  pub(crate) fn alloc_numeric(&self, value: SqlDecimal) -> &SqlDecimal {
    let mut arena = self.arena.borrow_mut();
    let ptr = arena.numerics.alloc_one(value);
    drop(arena);
    // SAFETY: `Chunk` never reallocates and the slot stays initialized until `Scratch` drops.
    unsafe { &*ptr }
  }

  /// Copies a `float4` vector slice into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    if value_li.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    let (ptr, len) = arena.vectors.alloc_slice(value_li);
    drop(arena);
    // SAFETY: `Chunk` never reallocates and stays initialized until `Scratch` drops.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Adopts an already-owned vector without copying its elements.
  pub(crate) fn alloc_vector_owned(&self, value_li: Vec<f32>) -> &[f32] {
    if value_li.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    let (ptr, len) = adopt_vec(&mut arena.vector_owned_li, value_li);
    drop(arena);
    // SAFETY: the vector heap buffer stays owned and immutable in `arena` until `Scratch` drops.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Copies validated `bit` / `varbit` wire bytes into the arena and returns a view.
  pub(crate) fn alloc_bit(&self, raw: &[u8]) -> Result<BitRef<'_>> {
    let copied = self.alloc_raw(raw);
    BitRef::from_wire(copied).map_err(|_| Error::InvalidArgument("invalid bit wire"))
  }

  /// Adopts owned `bit` / `varbit` wire bytes into the arena and returns a view.
  pub(crate) fn alloc_bit_owned(&self, raw: Vec<u8>) -> Result<BitRef<'_>> {
    let adopted = self.alloc_raw_owned(raw);
    BitRef::from_wire(adopted).map_err(|_| Error::InvalidArgument("invalid bit wire"))
  }

  /// Copies validated `tsvector` wire bytes into the arena and returns a view.
  pub(crate) fn alloc_tsvector(&self, raw: &[u8]) -> Result<TsVectorRef<'_>> {
    let copied = self.alloc_raw(raw);
    TsVectorRef::from_wire(copied).map_err(|_| Error::InvalidArgument("invalid tsvector wire"))
  }

  /// Adopts owned `tsvector` wire bytes into the arena and returns a view.
  pub(crate) fn alloc_tsvector_owned(&self, raw: Vec<u8>) -> Result<TsVectorRef<'_>> {
    let adopted = self.alloc_raw_owned(raw);
    TsVectorRef::from_wire(adopted).map_err(|_| Error::InvalidArgument("invalid tsvector wire"))
  }

  /// Copies validated `tsquery` wire bytes into the arena and returns a view.
  pub(crate) fn alloc_tsquery(&self, raw: &[u8]) -> Result<TsQueryRef<'_>> {
    let copied = self.alloc_raw(raw);
    TsQueryRef::from_wire(copied).map_err(|_| Error::InvalidArgument("invalid tsquery wire"))
  }

  /// Adopts owned `tsquery` wire bytes into the arena and returns a view.
  pub(crate) fn alloc_tsquery_owned(&self, raw: Vec<u8>) -> Result<TsQueryRef<'_>> {
    let adopted = self.alloc_raw_owned(raw);
    TsQueryRef::from_wire(adopted).map_err(|_| Error::InvalidArgument("invalid tsquery wire"))
  }

  /// Returns `(bytes_chunks, vector_chunks, numeric_chunks)` allocated in this arena.
  pub(crate) fn chunk_counts(&self) -> (usize, usize, usize) {
    let arena = self.arena.borrow();
    (
      arena.bytes.chunk_li.len(),
      arena.vectors.chunk_li.len(),
      arena.numerics.chunk_li.len(),
    )
  }
}
