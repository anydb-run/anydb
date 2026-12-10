//! Per-evaluation bump arena for values that outlive one operator.
//!
//! Arithmetic, comparisons and index predicates never touch this arena. Only
//! variable-length results (text, `numeric`, JSON) allocate. Bytes are copied
//! into reusable chunk buffers, while already-owned strings, vectors and byte
//! buffers are adopted without a second copy. References stay valid until
//! [`Scratch`] is reset or dropped: chunks are never mutated in place and their
//! backing allocations never move, so `reset` only rewinds the cursors.

use core::{
  cell::{Cell, RefCell},
  slice, str,
};

use anydb_base::{JsonbDoc, JsonbRef, SqlDecimal};

/// Bytes reserved by one fresh byte chunk.
const BYTE_CHUNK: usize = 4096;
/// Numeric values reserved by one fresh numeric chunk.
const NUMERIC_CHUNK: usize = 32;
/// Float elements reserved by one fresh vector chunk.
const VECTOR_CHUNK: usize = 256;

/// Growable storage shared by every allocator of one [`Scratch`].
#[derive(Debug, Default)]
struct Arena {
  byte_chunk_li: Vec<Vec<u8>>,
  text_own_li: Vec<String>,
  raw_own_li: Vec<Vec<u8>>,
  vector_chunk_li: Vec<Vec<f32>>,
  vector_owned_li: Vec<Vec<f32>>,
  numeric_chunk_li: Vec<Vec<SqlDecimal>>,
}

/// Owns every allocated result of one evaluation.
#[derive(Debug, Default)]
pub(crate) struct Scratch {
  arena: RefCell<Arena>,
  byte_chunk: Cell<usize>,
  byte_used: Cell<usize>,
  vector_chunk: Cell<usize>,
  vector_used: Cell<usize>,
  numeric_chunk: Cell<usize>,
  numeric_used: Cell<usize>,
}

impl Scratch {
  /// Adopts an existing string without copying its bytes.
  pub(crate) fn alloc_text_owned(&self, text: String) -> &str {
    if text.is_empty() {
      return "";
    }
    let mut arena = self.arena.borrow_mut();
    let index = arena.text_own_li.len();
    arena.text_own_li.push(text);
    let Some(stored) = arena.text_own_li.get(index) else {
      return "";
    };
    let ptr = stored.as_ptr();
    let len = stored.len();
    drop(arena);
    // SAFETY: the string buffer lives in the arena and is never mutated again.
    unsafe { str::from_utf8_unchecked(slice::from_raw_parts(ptr, len)) }
  }

  /// Adopts one validated JSONB document and returns a stable view over it.
  ///
  /// Small documents are copied into an append-only byte chunk, whose address
  /// never changes for the lifetime of the arena. Large documents hand their
  /// own heap buffer to the arena, so the view never points into a moving SSO
  /// inline buffer. Every storage area is released by [`Self::reset`].
  pub(crate) fn alloc_jsonb_owned(&self, doc: JsonbDoc) -> JsonbRef<'_> {
    let len = doc.as_bytes().len();
    let raw = if len > BYTE_CHUNK {
      match doc.into_bytes().into_vec() {
        Ok(owned) => self.alloc_raw_owned(owned),
        Err(stored) => self.alloc_raw(stored.as_slice()),
      }
    } else {
      self.alloc_raw(doc.as_bytes())
    };
    // Contract: `doc` was validated when it was constructed, and the arena
    // copy keeps the exact bytes at a stable address until reset.
    JsonbRef::from_doc_validated(raw)
  }

  /// Copies bytes into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_raw(&self, raw: &[u8]) -> &[u8] {
    if raw.is_empty() {
      return &[];
    }
    let len = raw.len();
    let mut arena = self.arena.borrow_mut();
    let mut idx = self.byte_chunk.get();
    let mut used = self.byte_used.get();
    let end = loop {
      if idx >= arena.byte_chunk_li.len() {
        arena
          .byte_chunk_li
          .push(Vec::with_capacity(BYTE_CHUNK.max(len)));
      }
      // A hostile length must not wrap past the capacity check and hand back a
      // dangling slice in release builds.
      if let Some(end) = used.checked_add(len)
        && end <= arena.byte_chunk_li[idx].capacity()
      {
        break end;
      }
      idx += 1;
      used = 0;
    };
    let chunk = &mut arena.byte_chunk_li[idx];
    chunk.extend_from_slice(raw);
    let ptr = chunk.as_ptr().wrapping_add(used);
    self.byte_chunk.set(idx);
    self.byte_used.set(end);
    drop(arena);
    // SAFETY: the chunk is append-only and never reallocates below its
    // capacity, so bytes written at `used..end` stay valid until reset.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Adopts an existing byte vector without copying its contents.
  pub(crate) fn alloc_raw_owned(&self, raw: Vec<u8>) -> &[u8] {
    if raw.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    let index = arena.raw_own_li.len();
    arena.raw_own_li.push(raw);
    let Some(stored) = arena.raw_own_li.get(index) else {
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
    let mut idx = self.numeric_chunk.get();
    let mut used = self.numeric_used.get();
    loop {
      if idx >= arena.numeric_chunk_li.len() {
        arena
          .numeric_chunk_li
          .push(Vec::with_capacity(NUMERIC_CHUNK));
      }
      if used < arena.numeric_chunk_li[idx].capacity() {
        break;
      }
      idx += 1;
      used = 0;
    }
    let chunk = &mut arena.numeric_chunk_li[idx];
    chunk.push(value);
    let ptr = chunk.as_ptr().wrapping_add(used);
    self.numeric_chunk.set(idx);
    self.numeric_used.set(used + 1);
    drop(arena);
    // SAFETY: the numeric chunk outlives the borrow and never reallocates
    // before `reset`, so the element address is stable.
    unsafe { &*ptr }
  }

  /// Copies a `float4` vector slice into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    if value_li.is_empty() {
      return &[];
    }
    let len = value_li.len();
    let mut arena = self.arena.borrow_mut();
    let mut idx = self.vector_chunk.get();
    let mut used = self.vector_used.get();
    let end = loop {
      if idx >= arena.vector_chunk_li.len() {
        arena
          .vector_chunk_li
          .push(Vec::with_capacity(VECTOR_CHUNK.max(len)));
      }
      if let Some(end) = used.checked_add(len)
        && end <= arena.vector_chunk_li[idx].capacity()
      {
        break end;
      }
      idx += 1;
      used = 0;
    };
    let chunk = &mut arena.vector_chunk_li[idx];
    chunk.extend_from_slice(value_li);
    let ptr = chunk.as_ptr().wrapping_add(used);
    self.vector_chunk.set(idx);
    self.vector_used.set(end);
    drop(arena);
    // SAFETY: the chunk is append-only and never reallocates below its
    // capacity, so elements written at `used..end` stay valid until reset.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Adopts an already-owned vector without copying its elements.
  pub(crate) fn alloc_vector_owned(&self, value_li: Vec<f32>) -> &[f32] {
    if value_li.is_empty() {
      return &[];
    }
    let mut arena = self.arena.borrow_mut();
    let index = arena.vector_owned_li.len();
    arena.vector_owned_li.push(value_li);
    let Some(stored) = arena.vector_owned_li.get(index) else {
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
    for chunk in arena.byte_chunk_li.iter_mut() {
      chunk.clear();
    }
    for chunk in arena.numeric_chunk_li.iter_mut() {
      chunk.clear();
    }
    for chunk in arena.vector_chunk_li.iter_mut() {
      chunk.clear();
    }
    arena.text_own_li.clear();
    arena.raw_own_li.clear();
    arena.vector_owned_li.clear();
    self.byte_chunk.set(0);
    self.byte_used.set(0);
    self.numeric_chunk.set(0);
    self.numeric_used.set(0);
    self.vector_chunk.set(0);
    self.vector_used.set(0);
  }
}
