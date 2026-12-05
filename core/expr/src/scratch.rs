//! Per-evaluation bump arena for values that outlive one operator.
//!
//! Arithmetic, comparisons and index predicates never touch this arena. Only
//! variable-length results (text, `numeric`, JSON) allocate. Bytes are copied
//! into reusable chunk buffers, while already-owned strings and vectors are
//! adopted without a second copy. References stay valid until [`Scratch`] is
//! reset or dropped: chunks are never mutated in place and their backing
//! allocations never move, so `reset` only rewinds the cursors.

use core::{
  cell::{Cell, RefCell},
  slice, str,
};

use anydb_base::PgNumeric;

/// Bytes reserved by one fresh byte chunk.
const BYTE_CHUNK: usize = 4096;
/// Numeric values reserved by one fresh numeric chunk.
const NUMERIC_CHUNK: usize = 32;

/// Owns every allocated result of one evaluation.
#[derive(Debug, Default)]
pub(crate) struct Scratch {
  byte_chunk_li: RefCell<Vec<Vec<u8>>>,
  byte_chunk: Cell<usize>,
  byte_used: Cell<usize>,
  text_own_li: RefCell<Vec<String>>,
  vector_li: RefCell<Vec<Vec<f32>>>,
  numeric_chunk_li: RefCell<Vec<Vec<PgNumeric>>>,
  numeric_chunk: Cell<usize>,
  numeric_used: Cell<usize>,
}

impl Scratch {
  /// Copies `text` into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_text(&self, text: &str) -> &str {
    let raw = self.alloc_raw(text.as_bytes());
    // SAFETY: the bytes came from a `&str` and are never mutated afterwards.
    unsafe { str::from_utf8_unchecked(raw) }
  }

  /// Adopts an existing string without copying its bytes.
  pub(crate) fn alloc_text_owned(&self, text: String) -> &str {
    if text.is_empty() {
      return "";
    }
    let mut list = self.text_own_li.borrow_mut();
    list.push(text);
    let stored = list.last().expect("just pushed");
    let ptr = stored.as_ptr();
    let len = stored.len();
    drop(list);
    // SAFETY: the string buffer lives in the arena and is never mutated again.
    unsafe { str::from_utf8_unchecked(slice::from_raw_parts(ptr, len)) }
  }

  /// Copies bytes into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_raw(&self, raw: &[u8]) -> &[u8] {
    if raw.is_empty() {
      return &[];
    }
    let len = raw.len();
    let mut chunk_li = self.byte_chunk_li.borrow_mut();
    let mut idx = self.byte_chunk.get();
    let mut used = self.byte_used.get();
    loop {
      if idx >= chunk_li.len() {
        chunk_li.push(Vec::with_capacity(BYTE_CHUNK.max(len)));
      }
      if used + len <= chunk_li[idx].capacity() {
        break;
      }
      idx += 1;
      used = 0;
    }
    let chunk = &mut chunk_li[idx];
    chunk.extend_from_slice(raw);
    let ptr = chunk.as_ptr().wrapping_add(used);
    self.byte_chunk.set(idx);
    self.byte_used.set(used + len);
    drop(chunk_li);
    // SAFETY: the chunk is append-only and never reallocates below its
    // capacity, so bytes written at `used..used + len` stay valid until reset.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Allocates a `numeric` value in the arena.
  pub(crate) fn alloc_numeric(&self, value: PgNumeric) -> &PgNumeric {
    let mut chunk_li = self.numeric_chunk_li.borrow_mut();
    let mut idx = self.numeric_chunk.get();
    let mut used = self.numeric_used.get();
    loop {
      if idx >= chunk_li.len() {
        chunk_li.push(Vec::with_capacity(NUMERIC_CHUNK));
      }
      if used < chunk_li[idx].capacity() {
        break;
      }
      idx += 1;
      used = 0;
    }
    let chunk = &mut chunk_li[idx];
    chunk.push(value);
    let ptr: *const PgNumeric = chunk.last().expect("just pushed");
    self.numeric_chunk.set(idx);
    self.numeric_used.set(used + 1);
    drop(chunk_li);
    // SAFETY: the numeric chunk outlives the borrow and never reallocates
    // before `reset`, so the element address is stable.
    unsafe { &*ptr }
  }

  /// Copies a `float4` vector slice into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    self.alloc_vector_owned(value_li.to_vec())
  }

  /// Adopts an already-owned vector without copying its elements.
  pub(crate) fn alloc_vector_owned(&self, value_li: Vec<f32>) -> &[f32] {
    if value_li.is_empty() {
      return &[];
    }
    let mut list = self.vector_li.borrow_mut();
    list.push(value_li);
    let stored = list.last().expect("just pushed");
    let ptr = stored.as_ptr();
    let len = stored.len();
    drop(list);
    // SAFETY: the vector buffer lives in the arena and is never mutated again.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Rewinds every cursor while keeping the backing chunk allocations.
  pub(crate) fn reset(&mut self) {
    let mut byte_li = self.byte_chunk_li.borrow_mut();
    for chunk in byte_li.iter_mut() {
      chunk.clear();
    }
    drop(byte_li);
    self.byte_chunk.set(0);
    self.byte_used.set(0);
    let mut numeric_li = self.numeric_chunk_li.borrow_mut();
    for chunk in numeric_li.iter_mut() {
      chunk.clear();
    }
    drop(numeric_li);
    self.numeric_chunk.set(0);
    self.numeric_used.set(0);
    self.text_own_li.borrow_mut().clear();
    self.vector_li.borrow_mut().clear();
  }
}
