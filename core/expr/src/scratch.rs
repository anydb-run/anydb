//! Per-evaluation bump arena for values that outlive one operator.
//!
//! Arithmetic, comparisons and index predicates never touch this arena. Only
//! variable-length results (text, `numeric`, JSON) allocate, and their owning
//! boxes live until the [`EvalCtx`](crate::EvalCtx) is dropped.

use core::{cell::RefCell, slice, str};

use anydb_base::PgNumeric;

/// Owns every allocated result of one evaluation.
#[derive(Debug, Default)]
pub(crate) struct Scratch {
  text_li: RefCell<Vec<Box<str>>>,
  byte_li: RefCell<Vec<Box<[u8]>>>,
  vec_li: RefCell<Vec<Box<[f32]>>>,
  #[expect(clippy::vec_box, reason = "boxes keep arena element addresses stable")]
  numeric_li: RefCell<Vec<Box<PgNumeric>>>,
}

impl Scratch {
  /// Copies `text` into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_text(&self, text: &str) -> &str {
    let boxed: Box<str> = text.into();
    let ptr = boxed.as_ptr();
    let len = boxed.len();
    self.text_li.borrow_mut().push(boxed);
    // SAFETY: the boxed string is owned by `self.text_li` and is never moved
    // or mutated until `self` is reset or dropped; the slice therefore stays
    // valid for the borrow of `self`.
    unsafe { str::from_utf8_unchecked(slice::from_raw_parts(ptr, len)) }
  }

  /// Copies bytes into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_bytes(&self, raw: &[u8]) -> &[u8] {
    let boxed: Box<[u8]> = raw.into();
    let ptr = boxed.as_ptr();
    let len = boxed.len();
    self.byte_li.borrow_mut().push(boxed);
    // SAFETY: the boxed slice is owned by `self.byte_li` and is never moved or
    // mutated until `self` is reset or dropped, so the slice is valid.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Allocates a `numeric` value in the arena.
  pub(crate) fn alloc_numeric(&self, value: PgNumeric) -> &PgNumeric {
    let boxed = Box::new(value);
    let ptr: *const PgNumeric = &raw const *boxed;
    self.numeric_li.borrow_mut().push(boxed);
    // SAFETY: the box stays owned by `self.numeric_li` and is never moved or
    // mutated until `self` is reset or dropped, so the reference is valid.
    unsafe { &*ptr }
  }

  /// Copies a `float4` vector slice into the arena and returns a slice valid for `'s`.
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    let boxed: Box<[f32]> = value_li.into();
    let ptr = boxed.as_ptr();
    let len = boxed.len();
    self.vec_li.borrow_mut().push(boxed);
    // SAFETY: the boxed slice is owned by `self.vec_li` and is never moved or
    // mutated until `self` is reset or dropped, so the slice stays valid.
    unsafe { slice::from_raw_parts(ptr, len) }
  }

  /// Drops every allocation while keeping the backing capacity.
  pub(crate) fn reset(&mut self) {
    self.text_li.borrow_mut().clear();
    self.byte_li.borrow_mut().clear();
    self.vec_li.borrow_mut().clear();
    self.numeric_li.borrow_mut().clear();
  }
}
