//! Verifies `Hash32` array text rendering avoids per-element heap boxing.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  error::Error as StdError,
};

use anydb_base::{Datum, SqlArrayBuilder};
use anydb_spi_type::SqlType;

thread_local! {
  static COUNTING: Cell<bool> = const { Cell::new(false) };
  static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
}

struct CountingAlloc;

// SAFETY: every allocation is forwarded unchanged to the system allocator.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: the caller upholds the layout contract for the system allocator.
    let ptr = unsafe { System.alloc(layout) };
    if COUNTING.with(Cell::get) {
      ALLOC_COUNT.with(|count| count.set(count.get() + 1));
    }
    ptr
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` was allocated by the system allocator with `layout`.
    unsafe { System.dealloc(ptr, layout) };
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

#[test]
fn hash32_array_text_renders_without_heap_boxing() -> Result<(), Box<dyn StdError>> {
  let mut raw_li = Vec::with_capacity(8);
  for idx in 0..8_u8 {
    raw_li.push([idx.wrapping_mul(17); 32]);
  }
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Hash32, raw_li.len(), false, 0)?;
  for raw in &raw_li {
    builder.push_datum(Datum::Hash32(raw))?;
  }
  let array = builder.finish()?;

  // Pre-size the destination so only per-element boxing could allocate.
  let mut out = Vec::with_capacity(raw_li.len() * (HASH32_TEXT_LEN + 4) + 2);
  ALLOC_COUNT.with(|count| count.set(0));
  COUNTING.with(|enabled| enabled.set(true));
  array.as_ref().write_pg_text(&mut out);
  COUNTING.with(|enabled| enabled.set(false));

  assert_eq!(ALLOC_COUNT.with(Cell::get), 0);
  let text = String::from_utf8(out)?;
  assert!(text.starts_with("{\"\\\\x0000"));
  assert!(text.ends_with("\"}"));
  assert_eq!(text.matches("\\\\x").count(), raw_li.len());
  Ok(())
}

const HASH32_TEXT_LEN: usize = 32 * 2 + 2;
