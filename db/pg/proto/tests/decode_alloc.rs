//! Allocation gate: extended-query frames decode without touching the heap.

use core::alloc::{GlobalAlloc, Layout};
use std::{alloc::System, cell::Cell};

use anydb_base::Oid;
use anydb_pg_err::OidMap;
use anydb_pg_proto::{AuthKind, BindMessage, FeMessage, FormatCode, FrameDecoder, ParseMessage};

thread_local! {
  /// Whether the current thread records allocation events.
  static ARMED: Cell<bool> = const { Cell::new(false) };
  /// Allocation events recorded while armed.
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Forwards to [`System`] while counting allocation events.
struct Counting;

// SAFETY: every method forwards to `System` with the same layout and returns
// its pointer unchanged; the bookkeeping only touches thread-local cells.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.dealloc(ptr, layout) };
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record();
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Records one allocation event while armed.
fn record() {
  let armed = ARMED.try_with(Cell::get).unwrap_or(false);
  if armed {
    let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
  }
}

/// Arms the counter and returns the current event count.
fn arm() -> usize {
  let base = ALLOC_CNT.with(Cell::get);
  ARMED.with(|armed| armed.set(true));
  base
}

/// Disarms the counter and returns the events observed since [`arm`].
fn disarm(base: usize) -> usize {
  ARMED.with(|armed| armed.set(false));
  ALLOC_CNT.with(Cell::get) - base
}

#[test]
fn extended_frames_decode_without_allocating() {
  let mut wire = Vec::new();
  FeMessage::Parse(ParseMessage {
    statement: "s1",
    query: "SELECT $1::int4, $2::text",
    param_oid_li: vec![Oid::new(OidMap::INT4), Oid::new(OidMap::TEXT)].into(),
  })
  .encode(&mut wire)
  .unwrap();
  FeMessage::Bind(BindMessage {
    portal: "p1",
    statement: "s1",
    param_format_li: vec![FormatCode::Binary, FormatCode::Text].into(),
    param_li: vec![Some(&[0_u8, 0, 0, 7][..]), Some(&b"x"[..])].into(),
    result_format_li: vec![FormatCode::Text].into(),
  })
  .encode(&mut wire)
  .unwrap();
  FeMessage::Sync.encode(&mut wire).unwrap();

  // Warm the decoder so its buffer capacity already holds the whole batch.
  let mut decoder = FrameDecoder::default();
  decoder.limit_unauth();
  decoder.feed(&wire).unwrap();
  for _ in 0..3 {
    assert!(decoder.take_fe(AuthKind::Password).unwrap().is_some());
  }

  let base = arm();
  for _ in 0..1_000 {
    decoder.feed(&wire).unwrap();
    for _ in 0..3 {
      assert!(decoder.take_fe(AuthKind::Password).unwrap().is_some());
    }
    assert!(decoder.is_empty());
  }
  let alloc_cnt = disarm(base);
  assert_eq!(
    alloc_cnt, 0,
    "extended query decoding allocated {alloc_cnt} times"
  );
}
