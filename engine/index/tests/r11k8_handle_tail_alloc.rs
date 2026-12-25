//! Covered unique values must write the tagged handle tail in place (`r11k8`).

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  error,
};

use anydb_base::{ColId, HandleKind, IndexId, OrgId, OwnedDatum};
use anydb_index::{Handle, IndexSpec, Row};

thread_local! {
  static COUNTING: Cell<bool> = const { Cell::new(false) };
  static ALLOC_N: Cell<usize> = const { Cell::new(0) };
}

struct CountingAlloc;

fn record_alloc() {
  let _ = COUNTING.try_with(|counting| {
    if counting.get() {
      let _ = ALLOC_N.try_with(|count| count.set(count.get() + 1));
    }
  });
}

// SAFETY: every operation forwards to `System` with the caller's layout and
// pointer, so the allocator upholds the `GlobalAlloc` contract.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: `layout` is forwarded unchanged to the system allocator.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` and `layout` were allocated by `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_alloc();
    // SAFETY: `ptr` and `layout` came from `System`, and `new_size` is the
    // requested replacement size.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

#[test]
fn r11k8_covered_value_writes_handle_without_intermediate_vector()
-> Result<(), Box<dyn error::Error>> {
  let spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(7), vec![ColId::new(1)])
    .with_handle_kind(HandleKind::CommonHandle)
    .with_unique(true)
    .with_include(vec![ColId::new(2)]);
  let row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(7))
    .with_field(ColId::new(2), OwnedDatum::Text("u".into()));
  let handle = Handle::Common(vec![1, 2, 3, 4, 5, 6, 7, 8]);

  // Materialize the cached prefix before counting allocations.
  let _ = spec.prefix()?;

  ALLOC_N.with(|count| count.set(0));
  COUNTING.with(|counting| counting.set(true));
  let entry = spec.entry(&row, &handle)?;
  COUNTING.with(|counting| counting.set(false));
  let alloc_n = ALLOC_N.with(Cell::get);

  let built = entry.expect("covered entry was rejected");
  assert!(!built.key.is_empty() && !built.value.is_empty());
  // One allocation for the key Vec and one for the covered value Vec. A
  // temporary handle vector would add a third allocation.
  assert_eq!(
    alloc_n, 2,
    "covered value allocated a temporary handle vector"
  );
  Ok(())
}
