//! SF16 zero-heap-allocation verification for 64-byte aligned vector borrow and SIMD distance.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  error,
};

use anydb_index::{borrow_aligned_vector, encode_vector};
use vec_dist::{cosine_f32, dot_f32, l2_sq_f32};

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

// SAFETY: every allocation forwards unchanged to `System`.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: `layout` is forwarded unchanged to `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` and `layout` came from `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_alloc();
    // SAFETY: `ptr`, `layout` and `new_size` satisfy the `GlobalAlloc` contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

#[repr(C, align(64))]
struct Aligned6144([u8; 6144]);

#[test]
fn sf16_zero_copy_64b_aligned_simd_performs_zero_heap_allocations()
-> Result<(), Box<dyn error::Error>> {
  let left: Vec<f32> = (0..1536).map(|i| ((i % 29) as f32) * 0.125 - 1.5).collect();
  let right: Vec<f32> = (0..1536).map(|i| ((i % 31) as f32) * 0.25 - 2.0).collect();
  let left_raw = encode_vector(&left)?;
  let right_raw = encode_vector(&right)?;
  assert_eq!(left_raw.len(), 6144);
  assert_eq!(right_raw.len(), 6144);

  let mut left_buf = Aligned6144([0_u8; 6144]);
  let mut right_buf = Aligned6144([0_u8; 6144]);
  left_buf.0.copy_from_slice(&left_raw);
  right_buf.0.copy_from_slice(&right_raw);

  ALLOC_N.with(|count| count.set(0));
  COUNTING.with(|counting| counting.set(true));

  let left_view = borrow_aligned_vector(&left_buf.0)?;
  let right_view = borrow_aligned_vector(&right_buf.0)?;
  let l2 = l2_sq_f32(left_view, right_view)?;
  let dot = dot_f32(left_view, right_view)?;
  let cos = cosine_f32(left_view, right_view)?;

  COUNTING.with(|counting| counting.set(false));
  let alloc_n = ALLOC_N.with(Cell::get);

  assert_eq!(
    alloc_n, 0,
    "64B-aligned borrow + SIMD distance must perform 0 heap allocations"
  );
  assert_eq!(
    left_view.as_ptr().cast::<u8>(),
    left_buf.0.as_ptr(),
    "borrow must point directly into the 64B-aligned buffer"
  );
  assert!((left_view.as_ptr() as usize).is_multiple_of(64));
  assert!((right_view.as_ptr() as usize).is_multiple_of(64));
  assert!(l2.is_finite() && l2 > 0.0);
  assert!(dot.is_finite());
  assert!(cos.is_finite());

  // Unaligned slice at +4 offset must be rejected by borrow_aligned_vector.
  let mut unaligned = vec![0_u8; 6144 + 64];
  let mis_start = (64 - (unaligned.as_ptr() as usize % 64)) % 64 + 4;
  unaligned[mis_start..mis_start + 6144].copy_from_slice(&left_raw);
  assert!(borrow_aligned_vector(&unaligned[mis_start..mis_start + 6144]).is_err());
  Ok(())
}
