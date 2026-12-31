//! Zero-heap-allocation verification for HNSW production SIMD byte-distance kernels.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  error,
};

use anydb_index::{Error, VectorMetric, decode_node_layers, encode_node_layers, encode_vector};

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

fn scalar_ref_l2(left: &[f32], right: &[f32]) -> f64 {
  left
    .iter()
    .zip(right)
    .map(|(&a, &b)| {
      let d = f64::from(a - b);
      d * d
    })
    .sum()
}

#[test]
fn sf16_zero_copy_distance_bytes_performs_zero_heap_allocations()
-> Result<(), Box<dyn error::Error>> {
  let left: Vec<f32> = (0..1536).map(|i| ((i % 29) as f32) * 0.125 - 1.5).collect();
  let right: Vec<f32> = (0..1536).map(|i| ((i % 31) as f32) * 0.25 - 2.0).collect();
  let right_raw = encode_vector(&right)?;
  assert_eq!(right_raw.len(), 6144);

  // Also test an unaligned byte slice (+1 byte offset) so both direct-borrow
  // and unaligned byte-pair SIMD paths stay covered under zero-allocation checks.
  let mut unaligned = vec![0_u8; 6144 + 8];
  let mis_start = (4 - (unaligned.as_ptr() as usize % 4)) % 4 + 1;
  let unaligned_right = &mut unaligned[mis_start..mis_start + 6144];
  unaligned_right.copy_from_slice(&right_raw);

  ALLOC_N.with(|count| count.set(0));
  COUNTING.with(|counting| counting.set(true));

  let l2_aligned = VectorMetric::L2.distance_bytes(&left, &right_raw)?;
  let l2_unaligned = VectorMetric::L2.distance_bytes(&left, unaligned_right)?;
  let dot = VectorMetric::InnerProduct.distance_bytes(&left, &right_raw)?;
  let cos = VectorMetric::Cosine.distance_bytes(&left, &right_raw)?;
  let cos_unaligned = VectorMetric::Cosine.distance_bytes(&left, unaligned_right)?;

  COUNTING.with(|counting| counting.set(false));
  let alloc_n = ALLOC_N.with(Cell::get);

  assert_eq!(
    alloc_n, 0,
    "VectorMetric::distance_bytes must perform 0 heap allocations for both aligned and unaligned KV payloads"
  );
  let ref_l2 = scalar_ref_l2(&left, &right);
  assert!((l2_aligned - ref_l2).abs() < 1e-1);
  assert!((l2_aligned - l2_unaligned).abs() < 1e-4);
  assert!((cos - cos_unaligned).abs() < 1e-6);
  assert!(dot.is_finite());
  assert!(cos.is_finite());

  // Dimension mismatch and non-finite inputs are rejected explicitly without
  // masquerading as zero-vector NaN.
  for metric in [
    VectorMetric::L2,
    VectorMetric::Cosine,
    VectorMetric::InnerProduct,
  ] {
    assert!(matches!(
      metric.distance_bytes(&left[..8], &right_raw),
      Err(Error::InvalidVector)
    ));
  }
  let zero_raw = encode_vector(&[0.0_f32; 1536])?;
  assert!(
    VectorMetric::Cosine
      .distance_bytes(&left, &zero_raw)?
      .is_nan()
  );
  let bad = [f32::NAN, 1.0];
  assert!(matches!(
    VectorMetric::L2.distance_bytes(&bad, &right_raw[..8]),
    Err(Error::InvalidVector)
  ));
  Ok(())
}

#[test]
fn df1_39_encode_node_layers_performs_single_output_allocation() -> Result<(), Box<dyn error::Error>>
{
  let l0 = [15_u64, 3, 1, 7, 3];
  let l1 = [14_u64, 2, 6];
  let l2 = [12_u64, 4];
  let l3 = [8_u64];

  ALLOC_N.with(|count| count.set(0));
  COUNTING.with(|counting| counting.set(true));
  let encoded = encode_node_layers(false, &[&l0, &l1, &l2, &l3]);
  COUNTING.with(|counting| counting.set(false));
  let alloc_n = ALLOC_N.with(Cell::get);

  let raw = encoded?;
  assert_eq!(
    alloc_n, 1,
    "encode_node_layers must perform only 1 heap allocation for the final buffer"
  );
  let decoded = decode_node_layers(&raw)?;
  assert!(!decoded.tombstone);
  assert_eq!(
    decoded.layer_li,
    vec![vec![1, 3, 7, 15], vec![2, 6, 14], vec![4, 12], vec![8]]
  );
  Ok(())
}
