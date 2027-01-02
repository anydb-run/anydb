//! Total order and watermark release of the resolved reorder heap.

use core::iter::from_fn;

use anydb_cdc::{ResolvedHeap, Result};

/// Payload deliberately without `Eq` or `Ord`; the heap must not require them.
struct Payload(u32);

#[test]
fn entry_pops_in_commit_start_and_insertion_order() -> Result<()> {
  let mut heap = ResolvedHeap::new();
  heap.try_push(30, 1, "c")?;
  heap.try_push(10, 2, "a2")?;
  heap.try_push(10, 1, "a1")?;
  heap.try_push(20, 9, "b")?;

  let mut order = Vec::new();
  while let Some(entry) = heap.pop() {
    order.push((entry.commit_ts, entry.start_ts, entry.item));
  }
  assert_eq!(
    order,
    vec![(10, 1, "a1"), (10, 2, "a2"), (20, 9, "b"), (30, 1, "c")]
  );
  assert!(heap.is_empty());
  Ok(())
}

#[test]
fn only_entry_below_the_watermark_is_released() -> Result<()> {
  let mut heap = ResolvedHeap::new();
  heap.try_push(10, 1, Payload(1))?;
  heap.try_push(20, 1, Payload(2))?;

  assert_eq!(heap.peek_commit_ts(), Some(10));
  assert!(heap.pop_ready(9).is_none());
  assert_eq!(heap.pop_ready(10).map(|entry| entry.item.0), Some(1));
  assert_eq!(heap.peek_commit_ts(), Some(20));
  assert_eq!(heap.len(), 1);
  assert_eq!(heap.pop_ready(20).map(|entry| entry.item.0), Some(2));
  assert!(heap.is_empty());
  Ok(())
}

#[test]
fn insertion_sequence_breaks_tie_within_one_transaction() -> Result<()> {
  let mut heap = ResolvedHeap::new();
  heap.try_push(7, 3, 0_u32)?;
  heap.try_push(7, 3, 1_u32)?;
  heap.try_push(7, 3, 2_u32)?;
  let seq_li: Vec<u64> = from_fn(|| heap.pop()).map(|entry| entry.seq).collect();
  assert_eq!(seq_li, vec![0, 1, 2]);
  Ok(())
}
