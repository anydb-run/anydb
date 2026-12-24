//! Operator unit tests migrated from inline modules in recursive, flat hash join and set-op spill.

use anydb_base::OwnedDatum;
use anydb_exec::{
  Error, FlatHashTable, RecursiveRun, recursive_row_work_mem_byte_for_test, setop_row_li_byte,
  setop_writer_budget,
};

#[test]
fn recursive_state_rejects_budget_overflow_at_exact_boundary() {
  let row = vec![OwnedDatum::Int8(7)];
  let row_byte = recursive_row_work_mem_byte_for_test(&row);
  let two_row_byte = row_byte.saturating_mul(2);
  let mut exact = RecursiveRun::new(1, true, two_row_byte);
  assert!(exact.accept_row(&row).is_ok());
  assert_eq!(exact.retained_byte_for_test(), two_row_byte);
  let mut over = RecursiveRun::new(1, true, two_row_byte.saturating_sub(1));
  assert!(matches!(over.accept_row(&row), Err(Error::WorkMemExceeded)));
}

#[test]
fn recursive_union_dedup_does_not_charge_duplicate_rows() {
  let row = vec![OwnedDatum::Int8(7)];
  let mut run = RecursiveRun::new(1, false, usize::MAX);
  assert!(run.accept_row(&row).is_ok());
  let used = run.retained_byte_for_test();
  assert!(matches!(run.accept_row(&row), Ok(false)));
  assert_eq!(run.retained_byte_for_test(), used);
}

#[test]
fn released_table_peak_after_push_matches_fresh_table() {
  let hashes: Vec<Option<u64>> = (0..200_u64).map(Some).collect();
  let mut table = FlatHashTable::new(0);
  table.push_many(&hashes).unwrap();
  table.release();
  let fresh = FlatHashTable::new(0);
  assert_eq!(
    table.peak_after_push_byte(hashes.len()),
    fresh.peak_after_push_byte(hashes.len())
  );
  assert!(table.peak_after_push_byte(hashes.len()) > table.byte());
}

#[test]
fn flat_hash_table_head_insert_duplicates_and_grow() {
  let mut hashes: Vec<Option<u64>> = Vec::new();
  for k in 0..120_u64 {
    hashes.push(Some(k * 17 + 3));
    if k % 5 == 0 {
      hashes.push(None);
      hashes.push(Some(k * 17 + 3));
    }
  }
  let mut table = FlatHashTable::new(0);
  table.push_many(&hashes).unwrap();
  assert!(table.byte() > 0);
  assert!(table.peak_after_push_byte(64) >= table.byte());
  // Releasing keeps peak estimate aligned with a fresh empty table.
  table.release();
  let fresh = FlatHashTable::new(0);
  assert_eq!(table.peak_after_push_byte(200), fresh.peak_after_push_byte(200));
}

#[test]
fn seed_rows_and_capacity_share_the_writer_budget() {
  let row_li = vec![vec![OwnedDatum::Int8(1)]];
  let retained = setop_row_li_byte(&row_li, 16);
  assert!(retained > 0);
  assert_eq!(setop_writer_budget(1_024, retained), 1_024 - retained);
  assert_eq!(setop_writer_budget(1_024, 4_096), 1);
}

#[test]
fn flat_hash_table_high32_tag_separates_low32_collisions_and_survives_grow() {
  // Two hashes sharing the exact same low-32 bits but distinct high-32 tags must
  // never coalesce onto the same chain.
  let h_low_a = (0x1111_2222_u64 << 32) | 0x0000_0005_u64;
  let h_low_b = (0x3333_4444_u64 << 32) | 0x0000_0005_u64;
  // Two hashes sharing the same high-32 tag and low-6 slot bits (mask=63),
  // but differing in bit 6 (mask=127 after grow), must both remain reachable after grow.
  let h_hi_a = (0xAAAA_BBBB_u64 << 32) | 0x0000_0007_u64;
  let h_hi_b = (0xAAAA_BBBB_u64 << 32) | 0x0000_0047_u64;

  let mut hashes: Vec<Option<u64>> = vec![Some(h_low_a), Some(h_low_b), Some(h_hi_a), Some(h_hi_b)];
  for i in 0..80_u64 {
    hashes.push(Some(((i + 1) << 32) | (i + 100)));
  }

  let mut table = FlatHashTable::new(0);
  table.push_many(&hashes).unwrap();

  let row_a = table.lookup(h_low_a).expect("h_low_a");
  let row_b = table.lookup(h_low_b).expect("h_low_b");
  assert_eq!(row_a, 0);
  assert_eq!(row_b, 1);
  assert_eq!(table.next(row_a), u32::MAX);
  assert_eq!(table.next(row_b), u32::MAX);

  assert_eq!(table.lookup(h_hi_a), Some(2));
  assert_eq!(table.lookup(h_hi_b), Some(3));
  for i in 0..80_u64 {
    let h = ((i + 1) << 32) | (i + 100);
    assert_eq!(table.lookup(h), Some((i + 4) as u32));
  }
  assert_eq!(table.lookup((0xDEAD_BEEF_u64 << 32) | 0x0000_0005_u64), None);
}
