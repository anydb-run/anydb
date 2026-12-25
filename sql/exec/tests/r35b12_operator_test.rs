//! Operator unit tests migrated from inline modules in recursive, flat hash join and set-op spill.

use std::{
  env, fs,
  iter::once,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, FlatHashTable, HioSpillDevice, PhysExec, RecursiveRun, SetOpExec,
  SpillBackend, SpillManager, ValuesExec, recursive_row_work_mem_byte_for_test,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::SetOpKind;
use hio::Runtime;

#[test]
fn recursive_state_rejects_budget_overflow_at_exact_boundary() {
  let row = vec![OwnedDatum::Int8(7)];
  let row_byte = recursive_row_work_mem_byte_for_test(&row);
  let two_row_byte = row_byte.saturating_mul(2);
  let mut exact = RecursiveRun::new(1, true, two_row_byte);
  assert!(matches!(exact.accept_row(&row), Ok(true)));
  assert_eq!(exact.retained_byte_for_test(), two_row_byte);
  let mut over = RecursiveRun::new(1, true, two_row_byte.saturating_sub(1));
  assert!(matches!(over.accept_row(&row), Err(Error::WorkMemExceeded)));
}

#[test]
fn recursive_union_dedup_does_not_charge_duplicate_rows() {
  let row = vec![OwnedDatum::Int8(7)];
  let mut run = RecursiveRun::new(1, false, usize::MAX);
  assert!(matches!(run.accept_row(&row), Ok(true)));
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
  assert_eq!(
    table.peak_after_push_byte(200),
    fresh.peak_after_push_byte(200)
  );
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
  assert_eq!(
    table.lookup((0xDEAD_BEEF_u64 << 32) | 0x0000_0005_u64),
    None
  );
}

struct SpillTempDir(PathBuf);

impl SpillTempDir {
  fn new(tag: &str) -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r35b12-{tag}-{}-{nanos}", process::id()));
    let _ = fs::create_dir_all(&path);
    Self(path)
  }

  fn spill(&self, work_mem: usize) -> SpillManager<SpillBackend> {
    SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(&self.0)), work_mem)
  }
}

impl Drop for SpillTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn set_op_distinct_and_all_with_tight_budget_spill_and_dedup_accurately() {
  let rt = Runtime::new().expect("hio runtime");
  let dir = SpillTempDir::new("setop");
  let schema = vec![SqlType::Int8, SqlType::Text];
  let pad = "p".repeat(128);
  let mut left_rows: Vec<DataRow> = Vec::new();
  let mut right_rows: Vec<DataRow> = Vec::new();
  for k in 0..80_i64 {
    let txt = format!("{k:03}-{pad}");
    left_rows.push(vec![
      OwnedDatum::Int8(k),
      OwnedDatum::Text(txt.clone().into()),
    ]);
    if k % 3 == 0 {
      // Duplicate left rows must dedup properly under DISTINCT and track counts under ALL.
      left_rows.push(vec![
        OwnedDatum::Int8(k),
        OwnedDatum::Text(txt.clone().into()),
      ]);
    }
    if k % 2 == 0 {
      right_rows.push(vec![
        OwnedDatum::Int8(k),
        OwnedDatum::Text(txt.clone().into()),
      ]);
      if k % 6 == 0 {
        right_rows.push(vec![OwnedDatum::Int8(k), OwnedDatum::Text(txt.into())]);
      }
    }
  }
  // Include NULL keys in both sides to cover null-equality semantics in set ops.
  left_rows.push(vec![OwnedDatum::Null, OwnedDatum::Text(pad.clone().into())]);
  left_rows.push(vec![OwnedDatum::Null, OwnedDatum::Text(pad.clone().into())]);
  right_rows.push(vec![OwnedDatum::Null, OwnedDatum::Text(pad.clone().into())]);

  let run_case = |kind: SetOpKind, all: bool, work_mem: usize| -> Vec<Option<i64>> {
    rt.block_on(async {
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
          .with_work_mem(work_mem);
      let left = Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        left_rows.clone(),
      )));
      let right = Box::new(PhysExec::Values(ValuesExec::new(
        schema.clone(),
        right_rows.clone(),
      )));
      let exec = SetOpExec::new(left, right, kind, all, schema.clone())
        .with_work_mem(work_mem)
        .with_spill(dir.spill(work_mem));
      let mut phys = PhysExec::SetOp(Box::new(exec));
      let mut keys = Vec::new();
      while let Some(chunk) = phys.next_chunk(&mut ctx).await.expect("setop chunk") {
        for r in 0..chunk.row_len() {
          let row = chunk.row(r).expect("row");
          let key = match row.first() {
            Some(OwnedDatum::Int8(v)) => Some(*v),
            Some(OwnedDatum::Null) => None,
            other => panic!("unexpected datum {other:?}"),
          };
          keys.push(key);
        }
      }
      keys.sort_unstable();
      keys
    })
  };

  // Both resident (8 MiB) and spilled (512 B) paths must match exact SQL set semantics.
  for budget in [8 * 1024 * 1024, 512] {
    let expected_intersect: Vec<Option<i64>> = once(None)
      .chain((0..80_i64).filter(|k| k % 2 == 0).map(Some))
      .collect();
    assert_eq!(
      run_case(SetOpKind::Intersect, false, budget),
      expected_intersect
    );

    let expected_except: Vec<Option<i64>> = (0..80_i64).filter(|k| k % 2 != 0).map(Some).collect();
    assert_eq!(run_case(SetOpKind::Except, false, budget), expected_except);

    let mut expected_intersect_all: Vec<Option<i64>> = vec![None];
    for k in (0..80_i64).filter(|k| k % 2 == 0) {
      let l_cnt = if k % 3 == 0 { 2 } else { 1 };
      let r_cnt = if k % 6 == 0 { 2 } else { 1 };
      for _ in 0..l_cnt.min(r_cnt) {
        expected_intersect_all.push(Some(k));
      }
    }
    expected_intersect_all.sort_unstable();
    assert_eq!(
      run_case(SetOpKind::Intersect, true, budget),
      expected_intersect_all
    );

    let mut expected_except_all: Vec<Option<i64>> = vec![None];
    for k in 0..80_i64 {
      let l_cnt: usize = if k % 3 == 0 { 2 } else { 1 };
      let r_cnt: usize = if k % 2 == 0 {
        if k % 6 == 0 { 2 } else { 1 }
      } else {
        0
      };
      for _ in 0..l_cnt.saturating_sub(r_cnt) {
        expected_except_all.push(Some(k));
      }
    }
    expected_except_all.sort_unstable();
    assert_eq!(
      run_case(SetOpKind::Except, true, budget),
      expected_except_all
    );
  }
}
