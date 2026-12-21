//! Runtime filter budget tests migrated from inline modules.

use core::mem::size_of;

use anydb_base::{Datum, OwnedDatum, SqlType};
use anydb_exec::{
  DataChunk, FilterBuildCfg, MAX_BLOOM_KEY_CNT, NumericHash, RuntimeFilter,
  filter_build_peak_byte,
};

#[test]
fn bf8_columnar_budget_counts_growth_and_scratch() -> anydb_exec::Result<()> {
  let row_cnt = MAX_BLOOM_KEY_CNT.saturating_add(1);
  let row_li: Vec<_> = (0..row_cnt)
    .map(|value| vec![OwnedDatum::Int8(value as i64)])
    .collect();
  let chunk = DataChunk::from_row_iter(vec![SqlType::Int8], row_li)?;
  let cfg = FilterBuildCfg {
    ty: SqlType::Int8,
    collation_is_binary: true,
    exact_int_hash: true,
    build_has_null: false,
    budget_byte: row_cnt.saturating_mul(size_of::<u64>()),
  };
  let filter = RuntimeFilter::build_from_col_chunks(&[chunk], 0, cfg)?;
  assert!(!filter.is_enabled());
  Ok(())
}

#[test]
fn bf8_budget_includes_hash_vector_and_build_scratch() {
  let key_cnt = MAX_BLOOM_KEY_CNT.saturating_add(1);
  let hash_byte = key_cnt.saturating_mul(size_of::<u64>());
  let peak = filter_build_peak_byte(key_cnt, key_cnt).expect("bf8 peak");
  assert!(peak > hash_byte);
  let values: Vec<i64> = (0..key_cnt as i64).collect();
  let filter = RuntimeFilter::build_mode_budget(
    values.iter().map(|&value| Datum::Int8(value)),
    SqlType::Int8,
    false,
    NumericHash::ExactInt,
    hash_byte,
  )
  .expect("budget build");
  assert!(!filter.is_enabled());
}
