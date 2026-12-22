//! Parallel hash join Grace state regression migrated from inline module.

use std::{
  env,
  error::Error as StdError,
  fs,
  process,
  result::Result as StdResult,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataChunk, ExecContext, HashJoinExec, JoinKind, RemoteJoinConfig, ScalarExpr,
};
use anydb_kv_mock::spi::ScopedMemKvStore;
use anydb_sql_dialect::{NoSysView, PgDialect};

type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

fn test_row(key: i64, value: i64) -> Vec<OwnedDatum> {
  vec![OwnedDatum::Int8(key), OwnedDatum::Int8(value)]
}

#[test]
fn broadcast_full_grace_marks_global_matched_bits() -> StdResult<(), Box<dyn StdError>> {
  let rt = hio::Runtime::new()?;
  rt.block_on(async {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let dir = env::temp_dir().join(format!(
      "anydb-parallel-grace-{}-{nanos}",
      process::id()
    ));
    fs::create_dir_all(&dir)?;
    let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_spill_dir(dir.clone());
    let config = RemoteJoinConfig {
      build_ty: vec![SqlType::Int8, SqlType::Int8],
      probe_ty: vec![SqlType::Int8, SqlType::Int8],
      build_key_li: vec![ScalarExpr::Col(0)],
      probe_key_li: vec![ScalarExpr::Col(0)],
      kind: JoinKind::Full,
      out_ty: vec![SqlType::Int8; 4],
      residual: None,
      collation_is_binary: true,
      budget: 1,
      build_out_col_li: None,
      suppress_unmatched_build: true,
    };
    let mut join = HashJoinExec::<ScopedMemKvStore>::remote_new(config);
    join.remote_begin()?;
    let build = DataChunk::from_owned_row_li(
      vec![SqlType::Int8, SqlType::Int8],
      vec![test_row(1, 10), test_row(2, 20)],
    )?;
    join.remote_build_chunk(build, &mut ctx).await?;
    join.remote_build_finish(&mut ctx).await?;
    assert!(join.grace_active_for_test());
    let probe = DataChunk::from_owned_row_li(
      vec![SqlType::Int8, SqlType::Int8],
      vec![test_row(1, 100)],
    )?;
    join.remote_probe_begin(probe, &mut ctx).await?;
    while join.remote_probe_next(&mut ctx).await?.is_some() {}
    join.remote_probe_finish_start(&mut ctx).await?;
    while join.remote_probe_finish_next(&mut ctx).await?.is_some() {}
    let bits = join.remote_matched_bits();
    assert_eq!(bits.first().copied().unwrap_or(0) & 0b11, 0b01);
    let _ = fs::remove_dir_all(dir);
    Ok(())
  })
}
