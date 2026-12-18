//! r9k7b: identity reset only touches auto-increment columns in one batch.

use std::time::Instant;

use anydb_base::{ColId, OwnedDatum, SqlType, TimeoutBudget};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, Catalog, ColumnMeta, autoid_key, autoid_table_end, autoid_table_prefix,
  commit_mutation_li,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_mock::MockCluster;
use hio::MockRuntime;

use super::common::{TestResult, backend, seed_parent, table_meta};

fn watermark_key(org: u64, db: u64, table: u64, col: u32) -> Vec<u8> {
  autoid_key(org, db, AUTOID_KIND_COLUMN, table, u64::from(col))
}

async fn read_watermark(
  cluster: &MockCluster,
  key: &[u8],
  budget: TimeoutBudget,
) -> TestResult<Option<Vec<u8>>> {
  Ok(
    Catalog::new(backend(cluster)?)?
      .get_raw(key, budget)
      .await?,
  )
}

async fn autoid_row_cnt(
  cluster: &MockCluster,
  begin: Vec<u8>,
  end: Vec<u8>,
  budget: TimeoutBudget,
) -> TestResult<usize> {
  let kv = backend(cluster)?;
  let ts = kv.tso().await?;
  let rows = kv
    .scan(ScanReq {
      begin,
      end,
      limit: 64,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: true,
      request_source: "test".into(),
      budget,
      now: Instant::now(),
    })
    .await?;
  Ok(rows.len())
}

#[test]
fn r9k7b_restart_identity_without_auto_columns_writes_no_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 80, 81_920, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::empty();
    executor.create_table(&meta, budget).await?;

    let prewrites = cluster.prewrite_call_cnt();
    executor.restart_identity(&meta, budget).await?;
    assert_eq!(
      cluster.prewrite_call_cnt(),
      prewrites,
      "a table without auto-increment columns needs no transaction"
    );
    let rows = autoid_row_cnt(
      &cluster,
      autoid_table_prefix(1, 2, 80),
      autoid_table_end(1, 2, 80),
      budget,
    )
    .await?;
    assert_eq!(rows, 0, "ordinary columns must not own watermarks");
    Ok(())
  })
}

#[test]
fn r9k7b_restart_identity_batches_multiple_auto_columns_in_one_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(false);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 81, 82_944, None);
    meta.identity_col = Some(ColId::new(1));
    let mut serial = ColumnMeta::new(ColId::new(2), "seq_b", SqlType::Int8);
    serial.default_val = Some(OwnedDatum::Text("nextval('seq_b')".into()));
    let mut plain = ColumnMeta::new(ColId::new(3), "plain", SqlType::Int8);
    plain.default_val = Some(OwnedDatum::Text("42".into()));
    meta.column_li = vec![meta.column_li[0].clone(), serial, plain];
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::empty();
    executor.create_table(&meta, budget).await?;

    let key_a = watermark_key(1, 2, 81, 1);
    let key_b = watermark_key(1, 2, 81, 2);
    let kv = backend(&cluster)?;
    commit_mutation_li(
      &kv,
      vec![
        MutationEntry::put(&key_a, &55_i64.to_be_bytes()),
        MutationEntry::put(&key_b, &77_i64.to_be_bytes()),
      ],
      &key_a,
      budget,
      "test",
    )
    .await?;

    let prewrites = cluster.prewrite_call_cnt();
    executor.restart_identity(&meta, budget).await?;
    assert_eq!(
      cluster.prewrite_call_cnt() - prewrites,
      1,
      "every auto-increment watermark must share one commit"
    );
    for key in [&key_a, &key_b] {
      assert_eq!(
        read_watermark(&cluster, key, budget).await?.as_deref(),
        Some(&0_i64.to_be_bytes()[..])
      );
    }
    let plain_key = watermark_key(1, 2, 81, 3);
    assert!(
      read_watermark(&cluster, &plain_key, budget)
        .await?
        .is_none(),
      "a plain default must not create a watermark"
    );
    let rows = autoid_row_cnt(
      &cluster,
      autoid_table_prefix(1, 2, 81),
      autoid_table_end(1, 2, 81),
      budget,
    )
    .await?;
    assert_eq!(rows, 2);
    Ok(())
  })
}

#[test]
fn r9k7b_index_hot_paths_have_no_yield_loop() {
  for source in [
    include_str!("../../src/executor/index.rs"),
    include_str!("../../src/executor/index_online.rs"),
    include_str!("../../src/executor/index_stage.rs"),
  ] {
    assert!(
      !source.contains("yield_now"),
      "production index paths must not retain test yield loops"
    );
  }
}
