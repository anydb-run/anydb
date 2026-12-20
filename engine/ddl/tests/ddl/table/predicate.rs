//! Index predicate column-id stability and shared handle-column tests.

use anydb_base::{ColId, IndexId, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor};
use anydb_index::{EXPR_MAGIC, EXPR_VERSION};
use anydb_kv_mock::MockCluster;
use hio::MockRuntime;

use super::super::common::{TestResult, abort_token, backend, call, seed_parent, table_meta};

#[test]
fn drop_column_keeps_index_predicate_column_ids_after_prefix_drop() -> TestResult {
  fn pred_bytes(col: u32) -> Vec<u8> {
    let mut raw = Vec::new();
    raw.extend_from_slice(&EXPR_MAGIC.to_le_bytes());
    raw.push(EXPR_VERSION);
    raw.extend_from_slice(&3_u32.to_le_bytes());
    raw.extend_from_slice(&0_u32.to_le_bytes());
    raw.push(17);
    raw.extend_from_slice(&col.to_le_bytes());
    raw.push(8);
    raw.extend_from_slice(&0_i64.to_le_bytes());
    raw.push(20);
    raw.push(15);
    raw.extend_from_slice(&0_u32.to_le_bytes());
    raw.extend_from_slice(&1_u32.to_le_bytes());
    raw.extend_from_slice(&2_u32.to_le_bytes());
    raw
  }
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 22, 9220, None);
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "b", SqlType::Int8),
      ColumnMeta::new(ColId::new(4), "c", SqlType::Int8),
    ];
    let mut index = IndexMeta::new(
      IndexId::new(6),
      "pred_idx",
      FIRST_USER_OID + 22,
      vec![ColId::new(1)],
    );
    index.pred_raw = Some(pred_bytes(3));
    meta.index_li.push(index);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .drop_column(&meta, ColId::new(2), call(&abort))
      .await?;
    // The predicate reads `b`, so dropping the unrelated trailing `c` must be
    // allowed after the prefix column `a` is gone.
    let report = executor
      .drop_column(&report.meta, ColId::new(4), call(&abort))
      .await?;
    let err = executor
      .drop_column(&report.meta, ColId::new(3), call(&abort))
      .await
      .err()
      .ok_or("dropping a predicate column must be rejected")?;
    assert_eq!(err.sqlstate(), "42P17");
    Ok(())
  })
}

#[test]
fn r10p23_handle_col_is_shared_across_crates() {
  use anydb_base::{ColId, IndexId};
  use anydb_catalog::{ColumnMeta, IndexMeta, TableMeta};

  let mut meta: TableMeta = table_meta(1, 4, 1024, None);
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "dropped", SqlType::Text),
    ColumnMeta::new(ColId::new(2), "key", SqlType::Int8),
  ];
  meta.column_li[0].dropped = true;
  let mut index = IndexMeta::new(IndexId::new(1), "uq", 50_001, vec![ColId::new(2)]);
  index.unique = true;
  meta.index_li.push(index);
  assert_eq!(anydb_catalog::handle_col(&meta), ColId::new(2));
  assert_eq!(anydb_ddl::handle_col(&meta), ColId::new(2));
}
