//! Column state chains resume from an intermediate phase after a crash.

use anydb_base::{ColId, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, SchemaState, TableMeta};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, load_table};
use anydb_kv_mock::MockCluster;
use hio::MockRuntime;

use super::common::{
  DB_ID, SCHEMA_ID, TestResult, abort_token, backend, call, seed_parent, table_meta,
};

async fn reload(cluster: &MockCluster, id: u64) -> TestResult<TableMeta> {
  Ok(
    load_table(
      &backend(cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      id,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?,
  )
}

#[test]
fn add_column_resumes_from_a_persisted_write_only_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 60, 61_440, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut mid = reload(&cluster, 60).await?;

    // Persist the state a builder leaves behind when it crashes between the
    // delete-only and write-only phases.
    let column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    mid.column_li.push(ColumnMeta {
      state: SchemaState::WriteOnly,
      ..column.clone()
    });
    executor.alter_table(&mid, TimeoutBudget::empty()).await?;

    let current = reload(&cluster, 60).await?;
    let abort = abort_token();
    let report = executor
      .add_column(&current, column, false, ColId::new(1), call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![SchemaState::WriteReorg, SchemaState::Public]
    );
    assert_eq!(
      report.meta.column(ColId::new(3)).map(|column| column.state),
      Some(SchemaState::Public)
    );
    Ok(())
  })
}

#[test]
fn drop_column_resumes_from_a_persisted_write_only_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 61, 62_464, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut mid = reload(&cluster, 61).await?;

    // A drop that crashed after its first reverse transition.
    let column = mid
      .column_li
      .iter_mut()
      .find(|column| column.col_id == ColId::new(2))
      .ok_or("missing column")?;
    column.state = SchemaState::WriteOnly;
    executor.alter_table(&mid, TimeoutBudget::empty()).await?;

    let current = reload(&cluster, 61).await?;
    let abort = abort_token();
    let report = executor
      .drop_column(&current, ColId::new(2), call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![SchemaState::DeleteOnly, SchemaState::Absent]
    );
    let column = report
      .meta
      .column(ColId::new(2))
      .ok_or("column slot disappeared")?;
    assert!(column.dropped);
    assert_eq!(column.state, SchemaState::Absent);
    Ok(())
  })
}
