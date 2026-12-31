//! Column state chains resume from an intermediate phase after a crash.

use anydb_base::{ColId, TimeoutBudget};
use anydb_catalog::{ColumnMeta, SchemaState, TableMeta};
use anydb_ddl::{
  AddColumnJobReq, AddColumnJobSpec, AddColumnMode, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob,
  DdlJobState, DdlKind, load_table,
};
use anydb_spi_type::SqlType;
use hio::MockRuntime;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestResult, abort_token, backend, call, seed_parent, table_meta,
};

async fn reload(cluster: &TestCluster, id: u64) -> TestResult<TableMeta> {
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
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 60, 61_440);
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

    // Guessing a retry without a matching durable job must fail with conflict.
    let current = reload(&cluster, 60).await?;
    let abort = abort_token();
    let unowned_err = executor
      .add_column(&current, column.clone(), false, ColId::new(1), call(&abort))
      .await
      .err()
      .ok_or("expected conflict when resuming without durable job id")?;
    assert!(
      unowned_err.to_string().contains("unpublished") || unowned_err.to_string().contains("job")
    );

    // Persisting the owning durable job allows explicit task-id resumption
    // reading only the job's own parameters.
    let mut job = DdlJob::new(9001, 1, DB_ID, SCHEMA_ID, 60, DdlKind::AddColumn);
    job.state = DdlJobState::Running;
    job.set_add_column_spec(&AddColumnJobSpec {
      job_id: 9001,
      table_version: current.table_version,
      column: column.clone(),
      mode: AddColumnMode::MetadataOnly,
      handle_col: ColId::new(1),
      cursor: Vec::new(),
      applied_n: 0,
    })?;
    let lease = executor
      .queue()
      .try_table_lease(1, DB_ID, 60, TimeoutBudget::empty())
      .await?
      .ok_or("table lease unavailable")?;
    executor
      .queue()
      .submit(&job, &lease, TimeoutBudget::empty())
      .await?;
    executor
      .queue()
      .release_table(&lease, TimeoutBudget::empty())
      .await?;
    drop(lease);

    // A heterogeneous definition under the same job id must be rejected.
    let bad_col = ColumnMeta::new(ColId::new(3), "qty", SqlType::Text);
    let conflict_err = executor
      .add_column_job(
        &current,
        AddColumnJobReq {
          task_id: Some(9001),
          column: bad_col,
          mode: AddColumnMode::MetadataOnly,
          handle_col: ColId::new(1),
        },
        call(&abort),
      )
      .await
      .err()
      .ok_or("expected conflict on heterogeneous definition")?;
    assert!(
      conflict_err.to_string().contains("conflicts"),
      "unexpected conflict error: {conflict_err}"
    );

    let report = executor
      .resume_add_column_job(&current, 9001, call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![SchemaState::WriteReorg, SchemaState::Public]
    );
    assert_eq!(
      report.meta.column(ColId::new(3)).map(|column| column.state),
      Some(SchemaState::Public)
    );
    // Replaying a completed job id is idempotent.
    let replay = executor
      .resume_add_column_job(&report.meta, 9001, call(&abort))
      .await?;
    assert!(replay.state_li.is_empty());
    assert_eq!(
      replay.meta.column(ColId::new(3)).map(|column| column.state),
      Some(SchemaState::Public)
    );
    Ok(())
  }))
}

#[test]
fn drop_column_resumes_from_a_persisted_write_only_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 61, 62_464);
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
  }))
}
