//! Column state chains resume from an intermediate phase after a crash.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::{
  ColId, DatabaseId, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, Error as CatalogError, FIRST_USER_OID, ReplicaIdentity, SchemaState,
  TableMeta, db_key, schema_key,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, load_table};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

/// Database every fixture table belongs to.
const DB_ID: u64 = 2;
/// Schema every fixture table belongs to.
const SCHEMA_ID: u64 = 3;

/// Concrete test failure without a dynamic error object.
#[derive(Debug)]
struct TestError(String);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl From<&str> for TestError {
  fn from(value: &str) -> Self {
    Self(value.to_owned())
  }
}

impl From<DdlError> for TestError {
  fn from(value: DdlError) -> Self {
    Self(value.to_string())
  }
}

impl From<CatalogError> for TestError {
  fn from(value: CatalogError) -> Self {
    Self(value.to_string())
  }
}

impl From<KvError> for TestError {
  fn from(value: KvError) -> Self {
    Self(value.to_string())
  }
}

impl From<IoError> for TestError {
  fn from(value: IoError) -> Self {
    Self(value.to_string())
  }
}

type TestResult = Result<(), TestError>;

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, TestError> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

fn abort_token() -> AbortToken {
  AbortSource::new().token()
}

async fn seed_parent(cluster: &MockCluster, tenant: u64) -> TestResult {
  let catalog = Catalog::new(backend(cluster)?)?;
  let budget = TimeoutBudget::empty();
  catalog
    .put_raw(&db_key(tenant, DB_ID), b"db", budget)
    .await?;
  catalog
    .put_raw(&schema_key(tenant, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;
  Ok(())
}

fn table_meta(tenant: u64, table_id: u64, phys: i64) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(tenant),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(u32::MAX),
    phys_table_id: phys,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn call(abort: &AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

#[test]
fn add_column_resumes_from_a_persisted_write_only_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 60, 61_440);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      60,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;

    // Persist the state a builder leaves behind when it crashes between the
    // delete-only and write-only phases.
    let column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    let mut mid = loaded.clone();
    mid.column_li.push(ColumnMeta {
      state: SchemaState::WriteOnly,
      ..column.clone()
    });
    executor.alter_table(&mid, TimeoutBudget::empty()).await?;

    let current = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      60,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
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
    let meta = table_meta(1, 61, 62_464);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      61,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;

    // A drop that crashed after its first reverse transition.
    let mut mid = loaded.clone();
    if let Some(column) = mid
      .column_li
      .iter_mut()
      .find(|column| column.col_id == ColId::new(2))
    {
      column.state = SchemaState::WriteOnly;
    }
    executor.alter_table(&mid, TimeoutBudget::empty()).await?;

    let current = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      61,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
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
