//! Cross-database GC task identity isolation.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::{
  ColId, DatabaseId, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta, db_key, schema_key,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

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

impl From<anydb_ddl::Error> for TestError {
  fn from(value: anydb_ddl::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_catalog::Error> for TestError {
  fn from(value: anydb_catalog::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_kv::KvError> for TestError {
  fn from(value: anydb_kv::KvError) -> Self {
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

#[test]
fn cross_database_gc_tasks_do_not_collide() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let db2 = DatabaseId::new(DB_ID + 1);
    catalog
      .put_raw(&db_key(1, db2.get()), b"db", budget)
      .await?;
    catalog
      .put_raw(&schema_key(1, db2.get(), SCHEMA_ID), b"schema", budget)
      .await?;

    let meta_a = table_meta(1, 10, 2048);
    let mut meta_b = table_meta(1, 11, 2049);
    meta_b.db_id = db2;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta_a, budget).await?;
    executor.create_table(&meta_b, budget).await?;
    let out_a = executor.truncate_table(&meta_a, budget).await?;
    let out_b = executor.drop_table(&meta_b, budget).await?;

    assert!(out_a.gc_task_id.is_some());
    assert!(out_b.gc_task_id.is_some());
    assert_ne!(out_a.gc_task_id, out_b.gc_task_id);
    assert_eq!(executor.gc_pending_li(budget).await?.len(), 2);
    Ok(())
  })
}
