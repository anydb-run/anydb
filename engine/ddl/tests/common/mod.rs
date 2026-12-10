//! Shared fixtures of the DDL integration tests.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::{
  ColId, DatabaseId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, Error as CatalogError, FIRST_USER_OID, ReplicaIdentity, TableMeta, db_key,
  schema_key,
};
use anydb_ddl::Error as DdlError;
use anydb_index::Error as IndexError;
use anydb_kv::{KvError};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Error as StoreError, SqlTxn, SqlTxnCfg};
use hio_sync::{AbortSource, AbortToken};

/// Database every fixture table belongs to.
pub const DB_ID: u64 = 2;
/// Schema every fixture table belongs to.
pub const SCHEMA_ID: u64 = 3;

/// Concrete test failure without a dynamic error object.
#[derive(Debug)]
pub struct TestError(String);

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

impl From<String> for TestError {
  fn from(value: String) -> Self {
    Self(value)
  }
}

impl From<DdlError> for TestError {
  fn from(value: DdlError) -> Self {
    Self(value.to_string())
  }
}

impl From<StoreError> for TestError {
  fn from(value: StoreError) -> Self {
    Self(value.to_string())
  }
}

impl From<KvError> for TestError {
  fn from(value: KvError) -> Self {
    Self(value.to_string())
  }
}

impl From<CatalogError> for TestError {
  fn from(value: CatalogError) -> Self {
    Self(value.to_string())
  }
}

impl From<IndexError> for TestError {
  fn from(value: IndexError) -> Self {
    Self(value.to_string())
  }
}

impl From<IoError> for TestError {
  fn from(value: IoError) -> Self {
    Self(value.to_string())
  }
}

/// Result alias used by every integration test.
pub type TestResult = Result<(), TestError>;

/// Fresh never-aborted token for one test.
pub fn abort_token() -> AbortToken {
  AbortSource::new().token()
}

/// Descriptor shared by most fixtures.
pub fn table_meta(tenant: u64, table_id: u64, phys: i64, scope: Option<u64>) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(tenant),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(u32::MAX),
    phys_table_id: phys,
    scope_id: scope.map(ScopeId::new),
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

/// One row with an `alpha` name.
pub fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

/// One row with the requested handle and name.
pub fn row_n(handle: i64, name: &'static str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

/// Starts one mock transaction.
pub async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, TestError> {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      SqlTxnCfg::new(),
    )
    .await?,
  )
}

/// Builds one mock storage client.
pub fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, TestError> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

/// Publishes the parent database and schema rows of one tenant.
///
/// The executor locks both rows when it creates a table, so every fixture must
/// make them visible first.
pub async fn seed_parent(cluster: &MockCluster, tenant: u64) -> TestResult {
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
