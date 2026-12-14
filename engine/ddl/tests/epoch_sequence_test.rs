//! Cluster-global schema epoch regressions: DDL of different tenants
//! continues one sequence, and the convergence wait compares the bare epoch.

use core::fmt;
use std::{
  io::Error as IoError,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, DatabaseId, LeaseOwnerId, NodeId, RoleId, SchemaId, SqlType, TableId, TenantId,
  TierPolicy, TimeoutBudget, Tso,
};
use anydb_catalog::{
  Catalog, ColumnMeta, Error as CatalogError, FIRST_USER_OID, NodeLease, ReplicaIdentity,
  SchemaVer, db_key, node_lease_key, schema_epoch_key, schema_key, schema_ver_key,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, SchemaEpoch};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::{MockRuntime, time::sleep};
use hio_sync::AbortSource;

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

/// Publishes the parent database and schema rows of one tenant.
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

/// Descriptor of one fixture table owned by `tenant`.
fn table_meta(tenant: u64, table_id: u64, phys: i64) -> anydb_catalog::TableMeta {
  anydb_catalog::TableMeta {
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

/// Reads and decodes one schema version row through the catalog.
async fn ver_row(
  catalog: &Catalog<MockTiKvClient>,
  key: &[u8],
  budget: TimeoutBudget,
) -> Result<SchemaVer, TestError> {
  let raw = catalog
    .get_raw(key, budget)
    .await?
    .ok_or("schema version row is missing")?;
  Ok(SchemaVer::decode(&raw)?)
}

#[test]
fn ddl_publishes_one_cluster_epoch_across_tenants() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_parent(&cluster, 2).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;

    executor
      .create_table(&table_meta(1, 4, 1024), budget)
      .await?;
    let epoch_a = ver_row(&catalog, &schema_epoch_key(), budget).await?;
    let ver_a = ver_row(&catalog, &schema_ver_key(1, DB_ID), budget).await?;
    assert_eq!(epoch_a.version, 1);
    assert_eq!(
      ver_a.version, epoch_a.version,
      "the per-database row mirrors the cluster epoch"
    );

    // A second tenant publishes through the same cluster row: its own version
    // row continues the global sequence instead of restarting at one, so the
    // two changes can never share an epoch number.
    executor
      .create_table(&table_meta(2, 5, 1025), budget)
      .await?;
    let epoch_b = ver_row(&catalog, &schema_epoch_key(), budget).await?;
    let ver_b = ver_row(&catalog, &schema_ver_key(2, DB_ID), budget).await?;
    assert!(
      epoch_b.version > epoch_a.version,
      "the cluster epoch must advance across tenants"
    );
    assert_eq!(
      ver_b.version, epoch_b.version,
      "the second database row mirrors the same cluster epoch"
    );
    Ok(())
  })
}

#[test]
fn barrier_compares_only_the_cluster_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let lagging = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new([9; 16]),
      expire_ts_ms: u64::MAX,
      applied_schema_ver: 4,
      oldest_active_start_ts: 0,
    };
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);

    // The change was published for a foreign tenant and database; the tenant
    // and database fields are diagnostics and the wait compares the bare
    // cluster epoch with the reported watermark.
    let fence = SchemaEpoch {
      tenant_id: TenantId::new(7),
      db_id: DatabaseId::new(9),
      epoch: 5,
    };
    let barrier = executor.schema_barrier(fence, budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged = NodeLease {
        applied_schema_ver: 5,
        ..lagging
      };
      executor.apply_node_lease_row(1, &converged, Tso::new(u64::MAX / 2))
    };
    let (barrier_result, applied) = hio::join(barrier, feed).await;
    barrier_result?;
    assert!(applied?, "the committed lease row must advance the watch");
    Ok(())
  })
}
