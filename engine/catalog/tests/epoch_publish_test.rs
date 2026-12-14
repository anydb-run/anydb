//! Cluster-global schema epoch publish: the same-number rejection, the single
//! sequence across tenants and the upgrade floor scan.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, TimeoutBudget};
use anydb_catalog::{
  Catalog, Error as CatalogError, SchemaDiffKind, SchemaPublishReq, SchemaVer, SchemaVerState,
  commit_mutation_li_at, is_cas_conflict, schema_epoch_floor, schema_epoch_key, schema_publish_li,
  schema_ver_key,
};
use anydb_kv::{KvClient, KvError};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

/// Tenant of the first fixture writer.
const TENANT_A: u64 = 1;
/// Tenant of the second fixture writer.
const TENANT_B: u64 = 2;
/// Database of tenant A's fixture writer.
const DB_A: u64 = 11;
/// Database of tenant B's fixture writer.
const DB_B: u64 = 22;
/// Fixed schema and table identity of every fixture change.
const SCHEMA: u64 = 3;
const TABLE: u64 = 4;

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

/// Builds one publish request for `(tenant, db)` at the given snapshot.
fn publish_req(
  tenant: u64,
  db: u64,
  start_ts: u64,
  floor: u64,
  state: SchemaVerState,
) -> SchemaPublishReq {
  SchemaPublishReq {
    tenant_id: TenantId::new(tenant),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(SCHEMA),
    table_id: TableId::new(TABLE),
    kind: SchemaDiffKind::Alter,
    start_ts,
    floor,
    state,
  }
}

/// Commits one planned publish as its own transaction.
async fn commit_publish(
  backend: &MockTiKvClient,
  start_ts: u64,
  publish: &anydb_catalog::SchemaPublish,
  primary: &[u8],
  budget: TimeoutBudget,
) -> Result<(), TestError> {
  commit_mutation_li_at(
    backend,
    start_ts,
    publish.mutation_li.clone(),
    primary,
    budget,
    "epoch_publish_test",
  )
  .await?;
  Ok(())
}

/// Reads and decodes one schema version row.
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
fn schema_publish_li_rejects_same_epoch_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    let ts = backend.tso().await?;
    let stale = SchemaVerState::decode(None, None)?;
    let first = schema_publish_li(publish_req(TENANT_A, DB_A, ts, 0, stale))?;
    assert_eq!(first.version, 1);
    commit_publish(
      &backend,
      ts,
      &first,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await?;

    // The replay plans the same number from the same stale snapshot, but the
    // diff row of that epoch already exists, so the commit must lose its
    // `NotExist` CAS instead of republishing the change.
    let replay = schema_publish_li(publish_req(TENANT_A, DB_A, ts, 0, stale))?;
    assert_eq!(
      replay.version, first.version,
      "the same snapshot must plan the same epoch"
    );
    let replayed = commit_mutation_li_at(
      &backend,
      ts,
      replay.mutation_li,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
      "epoch_publish_test",
    )
    .await;
    match replayed {
      Ok(_) => return Err("the same-number epoch write must be rejected".into()),
      Err(err) => assert!(
        is_cas_conflict(&err),
        "rejection must be a CAS conflict: {err}"
      ),
    }

    // A writer that observed the committed rows continues the sequence instead
    // of colliding with the rejected number.
    let ts = backend.tso().await?;
    let db_raw = catalog
      .get_raw(&schema_ver_key(TENANT_A, DB_A), budget)
      .await?
      .ok_or("per-database row is missing")?;
    let epoch_raw = catalog
      .get_raw(&schema_epoch_key(), budget)
      .await?
      .ok_or("cluster epoch row is missing")?;
    let state = SchemaVerState::decode(Some(&db_raw), Some(&epoch_raw))?;
    let second = schema_publish_li(publish_req(TENANT_A, DB_A, ts, 0, state))?;
    assert_eq!(second.version, 2);
    commit_publish(
      &backend,
      ts,
      &second,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await?;
    assert_eq!(
      ver_row(&catalog, &schema_epoch_key(), budget)
        .await?
        .version,
      2
    );
    Ok(())
  })
}

#[test]
fn one_sequence_orders_every_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    let ts = backend.tso().await?;
    let first = schema_publish_li(publish_req(
      TENANT_A,
      DB_A,
      ts,
      0,
      SchemaVerState::decode(None, None)?,
    ))?;
    commit_publish(
      &backend,
      ts,
      &first,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await?;

    // Tenant B owns no version rows yet; only the cluster epoch row of tenant
    // A's change is visible. Its first change must continue that sequence, so
    // two tenants can never publish the same epoch number.
    let ts = backend.tso().await?;
    let epoch_raw = catalog
      .get_raw(&schema_epoch_key(), budget)
      .await?
      .ok_or("cluster epoch row is missing")?;
    let state_b = SchemaVerState::decode(None, Some(&epoch_raw))?;
    let second = schema_publish_li(publish_req(TENANT_B, DB_B, ts, 0, state_b))?;
    assert_eq!(
      second.version, 2,
      "a second tenant must continue the cluster sequence"
    );
    commit_publish(
      &backend,
      ts,
      &second,
      &schema_ver_key(TENANT_B, DB_B),
      budget,
    )
    .await?;

    assert_eq!(
      ver_row(&catalog, &schema_ver_key(TENANT_A, DB_A), budget)
        .await?
        .version,
      1
    );
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(TENANT_B, DB_B), budget)
        .await?
        .version,
      2
    );
    assert_eq!(
      ver_row(&catalog, &schema_epoch_key(), budget)
        .await?
        .version,
      2
    );
    Ok(())
  })
}

#[test]
fn epoch_floor_scan_spans_every_tenant_and_skips_the_epoch_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    // Legacy per-database rows of two tenants; the epoch row does not exist
    // yet, which is exactly the upgrade state the floor scan serves.
    for (tenant, db, version) in [(TENANT_A, DB_A, 5_u64), (TENANT_B, DB_B, 9_u64)] {
      catalog
        .put_raw(
          &schema_ver_key(tenant, db),
          &SchemaVer {
            version,
            updated_ts_ms: 0,
          }
          .encode(),
          budget,
        )
        .await?;
    }
    let ts = backend.tso().await?;
    let floor = schema_epoch_floor(&backend, ts, budget, "epoch_publish_test".into()).await?;
    assert_eq!(
      floor, 9,
      "the first global epoch must start above every legacy tenant number"
    );

    // The epoch row itself is never a database row, so a present epoch row
    // must not raise the derived floor of another missing-sequence writer.
    catalog
      .put_raw(
        &schema_epoch_key(),
        &SchemaVer {
          version: 12,
          updated_ts_ms: 0,
        }
        .encode(),
        budget,
      )
      .await?;
    let ts = backend.tso().await?;
    let floor = schema_epoch_floor(&backend, ts, budget, "epoch_publish_test".into()).await?;
    assert_eq!(floor, 9, "the epoch row must stay outside the floor scan");
    Ok(())
  })
}
