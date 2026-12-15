//! Cluster-global schema epoch publish: first-write initialization race,
//! rollback isolation, missing-epoch rejection without prefix scan, and
//! monotonic progression across tenants.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, TimeoutBudget};
use anydb_catalog::{
  Catalog, Error as CatalogError, SchemaDiffKind, SchemaPublishReq, SchemaVer, SchemaVerState,
  commit_mutation_li_at, is_cas_conflict, schema_diff_key, schema_epoch_key, schema_publish_li,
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
fn publish_req(tenant: u64, db: u64, start_ts: u64, state: SchemaVerState) -> SchemaPublishReq {
  SchemaPublishReq {
    tenant_id: TenantId::new(tenant),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(SCHEMA),
    table_id: TableId::new(TABLE),
    kind: SchemaDiffKind::Alter,
    start_ts,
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
) -> Result<(), KvError> {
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

/// Reads the `(db_ver, epoch)` snapshot state of `(tenant, db)`.
async fn read_ver_state(
  catalog: &Catalog<MockTiKvClient>,
  tenant: u64,
  db: u64,
  budget: TimeoutBudget,
) -> Result<SchemaVerState, TestError> {
  let db_raw = catalog.get_raw(&schema_ver_key(tenant, db), budget).await?;
  let epoch_raw = catalog.get_raw(&schema_epoch_key(), budget).await?;
  Ok(SchemaVerState::decode(
    db_raw.as_deref(),
    epoch_raw.as_deref(),
  )?)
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
    let first = schema_publish_li(publish_req(TENANT_A, DB_A, ts, stale))?;
    assert_eq!(first.version, 1);
    commit_publish(
      &backend,
      ts,
      &first,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await?;

    // Replaying the stale snapshot plans epoch 1 again, which loses the
    // `NotExist` CAS instead of republishing the change.
    let replay = schema_publish_li(publish_req(TENANT_A, DB_A, ts, stale))?;
    assert_eq!(
      replay.version, first.version,
      "the same snapshot must plan the same epoch"
    );
    let replayed = commit_publish(
      &backend,
      ts,
      &replay,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await;
    match replayed {
      Ok(()) => return Err("the same-number epoch write must be rejected".into()),
      Err(err) => assert!(
        is_cas_conflict(&err),
        "rejection must be a CAS conflict: {err}"
      ),
    }

    // Observing the committed rows continues monotonically without any scan.
    let ts = backend.tso().await?;
    let state = read_ver_state(&catalog, TENANT_A, DB_A, budget).await?;
    let second = schema_publish_li(publish_req(TENANT_A, DB_A, ts, state))?;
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
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  })
}

#[test]
fn first_publish_race_between_tenants_allows_one_winner_with_zero_scans() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend_a = backend(&cluster)?;
    let backend_b = backend(&cluster)?;
    let catalog = Catalog::new(backend_a.clone())?;
    let budget = TimeoutBudget::empty();

    let ts_a = backend_a.tso().await?;
    let ts_b = backend_b.tso().await?;
    let empty = SchemaVerState::decode(None, None)?;
    let pub_a = schema_publish_li(publish_req(TENANT_A, DB_A, ts_a, empty))?;
    let pub_b = schema_publish_li(publish_req(TENANT_B, DB_B, ts_b, empty))?;
    assert_eq!(pub_a.version, 1);
    assert_eq!(pub_b.version, 1);

    // Both initializers race on `schema_epoch_key()` with `NotExist`; only one
    // may commit epoch 1 and the loser must lose its CAS cleanly.
    let (res_a, res_b) = hio::join(
      commit_publish(
        &backend_a,
        ts_a,
        &pub_a,
        &schema_ver_key(TENANT_A, DB_A),
        budget,
      ),
      commit_publish(
        &backend_b,
        ts_b,
        &pub_b,
        &schema_ver_key(TENANT_B, DB_B),
        budget,
      ),
    )
    .await;
    let ok_cnt = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(ok_cnt, 1, "only one racing first-writer may win");

    let (loser_tenant, loser_db, winner_tenant, winner_db, err) = match (res_a, res_b) {
      (Ok(()), Err(err)) => (TENANT_B, DB_B, TENANT_A, DB_A, err),
      (Err(err), Ok(())) => (TENANT_A, DB_A, TENANT_B, DB_B, err),
      _ => return Err("expected one winner and one CAS loser".into()),
    };
    assert!(
      is_cas_conflict(&err),
      "racing initializer must lose CAS: {err}"
    );
    assert!(
      catalog
        .get_raw(&schema_ver_key(loser_tenant, loser_db), budget)
        .await?
        .is_none(),
      "the CAS loser must not persist its per-database row"
    );
    assert_eq!(
      ver_row(&catalog, &schema_epoch_key(), budget)
        .await?
        .version,
      1
    );
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(winner_tenant, winner_db), budget)
        .await?
        .version,
      1
    );

    // The retry reads the committed epoch row and advances monotonically to 2.
    let retry_ts = backend_b.tso().await?;
    let retry_state = read_ver_state(&catalog, loser_tenant, loser_db, budget).await?;
    assert!(retry_state.db_ver.is_none());
    assert_eq!(retry_state.epoch.map(|ver| ver.version), Some(1));
    let retry_pub = schema_publish_li(publish_req(loser_tenant, loser_db, retry_ts, retry_state))?;
    assert_eq!(retry_pub.version, 2);
    commit_publish(
      &backend_b,
      retry_ts,
      &retry_pub,
      &schema_ver_key(loser_tenant, loser_db),
      budget,
    )
    .await?;

    assert_eq!(
      ver_row(&catalog, &schema_epoch_key(), budget)
        .await?
        .version,
      2
    );
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(loser_tenant, loser_db), budget)
        .await?
        .version,
      2
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  })
}

#[test]
fn failed_first_publish_leaves_epoch_absent_and_retries_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    let ts = backend.tso().await?;
    let empty = SchemaVerState::decode(None, None)?;
    let first = schema_publish_li(publish_req(TENANT_A, DB_A, ts, empty))?;
    assert_eq!(first.version, 1);
    cluster.inject_prewrite_error(KvError::RegionError("injected prewrite failure"));
    let failed = commit_publish(
      &backend,
      ts,
      &first,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await;
    assert!(
      failed.is_err(),
      "injected prewrite failure must abort first publish"
    );

    // Every key planned by the aborted publish must remain absent.
    assert!(
      catalog
        .get_raw(&schema_epoch_key(), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&schema_ver_key(TENANT_A, DB_A), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&schema_diff_key(TENANT_A, DB_A, 1), budget)
        .await?
        .is_none()
    );

    // A fresh attempt after commit failure still initializes epoch 1 with zero scans.
    let retry_ts = backend.tso().await?;
    let retry_state = read_ver_state(&catalog, TENANT_A, DB_A, budget).await?;
    let retry = schema_publish_li(publish_req(TENANT_A, DB_A, retry_ts, retry_state))?;
    assert_eq!(retry.version, 1);
    commit_publish(
      &backend,
      retry_ts,
      &retry,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await?;
    assert_eq!(
      ver_row(&catalog, &schema_epoch_key(), budget)
        .await?
        .version,
      1
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  })
}

#[test]
fn missing_epoch_row_with_existing_db_version_fails_without_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    // Seed historical per-database `SYS_SCHEMA_VER` rows while keeping the
    // cluster epoch row missing.
    for (tenant, db, version) in [(TENANT_A, DB_A, 5_u64), (TENANT_B, DB_B, 9_u64)] {
      catalog
        .put_schema_ver(
          TenantId::new(tenant),
          DatabaseId::new(db),
          SchemaVer {
            version,
            updated_ts_ms: 0,
          },
          budget,
        )
        .await?;
    }

    let ts = backend.tso().await?;
    let state = read_ver_state(&catalog, TENANT_A, DB_A, budget).await?;
    assert!(state.epoch.is_none());
    assert_eq!(state.db_ver.map(|ver| ver.version), Some(5));

    let err = schema_publish_li(publish_req(TENANT_A, DB_A, ts, state))
      .err()
      .ok_or("existing per-database version without epoch row must fail")?;
    assert!(
      matches!(
        err,
        CatalogError::MissingSchemaEpoch {
          tenant_id,
          db_id,
          db_version: 5,
        } if tenant_id == TenantId::new(TENANT_A) && db_id == DatabaseId::new(DB_A)
      ),
      "expected MissingSchemaEpoch error, got {err}"
    );
    assert_eq!(
      cluster.scan_call_cnt(),
      0,
      "missing epoch row must fail directly instead of scanning"
    );
    Ok(())
  })
}

#[test]
fn one_sequence_orders_every_tenant_monotonically_without_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    let ts1 = backend.tso().await?;
    let first = schema_publish_li(publish_req(
      TENANT_A,
      DB_A,
      ts1,
      SchemaVerState::decode(None, None)?,
    ))?;
    assert_eq!(first.version, 1);
    commit_publish(
      &backend,
      ts1,
      &first,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await?;

    // Tenant B has no per-database row yet; it must advance the shared sequence to 2.
    let ts2 = backend.tso().await?;
    let state_b = read_ver_state(&catalog, TENANT_B, DB_B, budget).await?;
    let second = schema_publish_li(publish_req(TENANT_B, DB_B, ts2, state_b))?;
    assert_eq!(second.version, 2);
    commit_publish(
      &backend,
      ts2,
      &second,
      &schema_ver_key(TENANT_B, DB_B),
      budget,
    )
    .await?;

    // A follow-up publish on tenant A advances monotonically to 3 with zero scans.
    let ts3 = backend.tso().await?;
    let state_a2 = read_ver_state(&catalog, TENANT_A, DB_A, budget).await?;
    let third = schema_publish_li(publish_req(TENANT_A, DB_A, ts3, state_a2))?;
    assert_eq!(third.version, 3);
    commit_publish(
      &backend,
      ts3,
      &third,
      &schema_ver_key(TENANT_A, DB_A),
      budget,
    )
    .await?;

    assert_eq!(
      ver_row(&catalog, &schema_ver_key(TENANT_A, DB_A), budget)
        .await?
        .version,
      3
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
      3
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  })
}
