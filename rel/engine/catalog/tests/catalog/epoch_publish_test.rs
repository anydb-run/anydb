//! Per-database schema version publish: first-write initialization, rollback
//! isolation and monotonic progression independent across orgs and databases.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, Tso};
use anydb_catalog::{
  Catalog, Error as CatalogError, SchemaDiff, SchemaDiffKind, SchemaPublishReq, SchemaVer,
  SchemaVerState, commit_mutation_li, is_cas_conflict, schema_diff_key, schema_publish_li,
  schema_ver_key,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn};
use hio::MockRuntime;

use super::support::{TestCluster, TestStore};

/// Org of the first fixture writer.
const ORG_A: u64 = 1;
/// Org of the second fixture writer.
const ORG_B: u64 = 2;
/// Database of org A's fixture writer.
const DB_A: u64 = 11;
/// Database of org B's fixture writer.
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

impl From<KvErr> for TestError {
  fn from(value: KvErr) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_base::Error> for TestError {
  fn from(value: anydb_base::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<IoError> for TestError {
  fn from(value: IoError) -> Self {
    Self(value.to_string())
  }
}

type TestResult = Result<(), TestError>;

fn backend(cluster: &TestCluster) -> Result<TestStore, TestError> {
  Ok(cluster.store()?)
}

async fn next_ts(backend: &TestStore) -> Result<u64, TestError> {
  let ts = backend.begin(None).await?.start_ts();
  Ok(Tso::compose(ts.physical_ms, u64::from(ts.logical))?.get())
}

/// Builds one publish request for `(org, db)` at the given snapshot.
fn publish_req(org: u64, db: u64, start_ts: u64, state: SchemaVerState) -> SchemaPublishReq {
  SchemaPublishReq {
    org_id: OrgId::new(org),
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
  backend: &TestStore,
  _start_ts: u64,
  publish: &anydb_catalog::SchemaPublish,
  _primary: &[u8],
  budget: TimeoutBudget,
) -> Result<(), KvErr> {
  commit_mutation_li(backend, publish.mutation_li.clone(), budget)
    .await
    .map(|_| ())
    .map_err(|err| match err {
      CatalogError::Kv(kv) => kv,
      other => KvErr::Internal(other.to_string().into_boxed_str()),
    })
}

/// Reads and decodes one schema version row.
async fn ver_row(
  catalog: &Catalog<TestStore>,
  key: &[u8],
  budget: TimeoutBudget,
) -> Result<SchemaVer, TestError> {
  let raw = catalog
    .get_raw(key, budget)
    .await?
    .ok_or("schema version row is missing")?;
  Ok(SchemaVer::decode(&raw)?)
}

/// Reads the per-database snapshot state of `(org, db)`.
async fn read_ver_state(
  catalog: &Catalog<TestStore>,
  org: u64,
  db: u64,
  budget: TimeoutBudget,
) -> Result<SchemaVerState, TestError> {
  let db_raw = catalog.get_raw(&schema_ver_key(org, db), budget).await?;
  Ok(SchemaVerState::decode(db_raw.as_deref())?)
}

#[test]
fn schema_publish_li_rejects_same_version_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    let ts = next_ts(&backend).await?;
    let stale = SchemaVerState::decode(None)?;
    let first = schema_publish_li(publish_req(ORG_A, DB_A, ts, stale))?;
    assert_eq!(first.version, 1);
    commit_publish(&backend, ts, &first, &schema_ver_key(ORG_A, DB_A), budget).await?;

    // Replaying the stale snapshot plans version 1 again, which loses the
    // `NotExist` CAS instead of republishing the change.
    let replay = schema_publish_li(publish_req(ORG_A, DB_A, ts, stale))?;
    assert_eq!(
      replay.version, first.version,
      "the same snapshot must plan the same version"
    );
    let replayed =
      commit_publish(&backend, ts, &replay, &schema_ver_key(ORG_A, DB_A), budget).await;
    match replayed {
      Ok(()) => return Err("the same-number version write must be rejected".into()),
      Err(err) => assert!(
        is_cas_conflict(&err),
        "rejection must be a CAS conflict: {err}"
      ),
    }

    // Observing the committed rows continues monotonically without any scan.
    let ts = next_ts(&backend).await?;
    let state = read_ver_state(&catalog, ORG_A, DB_A, budget).await?;
    let second = schema_publish_li(publish_req(ORG_A, DB_A, ts, state))?;
    assert_eq!(second.version, 2);
    commit_publish(&backend, ts, &second, &schema_ver_key(ORG_A, DB_A), budget).await?;
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(ORG_A, DB_A), budget)
        .await?
        .version,
      2
    );
    let diff_raw = catalog
      .get_raw(&schema_diff_key(ORG_A, DB_A, 1), budget)
      .await?
      .ok_or("first schema diff row must exist")?;
    let diff = SchemaDiff::decode(&diff_raw)?;
    assert_eq!(
      (
        diff.version,
        diff.kind,
        diff.org_id,
        diff.db_id,
        diff.schema_id,
      ),
      (
        1,
        SchemaDiffKind::Alter,
        OrgId::new(ORG_A),
        DatabaseId::new(DB_A),
        SchemaId::new(SCHEMA),
      )
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn first_publish_across_orgs_is_independent_with_zero_scans() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let backend_a = backend(&cluster)?;
    let backend_b = backend(&cluster)?;
    let catalog = Catalog::new(backend_a.clone())?;
    let budget = TimeoutBudget::empty();

    let ts_a = next_ts(&backend_a).await?;
    let ts_b = next_ts(&backend_b).await?;
    let empty = SchemaVerState::decode(None)?;
    let pub_a = schema_publish_li(publish_req(ORG_A, DB_A, ts_a, empty))?;
    let pub_b = schema_publish_li(publish_req(ORG_B, DB_B, ts_b, empty))?;
    assert_eq!(pub_a.version, 1);
    assert_eq!(pub_b.version, 1);

    // Both orgs own separate version rows and diff keys, so neither can
    // conflict with the other.
    let (res_a, res_b) = hio::join(
      commit_publish(
        &backend_a,
        ts_a,
        &pub_a,
        &schema_ver_key(ORG_A, DB_A),
        budget,
      ),
      commit_publish(
        &backend_b,
        ts_b,
        &pub_b,
        &schema_ver_key(ORG_B, DB_B),
        budget,
      ),
    )
    .await;
    res_a?;
    res_b?;
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(ORG_A, DB_A), budget)
        .await?
        .version,
      1
    );
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(ORG_B, DB_B), budget)
        .await?
        .version,
      1
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn first_publish_race_on_one_database_allows_one_winner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let backend_a = backend(&cluster)?;
    let backend_b = backend(&cluster)?;
    let catalog = Catalog::new(backend_a.clone())?;
    let budget = TimeoutBudget::empty();

    let ts_a = next_ts(&backend_a).await?;
    let ts_b = next_ts(&backend_b).await?;
    let empty = SchemaVerState::decode(None)?;
    let pub_a = schema_publish_li(publish_req(ORG_A, DB_A, ts_a, empty))?;
    let pub_b = schema_publish_li(publish_req(ORG_A, DB_A, ts_b, empty))?;

    // Two initializers of the same database race on its own version row with
    // `NotExist`; only one may commit version 1.
    let (res_a, res_b) = hio::join(
      commit_publish(
        &backend_a,
        ts_a,
        &pub_a,
        &schema_ver_key(ORG_A, DB_A),
        budget,
      ),
      commit_publish(
        &backend_b,
        ts_b,
        &pub_b,
        &schema_ver_key(ORG_A, DB_A),
        budget,
      ),
    )
    .await;
    let err = match (res_a, res_b) {
      (Ok(()), Err(err)) | (Err(err), Ok(())) => err,
      _ => return Err("expected one winner and one CAS loser".into()),
    };
    assert!(
      is_cas_conflict(&err),
      "racing initializer must lose CAS: {err}"
    );
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(ORG_A, DB_A), budget)
        .await?
        .version,
      1
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn failed_first_publish_leaves_rows_absent_and_retries_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    let ts = next_ts(&backend).await?;
    let empty = SchemaVerState::decode(None)?;
    let first = schema_publish_li(publish_req(ORG_A, DB_A, ts, empty))?;
    assert_eq!(first.version, 1);
    cluster.inject_commit_error(KvErr::Unavailable("injected commit failure".into()));
    let failed = commit_publish(&backend, ts, &first, &schema_ver_key(ORG_A, DB_A), budget).await;
    assert!(
      matches!(failed, Err(KvErr::Unavailable(_))),
      "injected prewrite failure must abort first publish: {failed:?}"
    );

    // Every key planned by the aborted publish must remain absent.
    assert!(
      catalog
        .get_raw(&schema_ver_key(ORG_A, DB_A), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&schema_diff_key(ORG_A, DB_A, 1), budget)
        .await?
        .is_none()
    );

    // A fresh attempt after commit failure still initializes version 1 with zero scans.
    let retry_ts = next_ts(&backend).await?;
    let retry_state = read_ver_state(&catalog, ORG_A, DB_A, budget).await?;
    let retry = schema_publish_li(publish_req(ORG_A, DB_A, retry_ts, retry_state))?;
    assert_eq!(retry.version, 1);
    commit_publish(
      &backend,
      retry_ts,
      &retry,
      &schema_ver_key(ORG_A, DB_A),
      budget,
    )
    .await?;
    assert_eq!(
      ver_row(&catalog, &schema_ver_key(ORG_A, DB_A), budget)
        .await?
        .version,
      1
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn seeded_database_version_advances_without_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    catalog
      .put_schema_ver(
        OrgId::new(ORG_A),
        DatabaseId::new(DB_A),
        SchemaVer {
          version: 5,
          updated_ts_ms: 0,
        },
        budget,
      )
      .await?;

    let ts = next_ts(&backend).await?;
    let state = read_ver_state(&catalog, ORG_A, DB_A, budget).await?;
    assert_eq!(state.db_ver.map(|ver| ver.version), Some(5));
    let publish = schema_publish_li(publish_req(ORG_A, DB_A, ts, state))?;
    assert_eq!(publish.version, 6);
    commit_publish(&backend, ts, &publish, &schema_ver_key(ORG_A, DB_A), budget).await?;

    // Another database starts its own sequence at 1 instead of inheriting
    // the seeded database's version.
    let other_ts = next_ts(&backend).await?;
    let other_state = read_ver_state(&catalog, ORG_B, DB_B, budget).await?;
    assert!(other_state.db_ver.is_none());
    let other = schema_publish_li(publish_req(ORG_B, DB_B, other_ts, other_state))?;
    assert_eq!(other.version, 1);
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn each_database_advances_its_own_sequence_without_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let backend = backend(&cluster)?;
    let _catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();

    let ts1 = next_ts(&backend).await?;
    let first = schema_publish_li(publish_req(ORG_A, DB_A, ts1, SchemaVerState::decode(None)?))?;
    assert_eq!(first.version, 1);
    commit_publish(&backend, ts1, &first, &schema_ver_key(ORG_A, DB_A), budget).await?;

    // Org B starts at 1 on its own row instead of advancing org A's sequence.
    let ts2 = next_ts(&backend).await?;
    let second = schema_publish_li(publish_req(ORG_B, DB_B, ts2, SchemaVerState::decode(None)?))?;
    assert_eq!(second.version, 1);
    commit_publish(&backend, ts2, &second, &schema_ver_key(ORG_B, DB_B), budget).await?;

    // A follow-up publish on org A advances its own sequence to 2.
    let ts3 = next_ts(&backend).await?;
    let state_a2 = read_ver_state(&_catalog, ORG_A, DB_A, budget).await?;
    let third = schema_publish_li(publish_req(ORG_A, DB_A, ts3, state_a2))?;
    assert_eq!(third.version, 2);
    commit_publish(&backend, ts3, &third, &schema_ver_key(ORG_A, DB_A), budget).await?;

    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn dependent_descriptor_publishes_two_diffs_in_one_commit() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let backend = backend(&cluster)?;
    let catalog = Catalog::new(backend.clone())?;
    let budget = TimeoutBudget::empty();
    let ts = next_ts(&backend).await?;
    let req = publish_req(ORG_A, DB_A, ts, SchemaVerState::default());
    let child = (SchemaId::new(SCHEMA + 1), TableId::new(TABLE + 1));
    let publish = req.publish_with_alter(Some(child))?;
    assert_eq!(publish.version, 2);
    let key = schema_ver_key(ORG_A, DB_A);
    commit_publish(&backend, ts, &publish, &key, budget).await?;
    assert_eq!(ver_row(&catalog, &key, budget).await?.version, 2);
    for (version, (schema, table)) in [(1, (req.schema_id, req.table_id)), (2, child)] {
      let raw = catalog
        .get_raw(&schema_diff_key(ORG_A, DB_A, version), budget)
        .await?
        .ok_or("missing schema diff")?;
      let diff = SchemaDiff::decode(&raw)?;
      assert_eq!(
        (diff.version, diff.schema_id, diff.table_id),
        (version, schema, table)
      );
    }
    Ok(())
  }))
}
