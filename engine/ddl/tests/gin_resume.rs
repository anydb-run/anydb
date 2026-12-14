//! GIN backfill cursor durability across pages and a mid-build failure.

use core::{cell::Cell, fmt};
use std::{cell::RefCell, io::Error as IoError, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutBudget, TimeoutKind, next_key,
};
use anydb_catalog::{
  Catalog, ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, ReplicaIdentity, TableMeta, db_key,
  schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error, GinBackfillHost, GinPage, IndexBuildReq,
};
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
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

impl From<anydb_ddl::Error> for TestError {
  fn from(value: anydb_ddl::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_kv::KvError> for TestError {
  fn from(value: anydb_kv::KvError) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_store::Error> for TestError {
  fn from(value: anydb_store::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_catalog::Error> for TestError {
  fn from(value: anydb_catalog::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<IoError> for TestError {
  fn from(value: IoError) -> Self {
    Self(value.to_string())
  }
}

type TestResult = Result<(), TestError>;

fn abort_token() -> AbortToken {
  AbortSource::new().token()
}

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, TestError> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, TestError> {
  Ok(
    SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
      SqlTxnCfg::new(),
    )
    .await?,
  )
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

fn row(handle: i64) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

/// Host that records every page it accepts without writing index rows.
struct CountingHost {
  applied_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl GinBackfillHost for CountingHost {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_ddl::Result<usize> {
    for (key, _) in page.row_li {
      self.applied_key_li.borrow_mut().push(key.clone());
    }
    Ok(page.row_li.len())
  }
}

/// Host that fails its second page without applying it.
struct AbortSecondPageHost {
  applied_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
  page_cnt: Cell<usize>,
}

impl GinBackfillHost for AbortSecondPageHost {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_ddl::Result<usize> {
    let seen = self.page_cnt.get();
    self.page_cnt.set(seen.saturating_add(1));
    if seen > 0 {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    for (key, _) in page.row_li {
      self.applied_key_li.borrow_mut().push(key.clone());
    }
    Ok(page.row_li.len())
  }
}

fn call(abort: &AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

async fn seed_gin_table(cluster: &MockCluster) -> Result<(TableMeta, Vec<Vec<u8>>), TestError> {
  seed_parent(cluster, 1).await?;
  let meta = table_meta(1, 60, 61_440);
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut writer = begin(cluster).await?;
  for handle in 1..=3 {
    store.insert(&mut writer, &Handle::Int(handle), &row(handle))?;
  }
  writer.commit().await?;
  let key_li = (1..=3_i64)
    .map(|handle| store.row_key(&Handle::Int(handle)))
    .collect();
  Ok((meta, key_li))
}

fn gin_index() -> IndexMeta {
  IndexMeta::new(
    IndexId::new(61),
    "idx_gin_resume",
    FIRST_USER_OID + 61,
    vec![ColId::new(2)],
  )
  .with_kind(IndexKind::Gin { raw: Vec::new() })
}

fn gin_build<'a, G: GinBackfillHost + 'a>(
  gin: &'a mut G,
  abort: &'a AbortToken,
) -> IndexBuildReq<'a, G> {
  IndexBuildReq {
    call: call(abort),
    gin,
  }
}

#[test]
fn a_short_tail_page_still_persists_its_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (meta, key_li) = seed_gin_table(&cluster).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let applied = Rc::new(RefCell::new(Vec::new()));
    let mut host = CountingHost {
      applied_key_li: Rc::clone(&applied),
    };
    let report = executor
      .create_index_with_gin(
        &meta,
        gin_index(),
        ColId::new(1),
        // Two rows fill the first page; the third row is a short tail page.
        2,
        gin_build(&mut host, &abort),
      )
      .await?;
    let history = executor
      .queue()
      .history(report.shard, TimeoutBudget::empty())
      .await?;
    let job = history
      .iter()
      .find(|job| job.job_id == report.job_id)
      .ok_or("archived GIN job is missing")?;
    let cursor = job.checkpoint()?.cursor;
    let tail = key_li.last().ok_or("missing tail row")?;
    assert_eq!(
      cursor,
      next_key(tail),
      "the tail page cursor must be persisted exactly after the last applied row"
    );
    assert_eq!(applied.borrow().len(), 3);
    Ok(())
  })
}

#[test]
fn a_crash_after_committed_pages_resumes_from_the_durable_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (meta, key_li) = seed_gin_table(&cluster).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let applied = Rc::new(RefCell::new(Vec::new()));
    let mut host = AbortSecondPageHost {
      applied_key_li: Rc::clone(&applied),
      page_cnt: Cell::new(0),
    };
    let err = executor
      .create_index_with_gin(
        &meta,
        gin_index(),
        ColId::new(1),
        2,
        gin_build(&mut host, &abort),
      )
      .await
      .err()
      .ok_or("the aborted build must fail")?;
    assert!(matches!(err, Error::Timeout(_)));
    let shard = executor.queue().shard_of(meta.tenant_id.get());
    let history = executor
      .queue()
      .history(shard, TimeoutBudget::empty())
      .await?;
    let job = history.last().ok_or("the failed job must stay archived")?;
    let cursor = job.checkpoint()?.cursor;
    let committed_prefix = key_li.get(1).ok_or("missing second row")?;
    assert_eq!(
      cursor,
      next_key(committed_prefix),
      "the durable cursor must stop exactly after the committed prefix"
    );
    assert_eq!(
      applied.borrow().len(),
      2,
      "the aborted page must not be reported as committed"
    );
    Ok(())
  })
}
