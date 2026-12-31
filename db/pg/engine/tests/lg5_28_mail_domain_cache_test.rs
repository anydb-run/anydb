//! Regression tests for `LG5_28`: shared `DomainNameCache` across
//! `anydb.mail_account` and `anydb.mail_route` (dedup, missing-row caching,
//! missing domain table, and per-scan reset).

use std::{cell::Cell, error, future::Future, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, WriteCond, WriteItem,
};
use anydb_spi_rel::{Handle, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey, decode_kv_key};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, SchemaId, TenantId};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;
use hlc_clock::HlcTs;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{
  TEST_MAIL_TABLE_LI, TestAccountRow, TestMailDomainRow, TestRouteRuleRow, seed_mock_tenant_row,
};
use probe_store::{ProbeMetric, ProbeStore, ProbeTxn};
use simple::{exec, try_exec};
use support::TestPlane;

type TestResult = Result<(), Box<dyn error::Error>>;
type ProbeEngine = EngineCtx<DomainFaultStore, TestPlane>;

struct TestEnv {
  engine: Rc<ProbeEngine>,
  metric: Rc<ProbeMetric>,
  raw: ProbeStore,
  fail_domain_once: Rc<Cell<bool>>,
}

/// Delegates to `ProbeStore` and optionally injects one scan error on `mail_domain`.
#[derive(Clone)]
struct DomainFaultStore {
  inner: ProbeStore,
  fail_domain_once: Rc<Cell<bool>>,
}

struct DomainFaultTxn {
  inner: ProbeTxn,
  fail_domain_once: Rc<Cell<bool>>,
}

fn maybe_fail_domain_scan(flag: &Cell<bool>, range: &KeyRange) -> KvResult<()> {
  if flag.get()
    && matches!(
      decode_kv_key(&range.start),
      Ok(Some(d)) if d.table() == sys_table_id::MAIL_DOMAIN
    )
  {
    flag.set(false);
    return Err(KvErr::Internal("injected domain scan error".into()));
  }
  Ok(())
}

impl KvStore for DomainFaultStore {
  type Txn = DomainFaultTxn;

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    maybe_fail_domain_scan(&self.fail_domain_once, range)?;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    maybe_fail_domain_scan(&self.fail_domain_once, range)?;
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(DomainFaultTxn {
      inner,
      fail_domain_once: Rc::clone(&self.fail_domain_once),
    })
  }
}

impl KvTxn for DomainFaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    maybe_fail_domain_scan(&self.fail_domain_once, range)?;
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    maybe_fail_domain_scan(&self.fail_domain_once, range)?;
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn setup_engine(with_domain_table: bool) -> Result<TestEnv, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let fail_domain_once = Rc::new(Cell::new(false));
  let store = DomainFaultStore {
    inner: client.clone(),
    fail_domain_once: Rc::clone(&fail_domain_once),
  };
  let plane = Rc::new(TestPlane::new());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store, keyspace, plane, &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  if with_domain_table {
    engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  } else {
    let filtered: Vec<_> = TEST_MAIL_TABLE_LI
      .iter()
      .copied()
      .filter(|s| s.table_id != sys_table_id::MAIL_DOMAIN)
      .collect();
    engine.register_static_schemas(&filtered);
  }
  Ok(TestEnv {
    engine,
    metric,
    raw: client,
    fail_domain_once,
  })
}

fn table_scan_cnt(metric: &ProbeMetric, table_id: i64) -> usize {
  metric
    .scan_start_li
    .borrow()
    .iter()
    .filter(|start| {
      matches!(
        decode_kv_key(start),
        Ok(Some(d)) if d.table().get() as i64 == table_id
      )
    })
    .count()
}

async fn seed_accounts_and_routes(
  engine: &ProbeEngine,
  tid: TenantId,
  base_ms: u64,
  seed_domain: bool,
) -> TestResult {
  if seed_domain {
    let mut txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await?;
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id: 10,
        tenant_id: tid.get(),
        domain_norm: String::from("alpha.test"),
        created_ms: base_ms,
        updated_ms: base_ms,
        ..TestMailDomainRow::default()
      },
    )
    .await?;
    txn.commit().await?;
  }

  let mut acc_txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestAccountRow::TABLE,
    )
    .await?;
  for (account_id, domain_id, local) in [
    (1u64, 10u64, "a1"),
    (2, 10, "a2"),
    (3, 99, "miss1"),
    (4, 99, "miss2"),
  ] {
    TestAccountRow::put(
      &mut acc_txn,
      &TestAccountRow {
        account_id,
        tenant_id: tid.get(),
        domain_id,
        local_part_norm: String::from(local),
        created_ms: base_ms,
        updated_ms: base_ms,
        ..TestAccountRow::default()
      },
    )
    .await?;
  }
  acc_txn.commit().await?;

  let mut rt_txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestRouteRuleRow::TABLE,
    )
    .await?;
  for (rule_id, domain_id, priority) in [(1u64, 10u64, 0u32), (2, 10, 1), (3, 99, 0), (4, 99, 1)] {
    TestRouteRuleRow::put(
      &mut rt_txn,
      &TestRouteRuleRow {
        domain_id,
        priority,
        rule_id,
        tenant_id: tid.get(),
        match_kind: 0,
        match_pattern: String::from("user"),
        action: 1,
        action_target: String::from("dest@remote.test"),
        stop_on_match: false,
        enabled: true,
      },
    )
    .await?;
  }
  rt_txn.commit().await?;
  Ok(())
}

#[test]
fn lg5_28_account_and_route_cache_domain_hits_and_misses_per_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let env = setup_engine(true)?;
    let engine = env.engine;
    let metric = env.metric;
    let (org, db, admin) = engine
      .seed("lg528_org", "lg528_db", "admin", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    seed_accounts_and_routes(&engine, tid, base_ms, true).await?;

    let auth = try_auth_lookup(org, db, admin)?;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.identity);
    let _ = exec(&mut sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    let domain_tid = sys_table_id::MAIL_DOMAIN.get() as i64;

    // Account view: 4 rows across 2 distinct domain_ids (10 hit, 99 miss) -> exactly 2 lookups.
    metric.reset();
    let acc_out = exec(
      &mut sess,
      "SELECT account_id, domain_id, domain_norm FROM anydb.mail_account ORDER BY account_id",
    )
    .await?;
    assert_eq!(acc_out.row_li.len(), 4);
    assert_eq!(cell(&acc_out, 0, 2), "alpha.test");
    assert_eq!(cell(&acc_out, 1, 2), "alpha.test");
    assert_eq!(cell(&acc_out, 2, 2), "");
    assert_eq!(cell(&acc_out, 3, 2), "");
    let acc_scans = table_scan_cnt(&metric, domain_tid);
    assert_eq!(
      acc_scans, 2,
      "expected exactly 2 domain lookups for mail_account, got {acc_scans}"
    );

    // Route view: same 4 rows across 2 distinct domain_ids -> exactly 2 lookups.
    metric.reset();
    let rt_out = exec(
      &mut sess,
      "SELECT rule_id, domain_id, domain_norm FROM anydb.mail_route ORDER BY domain_id, priority",
    )
    .await?;
    assert_eq!(rt_out.row_li.len(), 4);
    assert_eq!(cell(&rt_out, 0, 2), "alpha.test");
    assert_eq!(cell(&rt_out, 1, 2), "alpha.test");
    assert_eq!(cell(&rt_out, 2, 2), "");
    assert_eq!(cell(&rt_out, 3, 2), "");
    let rt_scans = table_scan_cnt(&metric, domain_tid);
    assert_eq!(
      rt_scans, 2,
      "expected exactly 2 domain lookups for mail_route, got {rt_scans}"
    );

    // Updating the domain row must be visible on the next scan (cache does not leak across scans).
    let mut txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await?;
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id: 10,
        tenant_id: tid.get(),
        domain_norm: String::from("beta.test"),
        created_ms: base_ms,
        updated_ms: base_ms + 1,
        ..TestMailDomainRow::default()
      },
    )
    .await?;
    txn.commit().await?;

    let updated = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_account WHERE account_id = 1",
    )
    .await?;
    assert_eq!(cell(&updated, 0, 0), "beta.test");
    Ok(())
  }))
}

#[test]
fn lg5_28_missing_domain_table_returns_empty_names() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let env = setup_engine(false)?;
    let engine = env.engine;
    let (org, db, admin) = engine
      .seed(
        "lg528_nodom_org",
        "lg528_nodom_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    seed_accounts_and_routes(&engine, tid, base_ms, false).await?;

    let auth = try_auth_lookup(org, db, admin)?;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.identity);
    let acc_out = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_account ORDER BY account_id",
    )
    .await?;
    assert_eq!(acc_out.row_li.len(), 4);
    for row_idx in 0..4 {
      assert_eq!(cell(&acc_out, row_idx, 0), "");
    }
    let rt_out = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_route ORDER BY rule_id",
    )
    .await?;
    assert_eq!(rt_out.row_li.len(), 4);
    for row_idx in 0..4 {
      assert_eq!(cell(&rt_out, row_idx, 0), "");
    }
    Ok(())
  }))
}

#[test]
fn lg5_28_read_error_and_corrupt_domain_are_not_cached() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let env = setup_engine(true)?;
    let (org, db, admin) = env
      .engine
      .seed(
        "lg528_err_org",
        "lg528_err_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&env.engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    seed_accounts_and_routes(&env.engine, tid, base_ms, true).await?;

    let auth = try_auth_lookup(org, db, admin)?;
    let mut sess = EmbedSqlSession::new(Rc::clone(&env.engine), auth.identity);
    let _ = exec(&mut sess, "SELECT count(*) FROM anydb.mail_domain").await?;
    let domain_tid = sys_table_id::MAIL_DOMAIN.get() as i64;

    let acc_sql =
      "SELECT account_id, domain_id, domain_norm FROM anydb.mail_account ORDER BY account_id";
    let rt_sql =
      "SELECT rule_id, domain_id, domain_norm FROM anydb.mail_route ORDER BY domain_id, priority";

    // Injected scan error on `mail_domain` fails both views with XX000 and is never cached.
    for (label, sql) in [("mail_account", acc_sql), ("mail_route", rt_sql)] {
      env.fail_domain_once.set(true);
      let err = try_exec(&mut sess, sql)
        .await
        .expect_err("expected domain scan error");
      assert!(!env.fail_domain_once.get(), "{label}: fault did not fire");
      assert_eq!(err.sqlstate, SQLSTATE_INTERNAL_ERROR, "{label}");
      assert!(
        err.message.contains("injected domain scan error"),
        "{label}: unexpected message: {}",
        err.message
      );

      env.metric.reset();
      let recovered = exec(&mut sess, sql).await?;
      assert_eq!(recovered.row_li.len(), 4, "{label}");
      assert_eq!(cell(&recovered, 0, 2), "alpha.test", "{label}");
      assert_eq!(cell(&recovered, 1, 2), "alpha.test", "{label}");
      assert_eq!(cell(&recovered, 2, 2), "", "{label}");
      assert_eq!(cell(&recovered, 3, 2), "", "{label}");
      assert_eq!(
        table_scan_cnt(&env.metric, domain_tid),
        2,
        "{label}: expected fresh lookups after failed scan"
      );
    }

    // Corrupt `mail_domain` payload fails both views with XX000 and is never cached.
    let shard = ShardKey::from_u64(tid.get());
    let dom_tbl = env
      .engine
      .rel_catalog()
      .table_handle(TestMailDomainRow::TABLE)?;
    let key = dom_tbl.row_key(&shard, &Handle::from_i64(10))?.into_vec();
    let good_val = env
      .raw
      .get(&key, None, None)
      .await?
      .ok_or("missing seeded domain row")?;
    let fence = env.raw.shard_fence(&key)?;
    let mut raw_txn = env.raw.begin(None).await?;
    raw_txn.put(key.clone(), vec![0xFF; 3])?;
    raw_txn.commit(&[fence], None).await?;

    for (label, sql) in [("mail_account", acc_sql), ("mail_route", rt_sql)] {
      let err = try_exec(&mut sess, sql)
        .await
        .expect_err("expected corrupt domain decode error");
      assert_eq!(err.sqlstate, SQLSTATE_INTERNAL_ERROR, "{label}");
    }

    // Restore the valid primary row before updating through `RelTable::put`
    // so secondary index cleanup can decode the previous row strictly.
    let fence = env.raw.shard_fence(&key)?;
    let mut raw_txn = env.raw.begin(None).await?;
    raw_txn.put(key, good_val)?;
    raw_txn.commit(&[fence], None).await?;

    // Repairing the row makes the new value visible immediately on both views.
    let mut txn = env
      .engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await?;
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id: 10,
        tenant_id: tid.get(),
        domain_norm: String::from("gamma.test"),
        created_ms: base_ms,
        updated_ms: base_ms + 2,
        ..TestMailDomainRow::default()
      },
    )
    .await?;
    txn.commit().await?;

    for (label, sql) in [("mail_account", acc_sql), ("mail_route", rt_sql)] {
      env.metric.reset();
      let repaired = exec(&mut sess, sql).await?;
      assert_eq!(repaired.row_li.len(), 4, "{label}");
      assert_eq!(cell(&repaired, 0, 2), "gamma.test", "{label}");
      assert_eq!(cell(&repaired, 1, 2), "gamma.test", "{label}");
      assert_eq!(cell(&repaired, 2, 2), "", "{label}");
      assert_eq!(cell(&repaired, 3, 2), "", "{label}");
      assert_eq!(
        table_scan_cnt(&env.metric, domain_tid),
        2,
        "{label}: expected fresh lookups after corrupt row repair"
      );
    }
    Ok(())
  }))
}
