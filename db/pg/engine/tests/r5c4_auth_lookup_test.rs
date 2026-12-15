//! Acceptance tests for r5c4 (part 1):
//! - O(1) login storage reads and memory copies across D=1 vs D=10,000 databases
//! - Explicit `pg_database` enumeration completeness
//! - Strict `_sys` vs `_pg` domain invalidation isolation

mod support;

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, EngineKind, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{DatabaseMeta, FIRST_USER_OID, db_key, db_name_key};
use anydb_cdc::InvalidationKey;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, PgTenantAuth, QueryOutcome, RuntimeInvalidation, auth::auth_lookup,
};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{AuthLookup, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Counting wrapper over `MockTiKvClient` to measure exact read key and byte costs.
#[derive(Clone)]
struct ProbeKvClient {
  inner: MockTiKvClient,
  get_req_cnt: Rc<Cell<u64>>,
  get_key_cnt: Rc<Cell<u64>>,
  scan_req_cnt: Rc<Cell<u64>>,
  scan_row_cnt: Rc<Cell<u64>>,
  read_byte_cnt: Rc<Cell<u64>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadStat {
  get_req_cnt: u64,
  get_key_cnt: u64,
  scan_req_cnt: u64,
  scan_row_cnt: u64,
  read_byte_cnt: u64,
}

impl ProbeKvClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      get_req_cnt: Rc::new(Cell::new(0)),
      get_key_cnt: Rc::new(Cell::new(0)),
      scan_req_cnt: Rc::new(Cell::new(0)),
      scan_row_cnt: Rc::new(Cell::new(0)),
      read_byte_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.get_req_cnt.set(0);
    self.get_key_cnt.set(0);
    self.scan_req_cnt.set(0);
    self.scan_row_cnt.set(0);
    self.read_byte_cnt.set(0);
  }

  fn stat(&self) -> ReadStat {
    ReadStat {
      get_req_cnt: self.get_req_cnt.get(),
      get_key_cnt: self.get_key_cnt.get(),
      scan_req_cnt: self.scan_req_cnt.get(),
      scan_row_cnt: self.scan_row_cnt.get(),
      read_byte_cnt: self.read_byte_cnt.get(),
    }
  }
}

impl KvIdentity for ProbeKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for ProbeKvClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_req_cnt.set(self.get_req_cnt.get().saturating_add(1));
    self
      .get_key_cnt
      .set(self.get_key_cnt.get().saturating_add(req.key_li.len() as u64));
    let out = self.inner.get(req).await?;
    let bytes: u64 = out
      .iter()
      .filter_map(|val| val.as_ref().map(|raw| raw.len() as u64))
      .sum();
    self
      .read_byte_cnt
      .set(self.read_byte_cnt.get().saturating_add(bytes));
    Ok(out)
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .scan_req_cnt
      .set(self.scan_req_cnt.get().saturating_add(1));
    let out = self.inner.scan(req).await?;
    self
      .scan_row_cnt
      .set(self.scan_row_cnt.get().saturating_add(out.len() as u64));
    let bytes: u64 = out
      .iter()
      .map(|(k, v)| (k.len() + v.len()) as u64)
      .sum();
    self
      .read_byte_cnt
      .set(self.read_byte_cnt.get().saturating_add(bytes));
    Ok(out)
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for ProbeKvClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

async fn try_exec<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, anydb_pg_engine::own_output),
  )
}

async fn exec<B: KvClient>(session: &mut EmbedSqlSession<B>, query: &str) -> TestResult {
  try_exec(session, query)
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn query_text<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
  )
}

async fn login_with<B: KvClient>(
  auth: &PgTenantAuth<B>,
  role: &str,
  database: &str,
  tenant: &str,
) -> Result<AuthLookup, anydb_base::Error> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &EngineLoginReq {
        engine: EngineKind::Pg,
        role_name: role,
        database_name: database,
        tenant_hint: Some(tenant),
        sni_host: None,
        is_tls: false,
        default_tenant: Some(tenant),
      },
      TimeoutBudget::empty(),
      &token,
    )
    .await
}

struct ScaleBenchResult {
  cold_read: ReadStat,
  warm_read: ReadStat,
  cache_bytes: usize,
  dir_db_cnt: usize,
  dbs_loaded_after_login: bool,
  pg_database_cnt: String,
}

async fn run_scale_login_bench(db_cnt: usize) -> Result<ScaleBenchResult, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let seed_client = ProbeKvClient::new(MockTiKvClient::new(cluster.clone(), keyspace.clone()));
  let seed_engine = Rc::new(EngineCtx::from_backend_with_wake(
    seed_client,
    &cfg,
    1,
    Rc::new(anydb_catalog::MeshLockWake::new()?),
  )?);
  let (tenant, db0, admin_role) = seed_engine
    .seed("scale_t", "db_00000", "admin_u", TimeoutCeiling::default())
    .await?;

  let mut admin_sess = EmbedSqlSession::new(
    Rc::clone(&seed_engine),
    auth_lookup(tenant.clone(), db0.clone(), admin_role.clone()).identity,
  );
  exec(
    &mut admin_sess,
    "CREATE ROLE grp_conn NOLOGIN;
     CREATE ROLE u_login LOGIN PASSWORD 'equal_pass_123';
     GRANT grp_conn TO u_login;
     GRANT CONNECT ON DATABASE db_00000 TO grp_conn;",
  )
  .await?;

  // Seed remaining databases directly into KV in bounded batches so D=10,000
  // builds quickly while creating identical `db_key` + `db_name_key` rows.
  let kv = Rc::clone(seed_engine.probe().kv);
  let budget = TimeoutBudget::empty();
  let mut batch = Vec::with_capacity(1_000);
  for idx in 1..db_cnt {
    let name = format!("db_{idx:05}");
    let db_id = DatabaseId::new(100_000 + idx as u64);
    let meta = DatabaseMeta {
      pg_oid: FIRST_USER_OID + 10_000 + idx as u32,
      db_id,
      owner_role_id: admin_role.role_id,
      name: LocalHipStr::from(name.as_str()),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
    };
    batch.push((
      db_key(tenant.tenant_id.get(), db_id.get()),
      meta.encode()?,
    ));
    batch.push((
      db_name_key(tenant.tenant_id.get(), &name),
      db_id.get().to_be_bytes().to_vec(),
    ));
    if batch.len() >= 1_000 {
      kv.put_raw_li(&batch, budget).await?;
      batch.clear();
    }
  }
  if !batch.is_empty() {
    kv.put_raw_li(&batch, budget).await?;
  }

  // Fresh cold compute node sharing the cluster, wrapped in a fresh probe.
  let probe = ProbeKvClient::new(MockTiKvClient::new(cluster, keyspace));
  let cold_engine = Rc::new(EngineCtx::from_backend_with_wake(
    probe.clone(),
    &cfg,
    2,
    Rc::new(anydb_catalog::MeshLockWake::new()?),
  )?);
  let auth = PgTenantAuth::new(Rc::clone(&cold_engine), 0, Some("scale_t"))?;

  probe.reset();
  let cold_lookup = login_with(&auth, "u_login", "db_00000", "scale_t").await?;
  assert_eq!(cold_lookup.identity.db_id, db0.db_id);
  let cold_read = probe.stat();
  let cache_bytes = cold_engine.tenant_cache_stat().byte_cnt;
  let dir_db_cnt = cold_engine
    .probe()
    .dir
    .borrow()
    .database_li(tenant.tenant_id)
    .count();
  let dbs_loaded_after_login = cold_engine
    .probe()
    .dir
    .borrow()
    .tenant_dbs_loaded(tenant.tenant_id);

  // Warm login must perform zero storage reads and never duplicate all D databases.
  probe.reset();
  let warm_lookup = login_with(&auth, "u_login", "db_00000", "scale_t").await?;
  assert_eq!(warm_lookup.identity.db_id, db0.db_id);
  let warm_read = probe.stat();

  // Explicit `pg_database` enumeration must still return all D databases.
  let mut sess = EmbedSqlSession::new(Rc::clone(&cold_engine), warm_lookup.identity);
  let pg_database_cnt = query_text(&mut sess, "SELECT count(*) FROM pg_database").await?;
  assert!(
    cold_engine
      .probe()
      .dir
      .borrow()
      .tenant_dbs_loaded(tenant.tenant_id)
  );
  if db_cnt > 1 {
    let last_name = format!("db_{:05}", db_cnt - 1);
    let exists = query_text(
      &mut sess,
      &format!("SELECT count(*) FROM pg_database WHERE datname = '{last_name}'"),
    )
    .await?;
    assert_eq!(exists, "1");
  }

  Ok(ScaleBenchResult {
    cold_read,
    warm_read,
    cache_bytes,
    dir_db_cnt,
    dbs_loaded_after_login,
    pg_database_cnt,
  })
}

#[test]
fn login_reads_and_copies_stay_constant_between_1_and_10000_dbs() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let one = run_scale_login_bench(1).await?;
    let ten_k = run_scale_login_bench(10_000).await?;

    assert_eq!(
      one.cold_read, ten_k.cold_read,
      "cold login storage reads must not grow with D (D=1: {:?}, D=10000: {:?})",
      one.cold_read, ten_k.cold_read
    );
    assert!(one.cold_read.get_key_cnt <= 16);
    assert!(one.cold_read.scan_req_cnt <= 8);
    assert!(one.cold_read.scan_row_cnt <= 8);
    assert_eq!(
      one.cache_bytes, ten_k.cache_bytes,
      "cached login byte footprint must not grow with D"
    );
    assert_eq!(one.dir_db_cnt, 1);
    assert_eq!(ten_k.dir_db_cnt, 1);
    assert!(!one.dbs_loaded_after_login);
    assert!(!ten_k.dbs_loaded_after_login);

    let zero = ReadStat {
      get_req_cnt: 0,
      get_key_cnt: 0,
      scan_req_cnt: 0,
      scan_row_cnt: 0,
      read_byte_cnt: 0,
    };
    assert_eq!(one.warm_read, zero);
    assert_eq!(ten_k.warm_read, zero);

    assert_eq!(one.pg_database_cnt, "1");
    assert_eq!(ten_k.pg_database_cnt, "10000");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sys_and_pg_domain_invalidations_stay_strictly_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let probe = ProbeKvClient::new(MockTiKvClient::new(cluster, keyspace));
    let engine = Rc::new(EngineCtx::from_backend_with_wake(
      probe.clone(),
      &cfg,
      1,
      Rc::new(anydb_catalog::MeshLockWake::new()?),
    )?);
    let (tenant, db, role) = engine
      .seed("dom_t", "dom_db", "dom_u", TimeoutCeiling::default())
      .await?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some("dom_t"))?;

    let _ = login_with(&auth, "dom_u", "dom_db", "dom_t").await?;
    let warm = engine.tenant_cache_stat();
    assert_eq!(warm.sys_entry_cnt, 1);
    assert!(warm.pg_entry_cnt >= 1);

    // `_pg` invalidation drops the DB entry while keeping `_sys` resident.
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database {
        tenant_id: tenant.tenant_id,
        db_id: db.db_id,
      },
      Tso::new(10),
    ));
    let after_pg_inv = engine.tenant_cache_stat();
    assert_eq!(after_pg_inv.sys_entry_cnt, 1);

    // Re-login after `_pg` invalidation must perform zero `_sys` scans.
    probe.reset();
    let _ = login_with(&auth, "dom_u", "dom_db", "dom_t").await?;
    let pg_reload_stat = probe.stat();
    assert_eq!(pg_reload_stat.scan_req_cnt, 0);
    assert!(pg_reload_stat.get_key_cnt > 0);

    // `_sys` invalidation drops the `_sys` snapshot while keeping `_pg` entries resident.
    let pg_cnt_before_sys_inv = engine.tenant_cache_stat().pg_entry_cnt;
    engine.apply_runtime_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Tenant {
        tenant_id: tenant.tenant_id,
      },
      Tso::new(20),
    ));
    let after_sys_inv = engine.tenant_cache_stat();
    assert_eq!(after_sys_inv.sys_entry_cnt, 0);
    assert_eq!(after_sys_inv.pg_entry_cnt, pg_cnt_before_sys_inv);

    let _ = login_with(&auth, "dom_u", "dom_db", "dom_t").await?;
    assert_eq!(role.tenant_id, tenant.tenant_id);
    assert_eq!(engine.tenant_cache_stat().sys_entry_cnt, 1);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
