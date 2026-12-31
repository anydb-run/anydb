//! Shared KV delay fixtures, CDC gap feed, and authz seeding helpers for IF277 tests.

use core::{
  cell::{Cell, RefCell},
  error,
  future::Future,
  time::Duration,
};
use std::{collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::{PgDiag, TimeoutBudget};
use anydb_cdc::{CdcChangeBatch, Error as CdcError, PipelineCfg};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_mock_tenant::MockEngineAdapter;
use anydb_pg_engine::{
  EmbedSqlSession,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, EngineHub, EngineLoginReq, TenantPlaneSpi, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{
  DeadlineMs, EngineId, EngineMask, Epoch, KeyspaceCodec, PrincipalId, ResourceId, TenantId,
};
use anydb_tenant::{ResourceArgs, TenantPlane};
use hio_exec::sleep_until;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

pub(super) type TestResult = Result<(), Box<dyn error::Error>>;

// Gate freshness is measured by Instant. Anchor the delay after setup, not
// at the beginning of the executor turn that also ran the setup work.
pub(super) async fn delay_ms(ms: u64) {
  sleep_until(Instant::now() + Duration::from_millis(ms)).await;
}

thread_local! {
  static NEXT_FEED_ERR: Cell<bool> = const { Cell::new(false) };
  static FEED_BATCH_QUEUE: RefCell<VecDeque<CdcChangeBatch>> = const { RefCell::new(VecDeque::new()) };
}

pub(super) fn reset_gap_feed() {
  NEXT_FEED_ERR.with(|f| f.set(false));
  FEED_BATCH_QUEUE.with(|q| q.borrow_mut().clear());
}

pub(super) fn arm_next_feed_err() {
  NEXT_FEED_ERR.with(|f| f.set(true));
}

pub(super) fn push_gap_batch(batch: CdcChangeBatch) {
  FEED_BATCH_QUEUE.with(|q| q.borrow_mut().push_back(batch));
}

pub(super) struct GapFeed;

impl CdcFeedSpi for GapFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if NEXT_FEED_ERR.replace(false) {
      return Err(CdcError::Aborted);
    }
    Ok(FEED_BATCH_QUEUE.with(|q| q.borrow_mut().pop_front()))
  }

  fn abort(&mut self) {}
}

impl<B: KvStore + Clone + 'static> CdcOpen<B> for GapFeed {
  fn open(
    _store: &B,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> anydb_pg_engine::Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

#[inline]
fn is_tenant_row_key(key: &[u8]) -> bool {
  key.len() >= 19
    && key[0] == b's'
    && key[1] == 8
    && key[10..18] == sys_table_id::TENANT.get().to_be_bytes()
    && key[18] == b'r'
}

pub(super) struct DelayKvTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  tenant_read_delay_ms: Rc<Cell<u64>>,
  tenant_read_cnt: Rc<Cell<usize>>,
}

// Record an authoritative tenant row read: bump the counter and inject the
// configured latency so gate freshness assertions observe real work.
async fn observe_tenant_read(key: &[u8], delay_cell: &Rc<Cell<u64>>, cnt_cell: &Rc<Cell<usize>>) {
  if !is_tenant_row_key(key) {
    return;
  }
  cnt_cell.set(cnt_cell.get() + 1);
  wait_tenant_read_delay(delay_cell).await;
}

// Sleep once for each observed tenant read when a delay is configured.
async fn wait_tenant_read_delay(delay_cell: &Rc<Cell<u64>>) {
  let delay = delay_cell.get();
  if delay > 0 {
    delay_ms(delay).await;
  }
}

impl KvTxn for DelayKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    observe_tenant_read(key, &self.tenant_read_delay_ms, &self.tenant_read_cnt).await;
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
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fence_li, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

#[derive(Clone)]
pub(super) struct DelayKvStore {
  pub(super) inner: ScopedMemKvStore,
  pub(super) tenant_read_delay_ms: Rc<Cell<u64>>,
  pub(super) tenant_read_cnt: Rc<Cell<usize>>,
}

impl DelayKvStore {
  pub(super) fn new(inner: ScopedMemKvStore, delay_ms: u64) -> Self {
    Self {
      inner,
      tenant_read_delay_ms: Rc::new(Cell::new(delay_ms)),
      tenant_read_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvStore for DelayKvStore {
  type Txn = DelayKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    observe_tenant_read(key, &self.tenant_read_delay_ms, &self.tenant_read_cnt).await;
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut tenant_hits = 0usize;
    for key in key_li {
      if is_tenant_row_key(key) {
        tenant_hits += 1;
      }
    }
    if tenant_hits > 0 {
      self
        .tenant_read_cnt
        .set(self.tenant_read_cnt.get() + tenant_hits);
      wait_tenant_read_delay(&self.tenant_read_delay_ms).await;
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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
    Ok(DelayKvTxn {
      inner: self.inner.begin(deadline).await?,
      tenant_read_delay_ms: Rc::clone(&self.tenant_read_delay_ms),
      tenant_read_cnt: Rc::clone(&self.tenant_read_cnt),
    })
  }
}

impl CdcSource for DelayKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

pub(super) fn diag(error: Box<PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

pub(super) async fn exec_rows<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, String> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

pub(super) fn login_req<'a>(
  org: &'a str,
  db: &'a str,
  user: &'a str,
  is_tls: bool,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: user,
    database_name: db,
    tenant_hint: Some(org),
    sni_host: None,
    is_tls,
    default_tenant: Some(org),
  }
}

pub(super) async fn seed_authz_fixture(
  plane: &TenantPlane<DelayKvStore>,
  org_name: &str,
) -> Result<(TenantId, ResourceId, AuthSession), Box<dyn error::Error>> {
  plane.bootstrap_root(EngineMask::ALL).await?;
  let org = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, org_name, Some(org_name))
    .await?;
  let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
  let cap = CapMask::from_raw(0b01);
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).ok_or("zero principal")?,
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let principal = plane.create_principal(&admin, "alice", cap).await?;
  let hub = EngineHub::new(MockEngineAdapter::<{ EngineId::PG.get() }>::new());
  let resource = plane
    .provision_resource(
      &hub,
      &ResourceArgs {
        caller: &admin,
        namespace: "main",
        engine_id: EngineId::PG,
        name: "app_db",
        config: b"cfg",
        password: Some(b"dbpass"),
      },
    )
    .await?;
  plane
    .create_grant(&admin, resource.resource_id, principal.principal_id, cap)
    .await?;
  let session = AuthSession {
    principal_id: PrincipalId::new(principal.principal_id).ok_or("zero principal")?,
    cap_mask: cap,
    ..admin
  };
  let resource_id = ResourceId::new(resource.resource_id).ok_or("zero resource")?;
  Ok((tid, resource_id, session))
}
