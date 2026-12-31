//! Regression tests for R3L9_03:
//! - Strict FIFO ordered `TenantPlane::apply_cdc` execution across delayed batches
//! - Failure visibility (CDC gap + feed error propagation instead of silent `let _ =`)
//! - Fail-closed handling of corrupt `PrincipalRow` CDC events and `O(U)` revoke dedup

use core::{
  cell::{Cell, RefCell},
  error,
  future::Future,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::{CdcChange, CdcChangeBatch, InvalidationKey, PipelineCfg, WatchPayload};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, CreateRoleSpec, EmbedSqlSession, EngineCtx,
  Error as AnydbError, SharedEngineCfg,
  auth::try_auth_lookup,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey, TenantRow, TenantRowKey};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, RowKeyAad};
use anydb_spi_tenant::{CapMask, sys_table_id};
use anydb_spi_type::{
  DeadlineMs, EngineMask, Epoch, KeyspaceCodec, KeyspaceId, KeyspaceSlot, TenantId,
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, yield_now};
use hio_sync::{AbortSource, Notify};
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[path = "r3l9_03_cdc_order/gate.rs"]
mod gate;
#[path = "r3l9_03_cdc_order/sy1_12.rs"]
mod sy1_12;
#[path = "r3l9_03_cdc_order/ur3_11.rs"]
mod ur3_11;

thread_local! {
  static BATCH_QUEUE: RefCell<VecDeque<CdcChangeBatch>> = const { RefCell::new(VecDeque::new()) };
}

struct BurstFeed;

impl CdcFeedSpi for BurstFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(BATCH_QUEUE.with(|queue| queue.borrow_mut().pop_front()))
  }

  fn abort(&mut self) {}
}

impl<B: KvStore + Clone + 'static> CdcOpen<B> for BurstFeed {
  fn open(
    _store: &B,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> anydb_pg_engine::Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

#[derive(Clone, Default)]
struct TenantReadCtrl {
  pause_next: Rc<Cell<bool>>,
  pause_org: Rc<Cell<Option<u64>>>,
  fail_next: Rc<Cell<bool>>,
  hit_notify: Rc<Notify>,
  resume_notify: Rc<Notify>,
  read_seq: Rc<RefCell<Vec<usize>>>,
}

fn is_tenant_row_key(key: &[u8]) -> bool {
  key.len() >= 19
    && key[0] == b's'
    && key[1] == 8
    && key[10..18] == sys_table_id::TENANT.get().to_be_bytes()
    && key[18] == b'r'
}

const CDC_READ_FAIL: &str = "injected tenant CDC read failure";

async fn ctrl_get_tenant_row(
  ctrl: &TenantReadCtrl,
  key: &[u8],
  inner: impl Future<Output = KvResult<Option<Vec<u8>>>>,
) -> KvResult<Option<Vec<u8>>> {
  if ctrl.fail_next.get() {
    return Err(KvErr::Unavailable(Box::from(CDC_READ_FAIL)));
  }
  let out = inner.await?;
  let seq = ctrl.read_seq.borrow().len() + 1;
  ctrl.read_seq.borrow_mut().push(seq);
  let mut pause = ctrl.pause_next.replace(false);
  let org = ctrl.pause_org.get();
  if !pause && org.is_some_and(|o| key[2..10] == o.to_be_bytes()) {
    ctrl.pause_org.set(None);
    pause = true;
  }
  if pause {
    ctrl.hit_notify.notify_one();
    ctrl.resume_notify.notified().await;
  }
  Ok(out)
}

struct CtrlKvTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  ctrl: TenantReadCtrl,
}

impl KvTxn for CtrlKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, k: &[u8], d: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if is_tenant_row_key(k) {
      return ctrl_get_tenant_row(&self.ctrl, k, self.inner.get(k, d)).await;
    }
    self.inner.get(k, d).await
  }

  async fn batch_get(&self, ks: &[&[u8]], d: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(ks, d).await
  }

  async fn scan(&self, r: &KeyRange, d: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(r, d).await
  }

  async fn scan_into(
    &self,
    r: &KeyRange,
    out: &mut KvBatch,
    d: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(r, out, d).await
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
    ks: &[&[u8]],
    m: LockMode,
    w: LockWaitPolicy,
    d: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(ks, m, w, d)
  }

  fn unlock_keys(&mut self, ks: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(ks)
  }

  fn commit(
    self,
    fs: &[ShardFence],
    d: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fs, d)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

#[derive(Clone)]
struct CtrlKvStore {
  inner: ScopedMemKvStore,
  ctrl: TenantReadCtrl,
}

impl KvStore for CtrlKvStore {
  type Txn = CtrlKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    k: &[u8],
    ts: Option<HlcTs>,
    d: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if is_tenant_row_key(k) {
      return ctrl_get_tenant_row(&self.ctrl, k, self.inner.get(k, ts, d)).await;
    }
    self.inner.get(k, ts, d).await
  }

  async fn get_versioned(
    &self,
    k: &[u8],
    ts: Option<HlcTs>,
    d: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(k, ts, d).await
  }

  async fn batch_get(
    &self,
    ks: &[&[u8]],
    ts: Option<HlcTs>,
    d: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(ks, ts, d).await
  }

  async fn scan(
    &self,
    r: &KeyRange,
    ts: Option<HlcTs>,
    d: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(r, ts, d).await
  }

  async fn scan_into(
    &self,
    r: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    d: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(r, ts, out, d).await
  }

  async fn write_batch(
    &self,
    fs: &[ShardFence],
    items: &[WriteItem],
    d: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fs, items, d).await
  }

  async fn delete_range(
    &self,
    fs: &[ShardFence],
    s: &[u8],
    e: &[u8],
    d: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(fs, s, e, d).await
  }

  async fn begin(&self, d: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CtrlKvTxn {
      inner: self.inner.begin(d).await?,
      ctrl: self.ctrl.clone(),
    })
  }
}

impl CdcSource for CtrlKvStore {
  async fn poll_cdc(&self, a: CdcCursor, limit: usize, d: Option<DeadlineMs>) -> KvResult<CdcPage> {
    self.inner.poll_cdc(a, limit, d).await
  }
}

type CtrlInstance = AnyDbInstance<CtrlKvStore, TenantPlane<CtrlKvStore>, BurstFeed>;

/// Builds one instance over a controllable mock store and its CDC feed.
async fn ctrl_instance(
  cfg: AnyDbConfig,
) -> Result<(CtrlInstance, TenantReadCtrl, ScopedMemKvStore), Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let ks = cluster.register_keyspace(&cfg.shared.keyspace)?;
  let ctrl = TenantReadCtrl::default();
  let raw = cluster.scoped(ks.clone());
  let store = CtrlKvStore {
    inner: raw.clone(),
    ctrl: ctrl.clone(),
  };
  let plane = Rc::new(TenantPlane::new(store.clone())?);
  let engine = EngineCtx::from_backend_with_keyspace_and_plane(store, ks, plane, &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  Ok((instance, ctrl, raw))
}

/// Runs one infra tick that must surface a CDC error.
async fn tick_err(instance: &mut CtrlInstance) -> Result<AnydbError, Box<dyn error::Error>> {
  match instance.infra_tick().await {
    Err(err) => Ok(err),
    Ok(_) => Err("infra tick must surface the tenant CDC fence".into()),
  }
}

async fn assert_cdc_err(instance: &mut CtrlInstance) -> TestResult {
  assert!(matches!(tick_err(instance).await?, AnydbError::Cdc(_)));
  Ok(())
}

fn colocated_key(org: u64, table_id: u64, handle: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(19 + handle.len());
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&org.to_be_bytes());
  out.extend_from_slice(&table_id.to_be_bytes());
  out.push(b'r');
  out.extend_from_slice(handle);
  out
}

fn tenant_row_key(org: u64) -> Vec<u8> {
  let handle = TenantRowKey { tenant_id: org }.to_handle();
  colocated_key(org, TenantRow::TABLE.get(), &handle)
}

fn encoded_tenant_row(org: u64) -> Vec<u8> {
  let kv_key = tenant_row_key(org);
  let row = TenantRow {
    tenant_id: org,
    parent_id: TenantId::ROOT.get(),
    depth: 1,
    ancestor_path: vec![TenantId::ROOT.get(), org],
    name: format!("synth-{org}"),
    engine_mask: EngineMask::ALL.raw(),
    timeout_ceiling: u64::MAX,
    epoch: 1,
    ..TenantRow::default()
  };
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut builder = RowBuilder::new_with_aad(&mut val, aad);
  row.encode(&mut builder).expect("encode tenant row");
  val
}

fn tenant_change(org: u64, ts: Tso) -> CdcChange {
  CdcChange::put(tenant_row_key(org), encoded_tenant_row(org), Tso::ZERO, ts)
}

fn tenant_put_batch(org: u64, ts: Tso) -> CdcChangeBatch {
  tenant_batch([org], ts)
}

fn tenant_batch(org_li: impl IntoIterator<Item = u64>, ts: Tso) -> CdcChangeBatch {
  CdcChangeBatch {
    slot: KeyspaceSlot::Sys,
    resolved_ts: ts,
    change_li: org_li
      .into_iter()
      .map(|org| tenant_change(org, ts))
      .collect(),
  }
}

fn drain_watch_all(instance: &CtrlInstance) {
  for core in 1..instance.core_cnt() {
    let _ = instance.drain_watch(core);
  }
}

async fn assert_watch_clean(instance: &mut CtrlInstance, ts: u64) -> TestResult {
  drain_watch_all(instance);
  push_batch(empty_batch(Tso::new(ts)));
  instance.infra_tick().await?;
  drain_watch_all(instance);
  push_batch(empty_batch(Tso::new(ts + 1)));
  instance.infra_tick().await?;
  for core in 1..instance.core_cnt() {
    assert!(
      instance.drain_watch(core).is_empty(),
      "core {core} must have no remaining watch dirty state"
    );
  }
  Ok(())
}

fn empty_batch(ts: Tso) -> CdcChangeBatch {
  CdcChangeBatch {
    slot: KeyspaceSlot::Sys,
    resolved_ts: ts,
    change_li: Vec::new(),
  }
}

fn push_batch(batch: CdcChangeBatch) {
  BATCH_QUEUE.with(|q| q.borrow_mut().push_back(batch));
}

async fn yield_rounds(cnt: usize) {
  for _ in 0..cnt {
    yield_now().await;
  }
}

fn run_ctrl_test<F, Fut>(f: F) -> TestResult
where
  F: FnOnce() -> Fut,
  Fut: Future<Output = TestResult>,
{
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(f()))
}

async fn seed_tid(
  engine: &Rc<EngineCtx<CtrlKvStore, TenantPlane<CtrlKvStore>>>,
  org_name: &str,
  db_name: &str,
) -> Result<(OrgId, TenantId), Box<dyn error::Error>> {
  let (org, _db, _role) = engine
    .seed(org_name, db_name, "admin", TimeoutCeiling::default())
    .await?;
  let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
  assert!(!engine.tenant_plane().load_gate(tid).await?.suspended);
  Ok((OrgId::new(org.tenant_id), tid))
}

async fn yield_until(rounds: usize, mut cond: impl FnMut() -> bool) {
  for _ in 0..rounds {
    if cond() {
      break;
    }
    yield_now().await;
  }
}

fn assert_all_cores_invalidated(instance: &CtrlInstance, ctx: &str) {
  for core in 1..instance.core_cnt() {
    let events = instance.drain_watch(core);
    assert!(
      events
        .iter()
        .any(|ev| matches!(ev.payload, WatchPayload::Invalidation(InvalidationKey::All))),
      "worker core {core} must receive InvalidationKey::All on {ctx}"
    );
  }
}

#[test]
fn r3l9_03_tenant_cdc_batches_apply_in_strict_fifo_order_despite_async_delay() -> TestResult {
  run_ctrl_test(|| async {
    let (mut instance, ctrl, raw_scoped) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (_, tid) = seed_tid(&engine, "fifo_t", "fifo_db").await?;
    ctrl.read_seq.borrow_mut().clear();

    // Mutate KV via an independent plane so local `gate_cache` updates solely via CDC.
    let admin_plane = TenantPlane::new(raw_scoped)?;
    admin_plane.set_suspended(TenantId::ROOT, tid, true).await?;
    push_batch(tenant_put_batch(tid.get(), Tso::new(100)));
    ctrl.pause_next.set(true);
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    // While batch 1 (`suspended=true`) is paused in flight, commit `suspended=false` and enqueue batch 2.
    admin_plane
      .set_suspended(TenantId::ROOT, tid, false)
      .await?;
    push_batch(tenant_put_batch(tid.get(), Tso::new(200)));
    instance.infra_tick().await?;
    yield_rounds(4).await;
    assert_eq!(
      ctrl.read_seq.borrow().as_slice(),
      &[1],
      "batch 2 must wait in FIFO queue while batch 1 is still in flight"
    );

    ctrl.resume_notify.notify_one();
    // With a warm rule cache each `apply_cdc` reads the tenant row twice, and the
    // `suspended=false` commit made during the pause bumped `epoch`, so batch 1
    // adds one retry read (reads 2 and 3) and batch 2 supplies reads 4 and 5.
    yield_until(32, || {
      ctrl.read_seq.borrow().len() >= 5 && !engine.tenant_plane().cached_gate(tid).suspended
    })
    .await;

    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4, 5]);
    assert!(
      !engine.tenant_plane().cached_gate(tid).suspended,
      "batch 2 (`suspended=false`) must prevail over delayed batch 1 (`suspended=true`)"
    );
    Ok(())
  })
}

#[test]
fn r3l9_03_tenant_cdc_apply_failure_surfaces_gap_instead_of_swallowing() -> TestResult {
  run_ctrl_test(|| async {
    let (mut instance, ctrl, raw_scoped) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org_id, tid) = seed_tid(&engine, "err_t", "err_db").await?;
    assert!(engine.revoke_status(org_id).complete);

    let admin_plane = TenantPlane::new(raw_scoped)?;
    admin_plane.set_suspended(TenantId::ROOT, tid, true).await?;
    assert!(!engine.tenant_plane().cached_gate(tid).suspended);
    ctrl.fail_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(300)));
    instance.infra_tick().await?;
    yield_rounds(8).await;

    assert_cdc_err(&mut instance).await?;
    assert!(
      !engine.revoke_status(org_id).complete,
      "failed tenant apply_cdc must leave CDC gap open until recovery"
    );
    push_batch(empty_batch(Tso::new(301)));
    assert_cdc_err(&mut instance).await?;
    assert!(
      !engine.revoke_status(org_id).complete,
      "empty batch must not leave stale suspended=false behind a closed CDC gap"
    );
    ctrl.fail_next.set(false);
    push_batch(empty_batch(Tso::new(302)));
    instance.infra_tick().await?;
    assert!(engine.revoke_status(org_id).complete);
    assert!(
      engine.tenant_plane().cached_gate(tid).suspended,
      "recovery empty batch must replay failed tenant and observe suspended=true"
    );
    Ok(())
  })
}

#[test]
fn r3l9_03_corrupt_principal_row_revokes_fail_closed_and_dedups_user_revokes() -> TestResult {
  run_ctrl_test(|| async {
    let (mut instance, _ctrl, _raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, db, _admin) = engine
      .seed(
        "corrupt_t",
        "corrupt_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let eve_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "eve_login",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let auth = try_auth_lookup(org.clone(), db.clone(), eve_role.clone())?.identity;
    let mut eve_session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();
    eve_session
      .execute_simple("SELECT 1", TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))?;

    let pkey = |pid| {
      let h = PrincipalRowKey {
        tenant_id: org.tenant_id,
        principal_id: pid,
      }
      .to_handle();
      colocated_key(org.tenant_id, PrincipalRow::TABLE.get(), &h)
    };
    let mut change_li = vec![CdcChange::put(
      pkey(eve_role.role_id.get()),
      vec![0xff, 0x00, 0x13, 0x37],
      Tso::ZERO,
      Tso::new(400),
    )];
    // Include 500 repeated corrupt/revoking entries to exercise O(U) HashMap deduplication.
    change_li.extend((0..500_u64).map(|idx| {
      CdcChange::put(
        pkey(10_000 + (idx % 128)),
        vec![0xaa, 0xbb],
        Tso::ZERO,
        Tso::new(401 + idx),
      )
    }));

    push_batch(CdcChangeBatch {
      slot: KeyspaceSlot::Sys,
      resolved_ts: Tso::new(1000),
      change_li,
    });
    instance.infra_tick().await?;
    assert!(
      eve_session.is_terminated(),
      "corrupt PrincipalRow CDC payload must terminate active sessions fail-closed"
    );
    let diag = eve_session
      .execute_simple(
        "SELECT 1",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .expect_err("terminated session must reject further statements");
    assert_eq!(diag.sqlstate, "57P01");
    Ok(())
  })
}

#[test]
fn r3l9_03_multicore_broadcasts_all_invalidation_on_tenant_cdc_failure_and_saturation() -> TestResult
{
  run_ctrl_test(|| async {
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        worker_core_cnt: 2,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let (mut instance, ctrl, _raw) = ctrl_instance(cfg).await?;
    let engine = instance.engine_handle();
    let (_, tid) = seed_tid(&engine, "mc_t", "mc_db").await?;
    drain_watch_all(&instance);
    ctrl.fail_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(500)));
    instance.infra_tick().await?;
    yield_rounds(8).await;
    assert_cdc_err(&mut instance).await?;
    assert_all_cores_invalidated(&instance, "apply_cdc failure");

    ctrl.fail_next.set(false);
    push_batch(empty_batch(Tso::new(501)));
    instance.infra_tick().await?;
    drain_watch_all(&instance);

    // Pause the worker on one tenant task, then saturate all 64 FIFO slots.
    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(502)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    for b in 0..65_u64 {
      let s = 10_001 + b * 64;
      push_batch(tenant_batch(s..s + 64, Tso::new(10_000 + b)));
    }
    let mut sat_err = None;
    for _ in 0..80 {
      drain_watch_all(&instance);
      if let Err(err) = instance.infra_tick().await {
        sat_err = Some(err);
        break;
      }
    }
    assert!(matches!(
      sat_err.ok_or("queue saturation must surface CDC gap recovery")?,
      AnydbError::Cdc(_)
    ));
    assert_all_cores_invalidated(&instance, "queue saturation");
    ctrl.resume_notify.notify_one();
    yield_rounds(8).await;
    Ok(())
  })
}

#[test]
fn r3l9_03_instance_drop_stops_worker_without_retaining_plane_rc() -> TestResult {
  run_ctrl_test(|| async {
    let (mut instance, ctrl, _raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let plane_weak = Rc::downgrade(engine.tenant_plane());
    let (_, tid) = seed_tid(&engine, "drop_t", "drop_db").await?;
    ctrl.read_seq.borrow_mut().clear();

    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(600)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1]);
    assert!(plane_weak.strong_count() >= 2);
    drop(engine);
    drop(instance);
    yield_rounds(8).await;
    assert_eq!(plane_weak.strong_count(), 0);
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1]);
    assert!(plane_weak.upgrade().is_none());
    Ok(())
  })
}

#[test]
fn r3l9_03_tenant_cdc_retry_buffer_fences_saturation_and_recovers() -> TestResult {
  run_ctrl_test(|| async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org_id, tid) = seed_tid(&engine, "fence_t", "fence_db").await?;
    // A decodable tenant row keeps synthetic events out of the revocation path.
    let admin_plane = TenantPlane::new(raw)?;
    let cap = CtrlInstance::TENANT_CDC_RETRY_FENCE;

    // Park the worker in flight so every bounded FIFO slot fills up.
    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(700)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;
    // The first queued task also carries the real tenant for post-fence recovery.
    push_batch(tenant_batch(
      [tid.get()].into_iter().chain(20_000..20_063),
      Tso::new(701),
    ));
    for idx in 2..=64_u64 {
      push_batch(tenant_batch(
        (0..64).map(|n| 20_000 + idx * 100 + n),
        Tso::new(700 + idx),
      ));
    }
    for _ in 0..512 {
      if BATCH_QUEUE.with(|q| q.borrow().is_empty()) {
        break;
      }
      drain_watch_all(&instance);
      instance.infra_tick().await?;
    }
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));

    // Include the cached real tenant so `replay_failed` exercises KV I/O
    // when `ctrl.fail_next` is armed, and exceed the fence by 128 entries.
    push_batch(tenant_batch(
      [tid.get()].into_iter().chain(30_001..30_128 + cap as u64),
      Tso::new(900),
    ));
    assert_cdc_err(&mut instance).await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));
    // The fence keeps `gap_ts` set, so the next tick rebuilds from the checkpoint.
    assert_cdc_err(&mut instance).await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));

    // Resume the parked worker so its paused apply finishes before the failure
    // below is injected and the replay cannot block on it.
    ctrl.resume_notify.notify_one();
    yield_rounds(128).await;

    // A failing replay re-pushes the same tenants and cannot exceed the fence.
    ctrl.fail_next.set(true);
    push_batch(tenant_batch(40_000..40_128, Tso::new(901)));
    assert_cdc_err(&mut instance).await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));

    // Recovery drains the fenced buffer and pending tasks re-apply the tenant.
    ctrl.fail_next.set(false);
    admin_plane.set_suspended(TenantId::ROOT, tid, true).await?;
    push_batch(empty_batch(Tso::new(902)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert!(engine.revoke_status(org_id).complete);
    assert_watch_clean(&mut instance, 903).await?;
    yield_until(4096, || engine.tenant_plane().cached_gate(tid).suspended).await;
    assert!(
      engine.tenant_plane().cached_gate(tid).suspended,
      "fenced tenant must converge on fresh KV state after the fence recovers"
    );
    Ok(())
  })
}
