//! Shared fixtures, boxed KV instrumentation, and resource seeding helpers for `IF110` tests.

use core::{
  cell::Cell,
  future::{Future, pending},
  pin::Pin,
  time::Duration,
};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_obj_s3::S3BucketAdapter;
use anydb_pg_engine::PgEngineAdapter;
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub,
  ProvisionReq, ProvisionRes, RetireReq, TenantErr, TenantResult, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, PrincipalId, TenantId};
use anydb_srv::{
  config::DaemonCfg,
  role::ResolvedRoles,
  server::{
    ListenerHandle,
    kv_adapter::{NodeKvBackend, NodeKvTxn},
    node::{WitnessBootOpts, boot_node_obj, boot_node_witness_with_relay_and_cluster_identity},
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::NodeShardCtrlCmd,
    obj_adapter::NodeObjStore,
  },
};
use anydb_tenant::{Error, RESOURCE_RECOVERY_PAGE_LIMIT, ResourceArgs, TenantPlane};
use hio::{Either, select, time::timeout};
use hio_chan::mpmc;
use hio_sync::Notify;
use hlc_clock::HlcTs;

pub type Dl = Option<DeadlineMs>;
pub type Ts = Option<HlcTs>;
pub type KvOpt = KvResult<Option<Vec<u8>>>;
pub type KvOptLi = KvResult<Vec<Option<Vec<u8>>>>;
pub type KvPairLi = KvResult<Vec<KvPair>>;
pub type KvScan = KvResult<ScanStatus>;
pub type KvVer = KvResult<Option<VersionedVal>>;
pub type KvTs = KvResult<HlcTs>;
pub type KvU64 = KvResult<u64>;

#[inline(never)]
pub fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

#[derive(Default)]
pub struct ScanStats {
  pub scan_cnt: Cell<usize>,
  pub max_limit: Cell<usize>,
  pub max_batch_items: Cell<usize>,
  pub mutating_txns: Cell<usize>,
}

impl ScanStats {
  pub fn reset(&self) {
    self.scan_cnt.set(0);
    self.max_limit.set(0);
    self.max_batch_items.set(0);
    self.mutating_txns.set(0);
  }

  pub fn record_scan(&self, range: &KeyRange, items: usize) {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    if range.limit > self.max_limit.get() {
      self.max_limit.set(range.limit);
    }
    if items > self.max_batch_items.get() {
      self.max_batch_items.set(items);
    }
  }
}

#[derive(Clone)]
pub struct BoxedKv {
  pub inner: NodeKvBackend,
  pub stats: Rc<ScanStats>,
}

impl BoxedKv {
  pub fn new(inner: NodeKvBackend) -> Self {
    Self {
      inner,
      stats: Rc::new(ScanStats::default()),
    }
  }
}

pub struct BoxedKvTxn {
  inner: NodeKvTxn,
  stats: Rc<ScanStats>,
  wrote: bool,
}

impl KvTxn for BoxedKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Dl) -> KvOpt {
    box_fut(self.inner.get(key, deadline)).await
  }

  async fn batch_get(&self, key_li: &[&[u8]], deadline: Dl) -> KvOptLi {
    box_fut(self.inner.batch_get(key_li, deadline)).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Dl) -> KvPairLi {
    let pairs = box_fut(self.inner.scan(range, deadline)).await?;
    self.stats.record_scan(range, pairs.len());
    Ok(pairs)
  }

  async fn scan_into(&self, range: &KeyRange, out: &mut KvBatch, deadline: Dl) -> KvScan {
    let status = box_fut(self.inner.scan_into(range, out, deadline)).await?;
    self.stats.record_scan(range, out.len());
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.wrote = true;
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.wrote = true;
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.wrote = true;
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.wrote = true;
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Dl,
  ) -> KvResult<()> {
    box_fut(self.inner.lock_keys(key_li, mode, wait, deadline)).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    box_fut(self.inner.unlock_keys(key_li)).await
  }

  async fn commit(self, fence_li: &[ShardFence], deadline: Dl) -> KvResult<CommitRes> {
    if self.wrote {
      self
        .stats
        .mutating_txns
        .set(self.stats.mutating_txns.get() + 1);
    }
    box_fut(self.inner.commit(fence_li, deadline)).await
  }

  async fn rollback(self) -> KvResult<()> {
    box_fut(self.inner.rollback()).await
  }
}

impl KvStore for BoxedKv {
  type Txn = BoxedKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(&self, key: &[u8], read_ts: Ts, deadline: Dl) -> KvOpt {
    box_fut(self.inner.get(key, read_ts, deadline)).await
  }

  async fn get_versioned(&self, key: &[u8], read_ts: Ts, deadline: Dl) -> KvVer {
    box_fut(self.inner.get_versioned(key, read_ts, deadline)).await
  }

  async fn batch_get(&self, key_li: &[&[u8]], read_ts: Ts, deadline: Dl) -> KvOptLi {
    box_fut(self.inner.batch_get(key_li, read_ts, deadline)).await
  }

  async fn scan(&self, range: &KeyRange, read_ts: Ts, deadline: Dl) -> KvPairLi {
    let pairs = box_fut(self.inner.scan(range, read_ts, deadline)).await?;
    self.stats.record_scan(range, pairs.len());
    Ok(pairs)
  }

  async fn scan_into(&self, range: &KeyRange, read_ts: Ts, out: &mut KvBatch, dl: Dl) -> KvScan {
    let status = box_fut(self.inner.scan_into(range, read_ts, out, dl)).await?;
    self.stats.record_scan(range, out.len());
    Ok(status)
  }

  async fn write_batch(&self, fences: &[ShardFence], items: &[WriteItem], deadline: Dl) -> KvTs {
    self
      .stats
      .mutating_txns
      .set(self.stats.mutating_txns.get() + 1);
    box_fut(self.inner.write_batch(fences, items, deadline)).await
  }

  async fn delete_range(&self, fences: &[ShardFence], start: &[u8], end: &[u8], dl: Dl) -> KvU64 {
    self
      .stats
      .mutating_txns
      .set(self.stats.mutating_txns.get() + 1);
    box_fut(self.inner.delete_range(fences, start, end, dl)).await
  }

  async fn begin(&self, deadline: Dl) -> KvResult<Self::Txn> {
    let stats = Rc::clone(&self.stats);
    let inner = box_fut(self.inner.begin(deadline)).await?;
    Ok(BoxedKvTxn {
      inner,
      stats,
      wrote: false,
    })
  }
}

impl CdcSource for BoxedKv {
  async fn poll_cdc(&self, after: CdcCursor, limit: usize, deadline: Dl) -> KvResult<CdcPage> {
    box_fut(self.inner.poll_cdc(after, limit, deadline)).await
  }
}

#[derive(Clone)]
pub struct HangingPgAdapter {
  pub entered: Rc<Cell<bool>>,
  pub wake: Rc<Notify>,
}

impl EngineAdapterSpi for HangingPgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    PgEngineAdapter::validate_resource_name(name)
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    PgEngineAdapter::parse_config(bytes)
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    PgEngineAdapter::encode_credential(kind, bytes)
  }

  async fn provision(&self, _req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    self.entered.set(true);
    self.wake.notify_one();
    pending().await
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}

#[derive(Clone)]
pub struct HangingS3Adapter {
  pub entered: Rc<Cell<bool>>,
  pub wake: Rc<Notify>,
}

impl EngineAdapterSpi for HangingS3Adapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    S3BucketAdapter::validate_resource_name(name)
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    S3BucketAdapter::parse_config(bytes)
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    S3BucketAdapter::encode_credential(kind, bytes)
  }

  async fn provision(&self, _req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    self.entered.set(true);
    self.wake.notify_one();
    pending().await
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}

#[derive(Clone)]
pub struct CountingRetirePgAdapter {
  pub retire_calls: Rc<Cell<usize>>,
}

impl EngineAdapterSpi for CountingRetirePgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    PgEngineAdapter::validate_resource_name(name)
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    PgEngineAdapter::parse_config(bytes)
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    PgEngineAdapter::encode_credential(kind, bytes)
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    self.retire_calls.set(self.retire_calls.get() + 1);
    Ok(())
  }
}

#[derive(Clone)]
pub struct FailRetirePgAdapter {
  pub fail_next: Rc<Cell<usize>>,
}

impl EngineAdapterSpi for FailRetirePgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    PgEngineAdapter::validate_resource_name(name)
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    PgEngineAdapter::parse_config(bytes)
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    PgEngineAdapter::encode_credential(kind, bytes)
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    let rem = self.fail_next.get();
    if rem > 0 {
      self.fail_next.set(rem - 1);
      return Err(TenantErr::Backend(Box::from("injected retire failure")));
    }
    Ok(())
  }
}

pub fn resource_probe_key(tid: TenantId) -> Vec<u8> {
  let mut key = Vec::with_capacity(19);
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tid.get().to_be_bytes());
  key.extend_from_slice(&sys_table_id::RESOURCE.get().to_be_bytes());
  key.push(b'r');
  key
}

pub async fn try_read_resource_quota(kv: &NodeKvBackend, tid: TenantId) -> KvResult<u64> {
  let mut key = Vec::with_capacity(19);
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tid.get().to_be_bytes());
  key.extend_from_slice(&sys_table_id::RESOURCE.get().to_be_bytes());
  key.push(b'q');
  match box_fut(kv.get(&key, None, None)).await? {
    Some(bytes) => {
      let arr: [u8; 8] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| KvErr::Internal(Box::from("8-byte quota")))?;
      Ok(u64::from_be_bytes(arr))
    }
    None => Ok(0),
  }
}

pub async fn read_resource_quota(kv: &NodeKvBackend, tid: TenantId) -> u64 {
  box_fut(try_read_resource_quota(kv, tid))
    .await
    .expect("read quota")
}

pub async fn boot_kv_node(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
) -> (
  Shutdown,
  KvNodeMesh,
  NodeKvBackend,
  Option<NodeObjStore>,
  Vec<ListenerHandle>,
) {
  let stop = Shutdown::new();
  let mesh = KvNodeMesh::new(1, cfg.node.shard_count.unwrap_or(1));
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }
  let (obj, mut handle_li) = box_fut(boot_node_obj(cfg, roles, 0, &stop))
    .await
    .expect("obj");
  let witness = box_fut(boot_node_witness_with_relay_and_cluster_identity(
    cfg,
    roles,
    WitnessBootOpts {
      node_id: 1,
      core_idx: 0,
      relay: Some(mesh.witness().clone()),
      cluster_identity: None,
    },
    &stop,
  ))
  .await
  .expect("witness");
  handle_li.extend(witness);
  let (kv, kv_li) = box_fut(boot_node_kv_with_mesh(
    cfg,
    roles,
    NodeKvBootOpts {
      node_id: 1,
      core_idx: 0,
      obj: obj.clone(),
      mesh: Some(mesh.clone()),
    },
    &stop,
  ))
  .await
  .expect("kv");
  handle_li.extend(kv_li);
  let kv = kv.expect("kv store");
  (stop, mesh, kv, obj, handle_li)
}

async fn drain_shard_li(kv: &NodeKvBackend, mesh: &KvNodeMesh, shard_li: &[u64]) {
  let mut drain_ep = [0_u64; 2];
  for i in 0..256_u32 {
    let k = format!("if110-drain-{i}").into_bytes();
    if let Ok(f) = kv.shard_fence(&k)
      && f.shard.0 < 2
    {
      drain_ep[f.shard.0 as usize] = f.epoch.0;
    }
    if drain_ep[0] != 0 && drain_ep[1] != 0 {
      break;
    }
  }
  assert!(drain_ep[0] != 0 && drain_ep[1] != 0, "drain probe epochs");
  for &sid in shard_li {
    // Skip shards that are no longer held locally so repeated drains stay idempotent.
    if box_fut(mesh.lookup_shard_owner(sid)).await.is_none() {
      continue;
    }
    let (tx, rx) = mpmc::one_async();
    mesh
      .shard_ctrl_tx()
      .send(NodeShardCtrlCmd::Drain {
        shard_id: sid,
        expected_owner: 1,
        expected_epoch: drain_ep[sid as usize],
        reply: tx,
      })
      .await
      .expect("send drain");
    rx.recv().await.expect("recv drain").expect("drain shard");
  }
}

pub async fn drain_shards_0_1(kv: &NodeKvBackend, mesh: &KvNodeMesh) {
  drain_shard_li(kv, mesh, &[0, 1]).await;
}

/// Drains only shard 1 while keeping shard 0 owned for hashed global and object keys.
pub async fn drain_shard_1(kv: &NodeKvBackend, mesh: &KvNodeMesh) {
  drain_shard_li(kv, mesh, &[1]).await;
}

pub async fn find_shard1_tenant(
  plane: &TenantPlane<BoxedKv>,
  kv: &NodeKvBackend,
  prefix: &str,
) -> TenantId {
  for i in 0..64_u32 {
    let meta = box_fut(plane.create_tenant(
      TenantId::ROOT,
      TenantId::ROOT,
      &format!("{prefix}-{i}"),
      None,
    ))
    .await
    .expect("create tenant");
    let tid = TenantId::new(meta.tenant_id).expect("tid");
    let fence = kv
      .shard_fence(&resource_probe_key(tid))
      .expect("probe tenant shard");
    if fence.shard.0 == 1 {
      return tid;
    }
  }
  panic!("failed to find tenant hashing to shard 1");
}

pub async fn stage_suspended_provision<H: anydb_spi_tenant::EngineChain>(
  plane: &TenantPlane<BoxedKv>,
  hub: &EngineHub<H>,
  args: &ResourceArgs<'_>,
  entered: &Rc<Cell<bool>>,
  wake: &Rc<Notify>,
) {
  entered.set(false);
  let prov_fut = box_fut(plane.provision_resource(hub, args));
  let wait_entered = timeout(Duration::from_secs(5), async {
    while !entered.get() {
      wake.notified().await;
    }
  });
  match select(prov_fut, wait_entered).await {
    Either::Left(res) => panic!("hanging adapter unexpectedly completed: {res:?}"),
    Either::Right(Err(_)) => panic!("hanging adapter did not suspend within 5s"),
    Either::Right(Ok(())) => {}
  }
}

pub struct MixedSeedCounts {
  pub active_cnt: usize,
  pub interrupted_s3_cnt: usize,
  pub interrupted_pg_cnt: usize,
}

/// Seeds `> 3` pages (`RESOURCE_RECOVERY_PAGE_LIMIT * 3 + 18`) of mixed active,
/// interrupted-S3, and interrupted-PG resources with quota strictly bounded to total.
pub async fn seed_three_plus_pages_mixed(
  plane: &TenantPlane<BoxedKv>,
  tid: TenantId,
) -> MixedSeedCounts {
  let total_rows = RESOURCE_RECOVERY_PAGE_LIMIT * 3 + 18;
  box_fut(plane.mutate_tenant(TenantId::ROOT, tid, |m| {
    m.resource_limit = u32::try_from(total_rows).expect("resource limit fits u32");
  }))
  .await
  .expect("set tenant resource limit");

  let caller_pg = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let caller_s3 = AuthSession {
    engine_id: EngineId::S3,
    ..caller_pg.clone()
  };

  let real_hub = EngineHub::new(PgEngineAdapter).with(S3BucketAdapter);
  let pg_entered = Rc::new(Cell::new(false));
  let pg_wake = Rc::new(Notify::new());
  let hang_pg_hub = EngineHub::new(HangingPgAdapter {
    entered: Rc::clone(&pg_entered),
    wake: Rc::clone(&pg_wake),
  });
  let s3_entered = Rc::new(Cell::new(false));
  let s3_wake = Rc::new(Notify::new());
  let hang_s3_hub = EngineHub::new(HangingS3Adapter {
    entered: Rc::clone(&s3_entered),
    wake: Rc::clone(&s3_wake),
  });
  let fail_pg_next = Rc::new(Cell::new(0_usize));
  let fail_pg_hub = EngineHub::new(FailRetirePgAdapter {
    fail_next: Rc::clone(&fail_pg_next),
  });

  let mut active_cnt = 0_usize;
  let mut interrupted_s3_cnt = 0_usize;
  let mut interrupted_pg_cnt = 0_usize;

  for idx in 0..total_rows {
    if idx % 10 == 0 {
      if idx == 10 {
        // Also cover RESOURCE_RETIRING interrupted during explicit retire.
        let active = box_fut(plane.provision_resource(
          &real_hub,
          &ResourceArgs {
            caller: &caller_pg,
            namespace: "public",
            engine_id: EngineId::PG,
            name: &format!("retiring_db_{idx}"),
            config: b"{}",
            password: None,
          },
        ))
        .await
        .expect("provision db for retiring");
        fail_pg_next.set(1);
        let err =
          box_fut(plane.retire_resource(&fail_pg_hub, &caller_pg, active.resource_id, false))
            .await
            .expect_err("leave pg in RESOURCE_RETIRING");
        assert!(matches!(err, Error::Spi(TenantErr::Backend(_))));
      } else {
        box_fut(stage_suspended_provision(
          plane,
          &hang_pg_hub,
          &ResourceArgs {
            caller: &caller_pg,
            namespace: "public",
            engine_id: EngineId::PG,
            name: &format!("half_db_{idx}"),
            config: b"{}",
            password: None,
          },
          &pg_entered,
          &pg_wake,
        ))
        .await;
      }
      interrupted_pg_cnt += 1;
    } else if idx % 10 == 1 {
      box_fut(stage_suspended_provision(
        plane,
        &hang_s3_hub,
        &ResourceArgs {
          caller: &caller_s3,
          namespace: "s3",
          engine_id: EngineId::S3,
          name: &format!("half-bucket-{idx}"),
          config: b"",
          password: None,
        },
        &s3_entered,
        &s3_wake,
      ))
      .await;
      interrupted_s3_cnt += 1;
    } else if idx % 2 == 0 {
      box_fut(plane.provision_resource(
        &real_hub,
        &ResourceArgs {
          caller: &caller_pg,
          namespace: "public",
          engine_id: EngineId::PG,
          name: &format!("keep_db_{idx}"),
          config: b"{}",
          password: None,
        },
      ))
      .await
      .expect("provision active db");
      active_cnt += 1;
    } else {
      box_fut(plane.provision_resource(
        &real_hub,
        &ResourceArgs {
          caller: &caller_s3,
          namespace: "s3",
          engine_id: EngineId::S3,
          name: &format!("keep-bucket-{idx}"),
          config: b"",
          password: None,
        },
      ))
      .await
      .expect("provision active bucket");
      active_cnt += 1;
    }
  }

  MixedSeedCounts {
    active_cnt,
    interrupted_s3_cnt,
    interrupted_pg_cnt,
  }
}
