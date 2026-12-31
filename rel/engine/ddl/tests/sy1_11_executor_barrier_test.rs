//! Cross-core KV safe-point barrier integration tests for online `index_backfill`
//! and `flashback_shared` (`SY1_11`).

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc, time::Instant};

use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, NodeId, OrgId, OwnedDatum, RoleId, SchemaId,
  TSO_LOGICAL_BIT, TableId, TierPolicy, TimeoutBudget, hlc_to_tso_u64, tso_physical_ms,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, NodeLease,
  ReplicaIdentity, SYS_GC_LEASE, TableMeta, advisory_owner_raw, db_key, node_lease_key, schema_key,
  table_prefix_with,
};
use anydb_cdc::SafePointRegistration;
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, GC_LIFE_TIME_MS, GcAdvance,
  GcBound, GcLeaseStamp, GcPrefix, GcQueue, GcRun, GcTask, SafePointPlane, SafePointReq,
  SafePointSet, kv_gc_bound, table_range,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceSlot, SqlType};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, spawn_local};
use hio_sync::{AbortSource, Notify};
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type BarrierSlot = (u32, String, u64);

const ORG_ID: u64 = 1;
const DB_ID: u64 = 2;
const SCHEMA_ID: u64 = 3;
const BASE_CLOCK_MS: u64 = 1_000_000;

/// Reads one durable `SYS_GC_LEASE` KV barrier row of `keyspace_id` and decodes
/// its 16-byte big-endian `(safe_point_ts, expire_ts_ms)` payload.
async fn read_kv_barrier_row(
  kv: &ScopedMemKvStore,
  keyspace_id: u32,
  barrier_id: &str,
) -> TestResult<Option<(u64, u64)>> {
  let mut key = table_prefix_with(SYS_GC_LEASE, 1 + 4 + barrier_id.len());
  key.push(b'b');
  key.extend_from_slice(&keyspace_id.to_be_bytes());
  key.extend_from_slice(barrier_id.as_bytes());
  let Some(raw) = kv.get(&key, None, None).await? else {
    return Ok(None);
  };
  if raw.len() != 16 {
    return Err("durable GC barrier row must be 16 bytes".into());
  }
  let mut first = [0_u8; 8];
  first.copy_from_slice(&raw[..8]);
  let mut second = [0_u8; 8];
  second.copy_from_slice(&raw[8..]);
  Ok(Some((
    u64::from_be_bytes(first),
    u64::from_be_bytes(second),
  )))
}

#[derive(Clone, Default)]
struct SpySafePoint {
  inner: Rc<SafePointSet>,
  armed: Rc<RefCell<Option<BarrierSlot>>>,
}

impl SpySafePoint {
  fn new() -> Self {
    Self::default()
  }

  fn armed_slot(&self) -> Option<BarrierSlot> {
    self.armed.borrow().clone()
  }
}

impl SafePointPlane for SpySafePoint {
  fn gc_bound(&self, keyspace_id: u32) -> anydb_ddl::Result<GcBound> {
    self.inner.gc_bound(keyspace_id)
  }

  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.inner.advance_txn_safe_point(keyspace_id, target, now)
  }

  fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.inner.advance_gc_safe_point(keyspace_id, target, now)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    *self.armed.borrow_mut() = Some((keyspace_id, barrier_id.to_owned(), barrier_ts));
    self
      .inner
      .set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, now)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> anydb_ddl::Result<Option<u64>> {
    self.inner.delete_barrier(keyspace_id, barrier_id, now)
  }
}

#[derive(Clone)]
struct PauseScanStore {
  inner: ScopedMemKvStore,
  pause: Rc<Cell<bool>>,
  paused_ts: Rc<Cell<u64>>,
  hit_pause: Rc<Notify>,
  unpause: Rc<Notify>,
}

impl PauseScanStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      pause: Rc::new(Cell::new(false)),
      paused_ts: Rc::new(Cell::new(0)),
      hit_pause: Rc::new(Notify::new()),
      unpause: Rc::new(Notify::new()),
    }
  }
}

impl KvStore for PauseScanStore {
  type Txn = ScopedMemKvTxn;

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
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if self.pause.get()
      && let Some(ts) = read_ts
      && let Ok(tso) = hlc_to_tso_u64(ts)
    {
      self.paused_ts.set(tso);
      self.hit_pause.notify_one();
      while self.pause.get() {
        self.unpause.notified().await;
      }
    }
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
    self.inner.begin(deadline).await
  }
}

fn table_meta(table_id: u64, phys_table_id: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(ORG_ID),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: format!("t_sy1_11_{table_id}").into(),
    pg_oid: FIRST_USER_OID + table_id as u32,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "val", SqlType::Text),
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

async fn seed_parent_and_lease(
  kv: &ScopedMemKvStore,
  node_id: u64,
) -> TestResult<(LeaseOwnerId, GcLeaseStamp)> {
  let budget = TimeoutBudget::empty();
  let catalog = Catalog::new(kv.clone())?;
  let database = DatabaseMeta {
    db_id: DatabaseId::new(DB_ID),
    name: "db".into(),
    ..DatabaseMeta::default()
  };
  catalog
    .put_raw(&db_key(ORG_ID, DB_ID), &database.encode()?, budget)
    .await?;
  catalog
    .put_raw(&schema_key(ORG_ID, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;
  let node = NodeId::new(node_id).ok_or("invalid node id")?;
  let lock_owner = advisory_owner_raw(node, 0);
  let node_lease = NodeLease {
    node_id: node,
    owner_id: lock_owner,
    expire_ts_ms: u64::MAX,
    applied_control_ts: 0,
    oldest_active_start_ts: 0,
  };
  catalog
    .put_raw(&node_lease_key(node.get()), &node_lease.encode(), budget)
    .await?;

  let ks = kv.codec().id().get();
  let gc_owner = LeaseOwnerId::new([0x5A_u8; 16]);
  let gc_lease = catalog
    .acquire_gc_lease(ks, gc_owner, 0, 3_600_000, budget)
    .await?
    .ok_or("acquire_gc_lease")?;
  let stamp = GcLeaseStamp {
    keyspace_id: ks,
    owner_id: gc_owner.get(),
    lease_epoch: gc_lease.lease_epoch,
  };
  Ok((lock_owner, stamp))
}

async fn insert_sample_rows(kv: &ScopedMemKvStore, meta: &TableMeta, val: &str) -> TestResult<u64> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  store.insert(
    &mut txn,
    &Handle::Int(1),
    &[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text(val.into())),
    ],
  )?;
  let _ = txn.commit().await?;
  let probe = kv.begin(None).await?;
  let ts = hlc_to_tso_u64(probe.start_ts())?;
  probe.rollback().await?;
  Ok(ts)
}

fn gc_task(task_id: u64, phys_table_id: i64, drop_ts: u64) -> GcTask {
  GcTask {
    task_id,
    org_id: ORG_ID,
    prefix: GcPrefix::Sql(phys_table_id),
    drop_start_ts: drop_ts,
    drop_ts,
    range_li: vec![table_range(phys_table_id)],
    keyspace_id: 0,
    slot: KeyspaceSlot::Sys,
  }
}

#[test]
fn index_backfill_kv_barrier_clamps_cross_core_gc_and_cleans_up_on_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(BASE_CLOCK_MS, 0));
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let codec = raw_kv.codec().clone();
    let (_, stamp) = seed_parent_and_lease(&raw_kv, 1).await?;

    let meta = table_meta(10, 5200);
    let exec_setup = DdlExecutor::new(raw_kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(codec.clone())
      .with_sys_keyspace(codec.clone());
    exec_setup
      .create_table(&meta, TimeoutBudget::empty())
      .await?;
    let _ = insert_sample_rows(&raw_kv, &meta, "before").await?;

    let paused_store = PauseScanStore::new(raw_kv.clone());
    paused_store.pause.set(true);
    let pause_ctl = paused_store.clone();
    let exec_core1 = DdlExecutor::new(paused_store, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(codec.clone())
      .with_sys_keyspace(codec.clone())
      .with_local_watermark(1, |commit_ts| Some(commit_ts.unwrap_or(u64::MAX)));

    let idx = IndexMeta::new(
      IndexId::new(21),
      "idx_val",
      FIRST_USER_OID + 50,
      vec![ColId::new(2)],
    );
    let abort = AbortSource::new();
    let token = abort.token();
    let sp_core1 = SpySafePoint::new();
    let sp_core1_c = sp_core1.clone();
    let meta_c = meta.clone();
    let idx_task = spawn_local(async move {
      exec_core1
        .create_index(
          &meta_c,
          idx,
          ColId::new(1),
          64,
          SafePointReq {
            safe_point: &sp_core1_c,
            req: DdlCall {
              budget: TimeoutBudget::empty(),
              abort: &token,
            },
          },
        )
        .await
    });

    pause_ctl.hit_pause.notified().await;
    let barrier_ts = pause_ctl.paused_ts.get();
    assert!(barrier_ts > 0);
    let (ks_id, barrier_id, armed_ts) = sp_core1
      .armed_slot()
      .ok_or("index backfill never armed a safe-point barrier")?;
    assert_eq!(armed_ts, barrier_ts);

    // `create_index` itself must persist the KV barrier through `KvBackfillBarrier`
    // so another core observes the clamp without sharing the local safe-point plane.
    let (persisted_ts, persisted_exp) = read_kv_barrier_row(&raw_kv, ks_id, &barrier_id)
      .await?
      .ok_or("index backfill never persisted a durable KV barrier row")?;
    assert_eq!(persisted_ts, barrier_ts);
    assert!(
      persisted_exp > tso_physical_ms(barrier_ts),
      "persisted KV barrier must expire after its own barrier timestamp"
    );

    // Core 0 runs GC advancement with its own empty `SafePointSet` while backfill holds the KV barrier.
    let mut queue_core0 = GcQueue::new();
    let budget = TimeoutBudget::empty();
    let barrier_ms = tso_physical_ms(barrier_ts);
    // Simulated mid-flight renewal of the already verified barrier: renewing at
    // `barrier_ms + 300_000` with a 600s TTL keeps the row live once the clock
    // advances to `barrier_ms + GC_LIFE_TIME_MS + 1_000`.
    cluster
      .store()
      .set_clock(HlcTs::new(barrier_ms + 300_000, 0));
    SafePointSet::new()
      .set_kv_barrier(&raw_kv, (ks_id, &barrier_id), barrier_ts, 600, budget)
      .await?;
    cluster
      .store()
      .set_clock(HlcTs::new(barrier_ms + GC_LIFE_TIME_MS + 1_000, 0));
    let drop_ts = barrier_ts.saturating_add(10 << TSO_LOGICAL_BIT);
    let candidate_ts = barrier_ts.saturating_add(100 << TSO_LOGICAL_BIT);
    queue_core0
      .persist(&codec, &raw_kv, &gc_task(101, 9900, drop_ts), budget)
      .await?;

    let sp_core0 = SafePointSet::new();
    let gc_abort = AbortSource::new();
    let gc_token = gc_abort.token();
    queue_core0
      .advance_and_drain(
        &codec,
        &sp_core0,
        &raw_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: candidate_ts,
            ttl: 60,
          },
          budget,
          abort: &gc_token,
        },
      )
      .await?;
    assert!(
      queue_core0.last_safe_point() <= barrier_ts,
      "durable KV backfill barrier must clamp isolated core 0 GC safe point"
    );
    assert_eq!(queue_core0.pending_li(&raw_kv, budget).await?.len(), 1);

    // Abort backfill mid-flight and confirm the KV barrier is cleaned up cleanly.
    abort.abort();
    pause_ctl.pause.set(false);
    pause_ctl.unpause.notify_one();
    assert!(idx_task.await?.is_err());
    assert!(
      read_kv_barrier_row(&raw_kv, ks_id, &barrier_id)
        .await?
        .is_none(),
      "aborting the backfill must remove its durable KV barrier row"
    );

    queue_core0
      .advance_and_drain(
        &codec,
        &sp_core0,
        &raw_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: candidate_ts,
            ttl: 60,
          },
          budget,
          abort: &gc_token,
        },
      )
      .await?;
    assert_eq!(queue_core0.last_safe_point(), candidate_ts);
    assert!(queue_core0.pending_li(&raw_kv, budget).await?.is_empty());
    Ok(())
  }))
}

#[test]
fn flashback_shared_kv_barrier_clamps_cross_core_gc_cleans_up_and_enforces_floor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(BASE_CLOCK_MS, 0));
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let codec = raw_kv.codec().clone();
    let (lock_owner, stamp) = seed_parent_and_lease(&raw_kv, 1).await?;

    let meta = table_meta(11, 5300);
    let exec_setup = DdlExecutor::new(raw_kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(codec.clone())
      .with_sys_keyspace(codec.clone());
    exec_setup
      .create_table(&meta, TimeoutBudget::empty())
      .await?;
    let target_ts = insert_sample_rows(&raw_kv, &meta, "alpha").await?;

    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = SqlTxn::begin(raw_kv.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    store
      .update(
        &mut txn,
        &Handle::Int(1),
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (ColId::new(2), OwnedDatum::Text("beta".into())),
        ],
      )
      .await?;
    txn.commit().await?;

    // Move the cluster clock past `target_ts + GC_LIFE_TIME_MS` so GC advancement
    // reaches `candidate_ts > target_ts` once flashback releases its KV barrier.
    let target_ms = tso_physical_ms(target_ts);
    cluster
      .store()
      .set_clock(HlcTs::new(target_ms + GC_LIFE_TIME_MS + 1_000, 0));

    let paused_store = PauseScanStore::new(raw_kv.clone());
    paused_store.pause.set(true);
    let pause_ctl = paused_store.clone();
    let exec_core1 = DdlExecutor::new(paused_store, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(codec.clone())
      .with_sys_keyspace(codec.clone());

    let abort = AbortSource::new();
    let token = abort.token();
    let sp_core1 = SafePointSet::new();
    let meta_c = meta.clone();
    let fb_task = spawn_local(async move {
      exec_core1
        .flashback_shared(
          &sp_core1,
          &meta_c,
          target_ts,
          lock_owner,
          DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &token,
          },
        )
        .await
    });

    pause_ctl.hit_pause.notified().await;

    let mut queue_core0 = GcQueue::new();
    let budget = TimeoutBudget::empty();
    let drop_ts = target_ts.saturating_add(10 << TSO_LOGICAL_BIT);
    let candidate_ts = target_ts.saturating_add(100 << TSO_LOGICAL_BIT);
    queue_core0
      .persist(&codec, &raw_kv, &gc_task(102, 9901, drop_ts), budget)
      .await?;

    let sp_core0 = SafePointSet::new();
    let gc_abort = AbortSource::new();
    let gc_token = gc_abort.token();
    queue_core0
      .advance_and_drain(
        &codec,
        &sp_core0,
        &raw_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: candidate_ts,
            ttl: 60,
          },
          budget,
          abort: &gc_token,
        },
      )
      .await?;
    assert!(
      queue_core0.last_safe_point() <= target_ts,
      "durable KV flashback barrier must clamp isolated core 0 GC safe point"
    );
    assert_eq!(queue_core0.pending_li(&raw_kv, budget).await?.len(), 1);

    // Let flashback complete and release its KV barrier.
    pause_ctl.pause.set(false);
    pause_ctl.unpause.notify_one();
    let outcome = fb_task.await??;
    assert_eq!(outcome.applied_n, 1);

    queue_core0
      .advance_and_drain(
        &codec,
        &sp_core0,
        &raw_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: candidate_ts,
            ttl: 60,
          },
          budget,
          abort: &gc_token,
        },
      )
      .await?;
    assert_eq!(queue_core0.last_safe_point(), candidate_ts);
    assert!(queue_core0.pending_li(&raw_kv, budget).await?.is_empty());

    // A cold-started `SafePointSet` attempting flashback below the persisted KV watermark fails closed.
    let sp_cold = SafePointSet::new();
    let rejected = exec_setup
      .flashback_shared(
        &sp_cold,
        &meta,
        target_ts,
        lock_owner,
        DdlCall {
          budget,
          abort: &gc_token,
        },
      )
      .await;
    assert!(matches!(rejected, Err(DdlError::FlashbackRejected(_))));
    Ok(())
  }))
}

#[test]
fn kv_barrier_ttl_expiry_releases_gc_floor_clamp() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(BASE_CLOCK_MS, 0));
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let codec = raw_kv.codec().clone();
    let ks_id = codec.id().get();
    let budget = TimeoutBudget::empty();

    let target_ts = BASE_CLOCK_MS << TSO_LOGICAL_BIT;
    let target_ms = tso_physical_ms(target_ts);
    cluster
      .store()
      .set_clock(HlcTs::new(target_ms + GC_LIFE_TIME_MS + 1_000, 0));
    let (_, stamp) = seed_parent_and_lease(&raw_kv, 1).await?;

    let barrier = SafePointRegistration::new(&codec, KeyspaceSlot::Sys, 3, 1);
    let barrier_id = barrier.service_id().to_owned();
    SafePointSet::new()
      .set_kv_barrier(&raw_kv, (ks_id, &barrier_id), target_ts, 30, budget)
      .await?;
    let (armed_ts, armed_exp) = read_kv_barrier_row(&raw_kv, ks_id, &barrier_id)
      .await?
      .ok_or("armed KV barrier row must exist")?;
    assert_eq!(armed_ts, target_ts);
    assert!(armed_exp > target_ms);

    let mut queue = GcQueue::new();
    let drop_ts = target_ts.saturating_add(10 << TSO_LOGICAL_BIT);
    let candidate_ts = target_ts.saturating_add(100 << TSO_LOGICAL_BIT);
    queue
      .persist(&codec, &raw_kv, &gc_task(103, 9902, drop_ts), budget)
      .await?;

    let gc_abort = AbortSource::new();
    let gc_token = gc_abort.token();
    queue
      .advance_and_drain(
        &codec,
        &SafePointSet::new(),
        &raw_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: candidate_ts,
            ttl: 60,
          },
          budget,
          abort: &gc_token,
        },
      )
      .await?;
    assert!(
      queue.last_safe_point() <= target_ts,
      "live KV barrier must clamp GC safe point to its arm timestamp"
    );
    assert_eq!(queue.pending_li(&raw_kv, budget).await?.len(), 1);
    assert!(
      read_kv_barrier_row(&raw_kv, ks_id, &barrier_id)
        .await?
        .is_some()
    );

    // Advance the clock past the 30s TTL without deleting the barrier row; the
    // next tick must prune the expired row and lift the clamp.
    cluster
      .store()
      .set_clock(HlcTs::new(target_ms + GC_LIFE_TIME_MS + 1_000 + 31_000, 0));
    queue
      .advance_and_drain(
        &codec,
        &SafePointSet::new(),
        &raw_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: candidate_ts,
            ttl: 60,
          },
          budget,
          abort: &gc_token,
        },
      )
      .await?;
    assert_eq!(queue.last_safe_point(), candidate_ts);
    assert!(queue.pending_li(&raw_kv, budget).await?.is_empty());
    assert!(
      read_kv_barrier_row(&raw_kv, ks_id, &barrier_id)
        .await?
        .is_none()
    );
    assert_eq!(
      kv_gc_bound(&raw_kv, ks_id, budget).await?.gc_safe_point,
      candidate_ts
    );
    Ok(())
  }))
}
