//! Durable DDL shard lease behaviour across TTL expiry and takeover.
//!
//! A batch slower than `DEFAULT_DDL_LEASE_MS` must renew its own expired row
//! instead of failing a job no peer has claimed. Once another worker commits a
//! takeover, that same worker is fenced on the bumped epoch by the CAS of the
//! same transaction that carries its write.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, ColId, IndexId, LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{
  DdlLease, FIRST_USER_OID, IndexMeta, IndexState, SYS_DDL_JOB, commit_mutation_li,
  ddl_shard_lease_key,
};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlKind, DdlQueue,
  Error as DdlError, load_table, shard_of,
};
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult,
  MutationEntry, ReadMode, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::TableStore;
use anydb_tuple::{TABLE_PREFIX, encode_i64};
use hio::MockRuntime;

use super::common::{
  DB_ID, RecordingPd, SCHEMA_ID, TestResult, abort_token, backend, begin, call, pd_req, row_a,
  row_n, seed_parent, table_meta,
};

const OWNER_A: [u8; 16] = [7; 16];
const OWNER_B: [u8; 16] = [8; 16];
const REQUEST_SOURCE: &str = "internal_ddl";

async fn read_lease(backend: &MockTiKvClient, shard: u16) -> Result<Option<DdlLease>, String> {
  let ts = backend.tso().await.map_err(|err| err.to_string())?;
  let raw = backend
    .get(GetReq {
      key_li: vec![ddl_shard_lease_key(shard)],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|err| err.to_string())?
    .into_iter()
    .next()
    .flatten();
  raw
    .as_deref()
    .map(DdlLease::decode)
    .transpose()
    .map_err(|err| err.to_string())
}

/// Moves the durable row past its expiry without any takeover.
async fn expire(backend: &MockTiKvClient, shard: u16) -> Result<(), String> {
  let mut lease = read_lease(backend, shard)
    .await?
    .ok_or_else(|| String::from("shard lease row is missing"))?;
  lease.expire_ts_ms = 0;
  let key = ddl_shard_lease_key(shard);
  commit_mutation_li(
    backend,
    vec![MutationEntry::put(&key, &lease.encode())],
    &key,
    TimeoutBudget::empty(),
    REQUEST_SOURCE,
  )
  .await
  .map(|_| ())
  .map_err(|err| err.to_string())
}

/// Backend that hands the shard to a rival worker on the first backfill scan.
///
/// The takeover commits after the builder's snapshot `ts`, so the builder's
/// lease-fenced batch can only fail on the storage CAS.
#[derive(Clone)]
struct StealBackend {
  inner: MockTiKvClient,
  state: Rc<RefCell<StealState>>,
  table: (u64, u64, u64),
}

/// Arming state of one [`StealBackend`].
struct StealState {
  armed: bool,
  row_prefix: Vec<u8>,
}

impl StealBackend {
  fn new(inner: MockTiKvClient, row_prefix: Vec<u8>, table: (u64, u64, u64)) -> Self {
    Self {
      inner,
      state: Rc::new(RefCell::new(StealState {
        armed: true,
        row_prefix,
      })),
      table,
    }
  }

  /// Installs the rival worker as the table lock owner.
  ///
  /// The row is written with a future expiry and a bumped epoch, which is the
  /// exact state a real takeover leaves behind for the previous owner.
  async fn takeover(&self) {
    let mut key = Vec::with_capacity(14 + 24);
    key.push(TABLE_PREFIX);
    key.extend_from_slice(&encode_i64(SYS_DDL_JOB));
    key.extend_from_slice(b"_r");
    key.push(b'l');
    for part in [self.table.0, self.table.1, self.table.2] {
      key.extend_from_slice(&part.to_be_bytes());
    }
    let mut raw = Vec::with_capacity(4 + 32);
    raw.extend_from_slice(&[2, 0, 0, 32]);
    raw.extend_from_slice(&OWNER_B);
    raw.extend_from_slice(&2_u64.to_be_bytes());
    raw.extend_from_slice(&u64::MAX.to_be_bytes());
    commit_mutation_li(
      &self.inner,
      vec![MutationEntry::put(&key, &raw)],
      &key,
      TimeoutBudget::empty(),
      REQUEST_SOURCE,
    )
    .await
    .expect("the rival must install its table lock");
  }
}

impl KvIdentity for StealBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for StealBackend {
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

impl KvClient for StealBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let fire = {
      let state = self.state.borrow();
      state.armed && req.begin.starts_with(state.row_prefix.as_slice())
    };
    if fire {
      self.state.borrow_mut().armed = false;
      self.takeover().await;
    }
    self.inner.scan(req).await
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

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

#[test]
fn expired_lease_stays_owned_until_a_takeover_bumps_the_epoch() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let queue = DdlQueue::new(
      backend.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new(OWNER_A),
      DEFAULT_DDL_LEASE_MS,
    )
    .map_err(|err| err.to_string())?;
    let shard = queue.shard_of(1);
    let lease = queue
      .try_lease(shard, budget)
      .await?
      .ok_or_else(|| String::from("shard busy"))?;
    let mut job = DdlJob::new(1, 1, DB_ID, SCHEMA_ID, 4, DdlKind::CreateIndex);
    job.payload = vec![0; 20];
    queue
      .submit(&job, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;

    // TTL expiry alone must not fail a slow batch: the row still names this
    // owner and epoch.
    expire(&backend, shard).await?;
    lease
      .validate(budget)
      .await
      .map_err(|err| err.to_string())?;
    lease.renew(budget).await.map_err(|err| err.to_string())?;
    expire(&backend, shard).await?;
    queue
      .checkpoint(&job, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;
    let renewed = read_lease(&backend, shard)
      .await?
      .ok_or_else(|| String::from("shard lease row is missing"))?;
    assert!(
      renewed.expire_ts_ms > 0,
      "a checkpoint must renew the expired lease it still owns"
    );
    assert_eq!(renewed.lease_epoch, lease.lease_epoch());

    // A final slow batch skips its checkpoint, so archiving runs with an expiry
    // that elapsed while nobody else claimed the shard; it must still commit.
    expire(&backend, shard).await?;
    queue
      .archive(&job, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      queue
        .pending(shard, budget)
        .await
        .map_err(|err| err.to_string())?
        .is_empty()
    );
    assert_eq!(
      queue
        .history(shard, budget)
        .await
        .map_err(|err| err.to_string())?
        .len(),
      1
    );

    let mut next = DdlJob::new(2, 1, DB_ID, SCHEMA_ID, 4, DdlKind::CreateIndex);
    next.payload = vec![0; 20];
    queue
      .submit(&next, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;

    // A rival may take over only the expired row, and the takeover bumps the
    // epoch so the previous owner is fenced on every later operation.
    expire(&backend, shard).await?;
    let rival = DdlQueue::new(
      backend.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new(OWNER_B),
      DEFAULT_DDL_LEASE_MS,
    )
    .map_err(|err| err.to_string())?;
    let rival_lease = rival
      .try_lease(shard, budget)
      .await?
      .ok_or_else(|| String::from("rival could not take over the expired lease"))?;
    assert!(rival_lease.lease_epoch() > lease.lease_epoch());

    assert!(matches!(
      lease.validate(budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      lease.renew(budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      queue.checkpoint(&next, &lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    let mut later = DdlJob::new(3, 1, DB_ID, SCHEMA_ID, 4, DdlKind::CreateIndex);
    later.payload = vec![0; 20];
    assert!(matches!(
      queue.submit(&later, &lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      queue.archive(&next, &lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    Ok(())
  })
}

#[test]
fn fenced_backfill_stops_on_takeover_without_rolling_back_the_index() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    let budget = TimeoutBudget::empty();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 4, 1024, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    for handle in 2..=64_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;

    let admin = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    admin.create_table(&meta, budget).await?;

    let shard = shard_of(1, DEFAULT_DDL_SHARD_CNT);
    let stealing = StealBackend::new(backend(&cluster)?, store.row_prefix(), (1, DB_ID, 4));
    let builder = DdlExecutor::new(stealing, DEFAULT_DDL_SHARD_CNT, 1)?;
    let index_id = IndexId::new(21);
    let index = IndexMeta::new(
      index_id,
      "idx_name",
      FIRST_USER_OID + 40,
      vec![ColId::new(2)],
    );
    let token = abort_token();
    let err = builder
      .create_index(&meta, index, ColId::new(1), 4, pd_req(&pd, call(&token)))
      .await;
    assert!(
      matches!(err, Err(DdlError::LeaseLost)),
      "a takeover committed after the backfill snapshot must fence the batch"
    );

    // The fenced builder must not roll the descriptor back: the in-progress
    // index belongs to the new lease owner, which resumes and cleans it.
    let loaded = load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 4, budget)
      .await
      .map_err(|err| err.to_string())?
      .ok_or_else(|| String::from("the fenced builder removed the table"))?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::WriteReorg),
      "the fenced builder must leave the in-progress index untouched"
    );
    assert!(
      builder
        .gc_pending_li(budget)
        .await
        .map_err(|err| err.to_string())?
        .is_empty(),
      "the fenced builder must not queue the index range for GC"
    );
    assert_eq!(
      builder
        .queue()
        .pending(shard, budget)
        .await
        .map_err(|err| err.to_string())?
        .len(),
      1,
      "the fenced builder must leave its running job to the new owner"
    );
    assert!(
      builder
        .queue()
        .history(shard, budget)
        .await
        .map_err(|err| err.to_string())?
        .is_empty(),
      "the fenced builder must not archive its job"
    );
    Ok(())
  })
}
