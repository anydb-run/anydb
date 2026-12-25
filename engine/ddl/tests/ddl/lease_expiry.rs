//! Durable DDL shard lease behaviour across TTL expiry and takeover.
//!
//! A batch slower than `DEFAULT_DDL_LEASE_MS` must renew its own expired row
//! instead of failing a job no peer has claimed. Once another worker commits a
//! takeover, that same worker is fenced on the bumped epoch by the CAS of the
//! same transaction that carries its write.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{ColId, IndexId, LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{
  CatalogMutation, DdlLease, FIRST_USER_OID, IndexMeta, IndexState, SYS_DDL_JOB,
  commit_mutation_li, ddl_shard_lease_key,
};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlKind, DdlQueue,
  Error as DdlError, load_table, shard_of,
};
use anydb_index::Handle;
use anydb_spi_kv::{KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::TableStore;
use anydb_tuple::TABLE_PREFIX;
use hio::MockRuntime;
use hlc_clock::HlcTs;
use ordkey::encode_i64_arr;

use super::common::{
  DB_ID, RecordingSafePoint, SCHEMA_ID, TestCluster, TestResult, TestStore, TestTxn, abort_token,
  backend, begin, call, row_a, row_n, safe_point_req, seed_parent, table_meta,
};

const OWNER_A: [u8; 16] = [7; 16];
const OWNER_B: [u8; 16] = [8; 16];

async fn read_lease(backend: &TestStore, shard: u16) -> Result<Option<DdlLease>, String> {
  let raw = backend
    .get(&ddl_shard_lease_key(shard), None, None)
    .await
    .map_err(|err| err.to_string())?;
  raw
    .as_deref()
    .map(DdlLease::decode)
    .transpose()
    .map_err(|err| err.to_string())
}

/// Moves the durable row past its expiry without any takeover.
async fn expire(backend: &TestStore, shard: u16) -> Result<(), String> {
  let mut lease = read_lease(backend, shard)
    .await?
    .ok_or_else(|| String::from("shard lease row is missing"))?;
  lease.expire_ts_ms = 0;
  let key = ddl_shard_lease_key(shard);
  commit_mutation_li(
    backend,
    vec![CatalogMutation::put(&key, &lease.encode())],
    TimeoutBudget::empty(),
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
  inner: TestStore,
  state: Rc<RefCell<StealState>>,
  table: (u64, u64, u64),
}

/// Arming state of one [`StealBackend`].
struct StealState {
  armed: bool,
  row_prefix: Vec<u8>,
}

impl StealBackend {
  fn new(inner: TestStore, row_prefix: Vec<u8>, table: (u64, u64, u64)) -> Self {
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
    key.extend_from_slice(&encode_i64_arr(SYS_DDL_JOB));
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
    let res = commit_mutation_li(
      &self.inner,
      vec![CatalogMutation::put(&key, &raw)],
      TimeoutBudget::empty(),
    )
    .await;
    let rival_ts = res.expect("the rival must install its table lock");
    assert!(rival_ts > 0);
  }
}

impl KvStore for StealBackend {
  type Txn = TestTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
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
    let fire = {
      let state = self.state.borrow();
      state.armed && range.start.starts_with(state.row_prefix.as_slice())
    };
    if fire {
      self.state.borrow_mut().armed = false;
      self.takeover().await;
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
    let fire = {
      let state = self.state.borrow();
      state.armed && range.start.starts_with(state.row_prefix.as_slice())
    };
    if fire {
      self.state.borrow_mut().armed = false;
      self.takeover().await;
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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

#[test]
fn expired_lease_stays_owned_until_a_takeover_bumps_the_epoch() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cluster = TestCluster::new();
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
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    let budget = TimeoutBudget::empty();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 4, 4096);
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
      .create_index(
        &meta,
        index,
        ColId::new(1),
        4,
        safe_point_req(&safe_point, call(&token)),
      )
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
