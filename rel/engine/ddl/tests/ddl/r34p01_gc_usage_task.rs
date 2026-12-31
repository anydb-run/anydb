//! r34p01: paged GC storage-accounting tasks accumulate raw byte deductions.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_catalog::{gc_task_key, gc_task_prefix};
use anydb_ddl::{Error as DdlError, GcBound, GcQueue, GcRoute, GcTask, GcTaskCtx, table_range};
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, UsageDeltaRow, UsageDeltaRowKey};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelRow, RelTable, RowBuilder, RowKeyAad, SpiRowCodec};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, KeyspaceId, RowScratch};
use anydb_store::KvRelTable;
use hio::MockRuntime;
use hlc_clock::HlcTs;
use ordkey::prefix_end;

use super::common::{
  TestCluster, TestResult, TestStore, TestTxn, abort_token, advance_gc, arm_gc_lease, backend,
  drain_run, drained,
};

fn usage_row_key(org_id: u64, db_id: u64, hour_ts: u64) -> TestResult<Vec<u8>> {
  let usage_key = UsageDeltaRowKey {
    writer_epoch: 0,
    tenant_id: org_id,
    subject_kind: 2,
    subject_id: db_id,
    engine_id: EngineId::PG.get(),
    hour_ts,
  };
  let tbl = KvRelTable::new(USAGE_DELTA_SCHEMA.to_table_meta());
  Ok(
    tbl
      .row_key(&usage_key.shard_key(), &usage_key.to_handle())
      .map_err(|e| format!("row_key: {e}"))?
      .into_vec(),
  )
}

fn encode_usage_row(org_id: u64, db_id: u64, hour_ts: u64, byte_cnt: i64) -> TestResult<Vec<u8>> {
  let row = UsageDeltaRow {
    tenant_id: org_id,
    subject_kind: 2,
    subject_id: db_id,
    engine_id: EngineId::PG.get(),
    hour_ts,
    byte_cnt,
    ..UsageDeltaRow::default()
  };
  let kv_key = usage_row_key(org_id, db_id, hour_ts)?;
  let mut buf = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut builder = RowBuilder::new_with_aad(&mut buf, aad);
  row
    .encode(&mut builder)
    .map_err(|e| format!("encode row: {e}"))?;
  Ok(buf)
}

fn decode_usage_row(kv_key: &[u8], raw: &[u8]) -> TestResult<UsageDeltaRow> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .map_err(|e| format!("decode row: {e}"))?;
  Ok(UsageDeltaRow::decode(&decoded).map_err(|e| format!("decode usage delta: {e}"))?)
}

/// Injects one concurrent committed write to `target_key` right when the usage task
/// reads `target_key`, forcing any non-transactional read-modify-write to lose the update.
#[derive(Clone)]
struct RaceUsageStore {
  inner: TestStore,
  target_key: Vec<u8>,
  inject_val: Vec<u8>,
  armed: Rc<Cell<bool>>,
}

struct RaceUsageTxn {
  inner: TestTxn,
  writer: TestStore,
  target_key: Vec<u8>,
  inject_val: Vec<u8>,
  armed: Rc<Cell<bool>>,
}

impl RaceUsageStore {
  fn new(inner: TestStore, target_key: Vec<u8>, inject_val: Vec<u8>) -> Self {
    Self {
      inner,
      target_key,
      inject_val,
      armed: Rc::new(Cell::new(true)),
    }
  }
}

async fn inject_concurrent_put(store: &TestStore, key: &[u8], val: &[u8]) -> KvResult<()> {
  let mut txn = store.begin(None).await?;
  let fence = store.shard_fence(key)?;
  txn.put(key.to_vec(), val.to_vec())?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

impl KvTxn for RaceUsageTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    let out = self.inner.get(key, deadline).await?;
    if key == self.target_key.as_slice() && self.armed.replace(false) {
      inject_concurrent_put(&self.writer, &self.target_key, &self.inject_val).await?;
    }
    Ok(out)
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

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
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

impl KvStore for RaceUsageStore {
  type Txn = RaceUsageTxn;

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
    let out = self.inner.get(key, read_ts, deadline).await?;
    if key == self.target_key.as_slice() && self.armed.replace(false) {
      inject_concurrent_put(&self.inner, &self.target_key, &self.inject_val).await?;
    }
    Ok(out)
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
    Ok(RaceUsageTxn {
      inner: self.inner.begin(deadline).await?,
      writer: self.inner.clone(),
      target_key: self.target_key.clone(),
      inject_val: self.inject_val.clone(),
      armed: Rc::clone(&self.armed),
    })
  }
}

async fn drain_with_store<B: KvStore + Clone>(
  queue: &mut GcQueue,
  codec: &anydb_spi_type::KeyspaceCodec,
  cluster: &TestCluster,
  kv: &B,
  safe_point: GcBound,
  abort: &hio_sync::AbortToken,
) -> TestResult<usize> {
  let stamp = arm_gc_lease(kv, codec.id().get()).await?;
  Ok(
    queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: cluster,
        },
        codec,
        kv,
        safe_point,
        drain_run(stamp, abort),
      )
      .await?,
  )
}

#[test]
fn usage_task_roundtrips_subranges_and_sign() -> TestResult {
  let phys = 1024;
  let mut task = GcTask::usage(GcTaskCtx {
    task_id: 7,
    org_id: 3,
    drop_start_ts: 11,
    phys_table_id: phys,
    db_id: 19,
    at_hour: 2_001,
    adding: false,
    range_li: vec![(table_range(phys).0, table_range(phys).1)],
  });
  task.drop_ts = 10;
  let decoded = GcTask::decode(&task.encode()?)?;
  assert_eq!(decoded, task);
  Ok(())
}

#[test]
fn usage_task_pages_across_drains_and_emits_negative_storage_delta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let (table_start, _) = table_range(4096);
    let mut begin = table_start.clone();
    begin.extend_from_slice(b"a");
    let mut end = table_start;
    end.extend_from_slice(b"z");
    let mut write_li = Vec::with_capacity(1_501);
    let mut expected_byte = 0_u64;
    for id in 0..1_500_u32 {
      let mut key = begin.clone();
      key.extend_from_slice(&id.to_be_bytes());
      expected_byte = expected_byte.saturating_add(
        u64::try_from(key.len())
          .unwrap_or(u64::MAX)
          .saturating_add(3),
      );
      write_li.push((codec.pack_key(&key), Some(vec![1_u8; 3])));
    }
    cluster.commit_write(write_li).await?;
    let scan_ts = cluster.tso_one().await?;
    let task_hour = scan_ts / 3_600_000;
    let mut task = GcTask::usage(GcTaskCtx {
      task_id: 9,
      org_id: 5,
      drop_start_ts: 11,
      phys_table_id: 4096,
      db_id: 7,
      at_hour: task_hour,
      adding: false,
      range_li: vec![(begin, end)],
    });
    task.drop_start_ts = scan_ts.saturating_add(1);
    task.drop_ts = 1_000;
    GcQueue::new().persist(&codec, &kv, &task, budget).await?;
    let mut queue = GcQueue::new();
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    let task_key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    assert!(kv.get(&task_key, None, None).await?.is_none());
    let expected_key = usage_row_key(5, 7, task_hour)?;
    let usage_prefix = expected_key.clone();
    let usage_end = prefix_end(&usage_prefix).ok_or("usage prefix has no successor")?;
    let pair_li = kv
      .scan(&KeyRange::forward(usage_prefix, usage_end, 16), None, None)
      .await?;
    assert_eq!(pair_li.len(), 1);
    assert_eq!(pair_li[0].key, expected_key);
    let row = decode_usage_row(&pair_li[0].key, &pair_li[0].val)?;
    assert_eq!(row.tenant_id, 5);
    assert_eq!(row.subject_kind, 2);
    assert_eq!(row.subject_id, 7);
    assert_eq!(row.engine_id, EngineId::PG.get());
    assert_eq!(row.hour_ts, task_hour);
    assert_eq!(
      row.byte_cnt,
      -i64::try_from(expected_byte).unwrap_or(i64::MAX)
    );
    let task_prefix = gc_task_prefix();
    let task_end = prefix_end(&task_prefix).ok_or("GC task prefix has no successor")?;
    let task_pair_li = kv
      .scan(&KeyRange::forward(task_prefix, task_end, 16), None, None)
      .await?;
    assert!(
      task_pair_li.is_empty(),
      "retired usage task must clear its page sequence progress row"
    );
    Ok(())
  }))
}

#[test]
fn usage_task_preserves_concurrent_usage_delta_updates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();

    let (t1_start, t1_end) = table_range(4096);
    let (t2_start, t2_end) = table_range(4097);
    let mut write_li = Vec::with_capacity(40);
    let mut expected_byte_t1 = 0_u64;
    let mut expected_byte_t2 = 0_u64;
    for id in 0..20_u32 {
      let mut k1 = t1_start.clone();
      k1.extend_from_slice(&id.to_be_bytes());
      expected_byte_t1 += u64::try_from(k1.len() + 4).map_err(|_| "len overflow")?;
      write_li.push((codec.pack_key(&k1), Some(vec![1_u8; 4])));

      let mut k2 = t2_start.clone();
      k2.extend_from_slice(&id.to_be_bytes());
      expected_byte_t2 += u64::try_from(k2.len() + 5).map_err(|_| "len overflow")?;
      write_li.push((codec.pack_key(&k2), Some(vec![2_u8; 5])));
    }
    cluster.commit_write(write_li).await?;

    let scan_ts = cluster.tso_one().await?;
    let task_hour = scan_ts / 3_600_000;
    let delta_key = usage_row_key(5, 7, task_hour)?;
    let concurrent_val = encode_usage_row(5, 7, task_hour, 50_000)?;
    let racing_kv = RaceUsageStore::new(kv.clone(), delta_key.clone(), concurrent_val);

    let mut t1 = GcTask::usage(GcTaskCtx {
      task_id: 21,
      org_id: 5,
      drop_start_ts: scan_ts.saturating_add(1),
      phys_table_id: 4096,
      db_id: 7,
      at_hour: task_hour,
      adding: false,
      range_li: vec![(t1_start, t1_end)],
    });
    t1.drop_ts = 1_000;
    let mut t2 = GcTask::usage(GcTaskCtx {
      task_id: 22,
      org_id: 5,
      drop_start_ts: scan_ts.saturating_add(1),
      phys_table_id: 4097,
      db_id: 7,
      at_hour: task_hour,
      adding: false,
      range_li: vec![(t2_start, t2_end)],
    });
    t2.drop_ts = 1_000;

    let mut queue = GcQueue::new();
    queue.persist(&codec, &kv, &t1, budget).await?;
    queue.persist(&codec, &kv, &t2, budget).await?;
    let abort = abort_token();

    // Pass 1: `t1` hits the concurrent write race and aborts via CAS conflict (0 retired, 2 pending).
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drain_with_store(&mut queue, &codec, &cluster, &racing_kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 2);

    // Pass 2: `t1` commits its page delta on top of `+50_000` and advances its cursor.
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drain_with_store(&mut queue, &codec, &cluster, &racing_kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 2);

    // Pass 3: `t1` retires on empty remaining scan (+1), and `t2` commits its page delta.
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drain_with_store(&mut queue, &codec, &cluster, &racing_kv, safe, &abort).await?,
      1
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);

    // Pass 4: `t2` retires on empty remaining scan (+1).
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drain_with_store(&mut queue, &codec, &cluster, &racing_kv, safe, &abort).await?,
      1
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());

    let stored = kv
      .get(&delta_key, None, None)
      .await?
      .ok_or("missing usage_delta row")?;
    let row = decode_usage_row(&delta_key, &stored)?;
    let expected_total = 50_000_i64
      - i64::try_from(expected_byte_t1).map_err(|_| "t1 overflow")?
      - i64::try_from(expected_byte_t2).map_err(|_| "t2 overflow")?;
    assert_eq!(row.byte_cnt, expected_total);
    Ok(())
  }))
}

#[test]
fn usage_task_fails_closed_on_corrupt_or_overflow_delta_without_empty_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let abort = abort_token();

    let (t_start, t_end) = table_range(4098);
    let mut k1 = t_start.clone();
    k1.extend_from_slice(&1_u32.to_be_bytes());
    cluster
      .commit_write(vec![(codec.pack_key(&k1), Some(vec![7_u8; 8]))])
      .await?;

    let scan_ts = cluster.tso_one().await?;
    let task_hour = scan_ts / 3_600_000;
    let delta_key = usage_row_key(6, 8, task_hour)?;

    // Case 1: corrupt existing R03 row value must fail closed and leave bytes intact.
    let corrupt_bytes = b"corrupt_r03_row_bytes".to_vec();
    cluster
      .commit_write(vec![(
        codec.pack_key(&delta_key),
        Some(corrupt_bytes.clone()),
      )])
      .await?;

    let mut task = GcTask::usage(GcTaskCtx {
      task_id: 31,
      org_id: 6,
      drop_start_ts: scan_ts.saturating_add(1),
      phys_table_id: 4098,
      db_id: 8,
      at_hour: task_hour,
      adding: false,
      range_li: vec![(t_start, t_end)],
    });
    task.drop_ts = 1_000;
    let mut queue = GcQueue::new();
    queue.persist(&codec, &kv, &task, budget).await?;
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let corrupt_res = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &kv,
        safe,
        drain_run(stamp, &abort),
      )
      .await;
    assert!(
      matches!(
        corrupt_res,
        Err(DdlError::Base(_) | DdlError::Store(_) | DdlError::InvalidJob(_))
      ),
      "expected corrupt R03 row error, got {corrupt_res:?}"
    );
    assert_eq!(kv.get(&delta_key, None, None).await?, Some(corrupt_bytes));
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);

    // Case 2: i64::MIN underflow must fail closed instead of saturating or writing empty bytes.
    let min_val = encode_usage_row(6, 8, task_hour, i64::MIN)?;
    cluster
      .commit_write(vec![(codec.pack_key(&delta_key), Some(min_val.clone()))])
      .await?;
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let overflow_res = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &kv,
        safe,
        drain_run(stamp, &abort),
      )
      .await;
    assert!(
      matches!(
        overflow_res,
        Err(DdlError::InvalidJob(msg)) if msg.contains("overflow")
      ),
      "expected overflow InvalidJob error, got {overflow_res:?}"
    );
    assert_eq!(kv.get(&delta_key, None, None).await?, Some(min_val));
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    Ok(())
  }))
}
