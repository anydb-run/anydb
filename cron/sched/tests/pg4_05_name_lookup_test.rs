use std::{cell::Cell, future::Future, pin::Pin, rc::Rc, thread, time::Duration};

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{CronAction, CronEngineKind, CronJobMeta, CronService, CronStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, JobId, TenantId};
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};
use hlc_clock::HlcTs;

#[derive(Clone)]
struct SleepWake;

impl RemoteWake for SleepWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct SleepDriver;

impl IoDriver for SleepDriver {
  type Wake = SleepWake;

  fn local_wake(&self) -> Self::Wake {
    SleepWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      thread::sleep(dur);
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

// Type-erase test futures so `block_on` coroutines stay shallow under default recursion limits.
fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

fn block_on<T>(fut: Pin<Box<dyn Future<Output = T> + '_>>) -> T {
  Executor::new(Rc::new(SleepDriver)).block_on(fut)
}

#[derive(Clone, Default)]
struct IoStats {
  get_cnt: Rc<Cell<usize>>,
  scan_cnt: Rc<Cell<usize>>,
  scanned_items: Rc<Cell<usize>>,
}

impl IoStats {
  fn reset(&self) {
    self.get_cnt.set(0);
    self.scan_cnt.set(0);
    self.scanned_items.set(0);
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  stats: IoStats,
}

impl CountingKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      stats: IoStats::default(),
    }
  }
}

struct CountingKvTxn<T> {
  inner: T,
  stats: IoStats,
}

impl<T: KvTxn> KvTxn for CountingKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.stats.get_cnt.set(self.stats.get_cnt.get() + 1);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .stats
      .get_cnt
      .set(self.stats.get_cnt.get() + key_li.len());
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    let pairs = self.inner.scan(range, deadline).await?;
    self
      .stats
      .scanned_items
      .set(self.stats.scanned_items.get() + pairs.len());
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    let status = self.inner.scan_into(range, out, deadline).await?;
    self
      .stats
      .scanned_items
      .set(self.stats.scanned_items.get() + out.len());
    Ok(status)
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
    self.inner.set_txn_source(txn_source)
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

impl KvStore for CountingKvStore {
  type Txn = CountingKvTxn<<MemKvStore as KvStore>::Txn>;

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
    self.stats.get_cnt.set(self.stats.get_cnt.get() + 1);
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.stats.get_cnt.set(self.stats.get_cnt.get() + 1);
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .stats
      .get_cnt
      .set(self.stats.get_cnt.get() + key_li.len());
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    let pairs = self.inner.scan(range, read_ts, deadline).await?;
    self
      .stats
      .scanned_items
      .set(self.stats.scanned_items.get() + pairs.len());
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    self
      .stats
      .scanned_items
      .set(self.stats.scanned_items.get() + out.len());
    Ok(status)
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
    Ok(CountingKvTxn {
      inner,
      stats: self.stats.clone(),
    })
  }
}

fn make_job(tenant_id: TenantId, job_id: u64, name: &str) -> CronJobMeta {
  make_job_owned(tenant_id, job_id, "", name)
}

fn make_job_owned(tenant_id: TenantId, job_id: u64, username: &str, name: &str) -> CronJobMeta {
  CronJobMeta {
    job_id: JobId::new(job_id).unwrap(),
    tenant_id,
    username: Box::from(username),
    name: Box::from(name),
    expr: Box::from("*/5 * * * *"),
    tz_offset_sec: 0,
    action: CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("app"),
      cmd: Box::from(format!("SELECT {job_id}")),
    },
    enabled: true,
    next_fire_sec: 1_700_000_000 + i64::try_from(job_id).unwrap_or(0),
  }
}

#[test]
fn name_lookup_and_remove_use_unique_index_without_full_tenant_scan() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let store = KvCronStore::new(kv.clone());
    let t10 = TenantId::new(10).unwrap();
    let t20 = TenantId::new(20).unwrap();

    for idx in 1..=1_050u64 {
      let name = if idx == 777 {
        String::from("target-job")
      } else {
        format!("filler-{idx:04}")
      };
      store.upsert_job(make_job(t10, idx, &name)).await.unwrap();
    }
    store
      .upsert_job(make_job(t20, 9_001, "target-job"))
      .await
      .unwrap();

    kv.stats.reset();
    let hit = store.get_job_by_name(t10, "", "target-job").await.unwrap();
    assert_eq!(hit.as_ref().map(|j| j.job_id.get()), Some(777));
    assert_eq!(
      hit.as_ref().map(|j| j.action.clone()),
      Some(CronAction::EngineCmd {
        engine: CronEngineKind::Pg,
        db_name: Box::from("app"),
        cmd: Box::from("SELECT 777"),
      })
    );
    assert_eq!(kv.stats.scan_cnt.get(), 0, "get_job_by_name must not scan");
    assert_eq!(kv.stats.scanned_items.get(), 0);
    assert!(kv.stats.get_cnt.get() <= 4);

    let other_tenant = store.get_job_by_name(t20, "", "target-job").await.unwrap();
    assert_eq!(other_tenant.as_ref().map(|j| j.job_id.get()), Some(9_001));

    kv.stats.reset();
    assert!(
      store
        .get_job_by_name(t10, "", "non-existent")
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(kv.stats.scan_cnt.get(), 0);

    kv.stats.reset();
    assert!(
      store
        .remove_job_by_name(t10, "", "target-job")
        .await
        .unwrap()
    );
    assert!(
      kv.stats.scanned_items.get() <= 2,
      "remove_job_by_name must not scan all {} jobs (scanned_items={})",
      1_050,
      kv.stats.scanned_items.get()
    );
    assert!(
      !store
        .remove_job_by_name(t10, "", "target-job")
        .await
        .unwrap()
    );
    assert!(
      store
        .get_job_by_name(t10, "", "target-job")
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(
      store
        .get_job_by_name(t20, "", "target-job")
        .await
        .unwrap()
        .map(|j| j.job_id.get()),
      Some(9_001)
    );
  }));
}

#[test]
fn unschedule_by_name_scopes_owner_and_uses_single_index_lookup() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(11).unwrap();

    for idx in 1..=10_000u64 {
      let (username, name) = if idx == 7_777 {
        ("alice", String::from("nightly"))
      } else {
        ("filler", format!("filler-{idx:05}"))
      };
      store
        .upsert_job(make_job_owned(tenant, idx, username, &name))
        .await
        .unwrap();
    }
    store
      .upsert_job(make_job_owned(tenant, 10_001, "bob", "nightly"))
      .await
      .unwrap();

    kv.stats.reset();
    assert!(
      store
        .unschedule_by_name(tenant, "alice", "nightly")
        .await
        .unwrap()
    );
    assert!(
      kv.stats.scanned_items.get() <= 2,
      "unschedule_by_name must not scan the 10k tenant jobs (scanned_items={})",
      kv.stats.scanned_items.get()
    );
    assert!(
      kv.stats.scan_cnt.get() <= 2,
      "unexpected scans during unschedule_by_name: {}",
      kv.stats.scan_cnt.get()
    );
    assert!(
      kv.stats.get_cnt.get() <= 4,
      "unexpected point lookups during unschedule_by_name: {}",
      kv.stats.get_cnt.get()
    );
    assert!(
      store
        .get_job_by_name(tenant, "alice", "nightly")
        .await
        .unwrap()
        .is_none()
    );
    let bob_job = store
      .get_job_by_name(tenant, "bob", "nightly")
      .await
      .unwrap()
      .unwrap();
    assert_eq!(bob_job.job_id.get(), 10_001);
    assert!(
      !store
        .unschedule_by_name(tenant, "alice", "nightly")
        .await
        .unwrap()
    );
  }));
}
