//! r8k2a: permanently rejected GC tasks must be quarantined, not deleted.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_catalog::{Catalog, gc_task_key};
use anydb_ddl::{GcQueue, GcRoute, table_range};
use anydb_spi_kv::{KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

use super::common::{
  TestCluster, TestResult, TestStore, TestTxn, abort_token, advance_gc, arm_gc_lease, backend,
  drain_run, table_gc_task,
};

#[derive(Clone)]
struct RejectDeleteStore {
  inner: TestStore,
  reject: Rc<Cell<bool>>,
}

impl KvStore for RejectDeleteStore {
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
    if self.reject.get() {
      return Err(KvErr::InvalidRange);
    }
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
fn r8k2a_permanent_rejection_is_quarantined_and_can_resume() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let range = table_range(4096);
    // More than the small-range bound forces the task onto range destruction.
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_024_u32 + 1 {
      let mut key = range.0.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((codec.pack_key(&key), Some(vec![1_u8])));
    }
    cluster.commit_write(write_li).await?;

    let mut queue = GcQueue::new();
    queue
      .persist(&codec, &kv, &table_gc_task(1, 4096, 1_000), budget)
      .await?;
    queue
      .persist(&codec, &kv, &table_gc_task(2, 5120, 1_000), budget)
      .await?;
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    let reject = Rc::new(Cell::new(true));
    let faulty = RejectDeleteStore {
      inner: kv.clone(),
      reject: Rc::clone(&reject),
    };
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &faulty,
        safe,
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(
      done, 1,
      "the later empty task retires while the rejected task is quarantined"
    );
    assert!(cluster.destroy_li().is_empty());

    let left = queue.pending_li(&kv, budget).await?;
    assert_eq!(left.len(), 1, "the rejected task stays queryable");
    assert_eq!(left[0].task_id, 1);
    assert_eq!(left[0].range_li, vec![range.clone()]);
    let catalog = Catalog::new(backend(&cluster)?)?;
    assert!(
      catalog
        .get_raw(&gc_task_key(codec.id().get(), 1_000, 1, 1), budget)
        .await?
        .is_none(),
      "the rejected task left the active key namespace"
    );

    // Clearing the permanent rejection lets the quarantined task resume, destroy
    // its range, and close out its durable row without losing track of it.
    reject.set(false);
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &faulty,
        safe,
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1);
    assert_eq!(
      cluster.destroy_li(),
      vec![(codec.pack_key(&range.0), codec.pack_key(&range.1))]
    );
    assert!(
      queue.pending_li(&kv, budget).await?.is_empty(),
      "the recovered quarantined task is closed out"
    );
    Ok(())
  }))
}
