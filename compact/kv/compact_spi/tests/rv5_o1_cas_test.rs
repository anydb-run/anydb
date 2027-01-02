use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::pin,
  task::{Context, Poll},
  time::Duration,
};
use std::{rc::Rc, thread};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

#[derive(Clone)]
struct TestWake;

impl RemoteWake for TestWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct TestDriver;

impl IoDriver for TestDriver {
  type Wake = TestWake;

  fn local_wake(&self) -> Self::Wake {
    TestWake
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
}

fn block_on<F: Future>(fut: F) -> F::Output {
  Executor::new(Rc::new(TestDriver)).block_on(Box::pin(fut))
}

#[derive(Clone)]
struct ListCountingObjStore {
  inner: MemObjStore,
  list_page_cnt: Rc<Cell<usize>>,
  yield_before_put: Rc<Cell<bool>>,
}

impl ListCountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      list_page_cnt: Rc::new(Cell::new(0)),
      yield_before_put: Rc::new(Cell::new(false)),
    }
  }

  fn set_yield_before_put(&self, on: bool) {
    self.yield_before_put.set(on);
  }

  fn list_pages(&self) -> usize {
    self.list_page_cnt.get()
  }

  fn reset_list_pages(&self) {
    self.list_page_cnt.set(0);
  }
}

async fn yield_once() {
  let mut yielded = false;
  poll_fn(|cx| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}

impl ObjStore for ListCountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.yield_before_put.get() {
      yield_once().await;
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.list_page_cnt.set(self.list_page_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn o1_head_acmp_zero_list_page_after_5000_heartbeats_and_monotonic_sst_alloc() {
  block_on(Box::pin(async {
    let obj = ListCountingObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "shard-o1").with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };

    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(10), SstId(20)], 1, fence, 100)
      .await
      .unwrap();
    let claimed = store.claim_job("w-1", 200).await.unwrap().unwrap();
    assert_eq!(claimed.id, job.id);

    for seq in 1..=5000_u64 {
      store
        .heartbeat_job(
          claimed.id,
          "w-1",
          claimed.epoch,
          CompactProgress {
            job_id: claimed.id,
            processed_byte: seq * 128,
            total_byte: 5000 * 128,
            output_sst_li: Vec::new(),
            updated_ms: 200 + seq,
          },
        )
        .await
        .unwrap();
    }

    obj.reset_list_pages();
    let rec = store.load_record().await.unwrap();
    assert_eq!(
      obj.list_pages(),
      0,
      "load_record must be O(1) without list_page"
    );
    assert_eq!(rec.state.version, 5002);
    assert_eq!(rec.next_sst_id, 21);

    let updated = store
      .heartbeat_job(
        claimed.id,
        "w-1",
        claimed.epoch,
        CompactProgress {
          job_id: claimed.id,
          processed_byte: 5001 * 128,
          total_byte: 5001 * 128,
          output_sst_li: Vec::new(),
          updated_ms: 6000,
        },
      )
      .await
      .unwrap();
    assert_eq!(updated.heartbeat_ms, 6000);
    assert_eq!(obj.list_pages(), 0, "heartbeat_job must not call list_page");

    // Verify monotonic persisted next_sst_id across a fresh CompactionsStore instance.
    let a1 = store.alloc_output_sst_id(1).await.unwrap();
    assert_eq!(a1, 21);
    let store_reloaded = CompactionsStore::new(obj.clone(), "shard-o1");
    let a2 = store_reloaded.alloc_output_sst_id(1).await.unwrap();
    assert_eq!(a2, 22);
    assert_eq!(obj.list_pages(), 0);

    // CAS conflict still triggers against stale version under head.acmp IfVersion.
    let snap = store.load_latest().await.unwrap();
    let _committed = store
      .commit_state(snap.version, snap.clone())
      .await
      .unwrap();
    assert!(matches!(
      store.commit_state(snap.version, snap).await,
      Err(CompactErr::CasConflict)
    ));
  }));
}

#[test]
fn m01_10000_consecutive_cas_versions_double_claim_winner_and_stale_token_rejected() {
  block_on(Box::pin(async {
    let obj = ListCountingObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "shard-m01").with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };

    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(2)], 1, fence, 10)
      .await
      .unwrap();

    // Concurrent interleaved double-claim: both read v1 before put, only one wins CAS.
    obj.set_yield_before_put(true);
    let store_a = store.clone();
    let store_b = store.clone();
    let f1 = store_a.claim_job("w-a", 20);
    let f2 = store_b.claim_job("w-b", 21);
    let (res_a, res_b) = futures_join2(f1, f2).await;
    obj.set_yield_before_put(false);
    let claimed = match (res_a, res_b) {
      (Ok(Some(c)), Err(CompactErr::CasConflict)) => c,
      (Err(CompactErr::CasConflict), Ok(Some(c))) => c,
      other => panic!("expected 1 winner + 1 CasConflict, got {other:?}"),
    };
    assert_eq!(claimed.id, job.id);

    // 10,000 consecutive CAS heartbeat versions without stalls or list_page scans.
    obj.reset_list_pages();
    for seq in 1..=10_000_u64 {
      let updated = store
        .heartbeat_job(
          claimed.id,
          claimed.worker_id.as_deref().unwrap(),
          claimed.epoch,
          CompactProgress {
            job_id: claimed.id,
            processed_byte: seq,
            total_byte: 10_000,
            output_sst_li: Vec::new(),
            updated_ms: 100 + seq,
          },
        )
        .await
        .unwrap();
      assert_eq!(updated.heartbeat_ms, 100 + seq);
    }
    assert_eq!(obj.list_pages(), 0);
    let latest = store.load_latest().await.unwrap();
    assert_eq!(latest.version, 10_002);

    // Reclaim bumps job epoch; old claim token must have 0 successful mutations/commits.
    let reclaimed = store.reclaim_stale_jobs(50_000, 1_000).await.unwrap();
    assert_eq!(reclaimed, vec![claimed.id]);
    assert!(matches!(
      store
        .mark_compacted(
          claimed.id,
          claimed.worker_id.as_deref().unwrap(),
          claimed.epoch,
          vec![SstId(99)],
          50_001,
        )
        .await,
      Err(CompactErr::StaleEpoch { .. })
    ));
  }));
}

#[test]
fn gv5_74_reclaim_and_claim_retries_cas_conflict_and_exhausts_cleanly() {
  block_on(Box::pin(async {
    let inner = MemObjStore::default();
    let fail_cnt = Rc::new(Cell::new(0_usize));

    #[derive(Clone)]
    struct ConflictOnceStore {
      inner: MemObjStore,
      put_conflicts_left: Rc<Cell<usize>>,
    }

    impl ObjStore for ConflictOnceStore {
      async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
        let left = self.put_conflicts_left.get();
        if left > 0 && key.as_str().ends_with("head.acmp") {
          self.put_conflicts_left.set(left - 1);
          return Err(anydb_spi_obj::ObjErr::VersionConflict {
            expected: 1,
            actual: 2,
          });
        }
        self.inner.put(key, data, cond).await
      }
      async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
        self.inner.get(key).await
      }
      async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
        self.inner.range_read(key, range).await
      }
      async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
        self.inner.head(key).await
      }
      async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
        self.inner.delete(key, cond).await
      }
      async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
        self.inner.list_page(req).await
      }
      async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
        self.inner.fence_epoch(scope, epoch).await
      }
    }

    let obj = ConflictOnceStore {
      inner,
      put_conflicts_left: Rc::clone(&fail_cnt),
    };
    let store = CompactionsStore::new(obj.clone(), "gv5-74-cas");
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 1,
    };
    let planned = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence, 10)
      .await
      .unwrap();

    // Two transient VersionConflicts must transparently retry and succeed.
    fail_cnt.set(2);
    let claimed = store
      .reclaim_and_claim_job("w-retry", 20, 1_000)
      .await
      .unwrap()
      .expect("reclaim_and_claim_job should recover after transient CAS conflicts");
    assert_eq!(claimed.job.id, planned.id);
    assert_eq!(fail_cnt.get(), 0);

    // Exhausting retry budget must surface CompactErr::CasConflict cleanly.
    let _ = store
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, fence, 30)
      .await
      .unwrap();
    fail_cnt.set(100);
    let err = store
      .reclaim_and_claim_job("w-exhaust", 40, 1_000)
      .await
      .expect_err("persistent CAS conflict must return CasConflict");
    assert!(
      matches!(err, CompactErr::CasConflict),
      "expected CompactErr::CasConflict, got {err:?}"
    );
  }));
}

async fn futures_join2<A, B, FA, FB>(fa: FA, fb: FB) -> (A, B)
where
  FA: Future<Output = A>,
  FB: Future<Output = B>,
{
  let mut fa = pin!(fa);
  let mut fb = pin!(fb);
  let mut out_a = None;
  let mut out_b = None;
  poll_fn(|cx: &mut Context<'_>| {
    if out_a.is_none()
      && let Poll::Ready(v) = fa.as_mut().poll(cx)
    {
      out_a = Some(v);
    }
    if out_b.is_none()
      && let Poll::Ready(v) = fb.as_mut().poll(cx)
    {
      out_b = Some(v);
    }
    if out_a.is_some() && out_b.is_some() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  (out_a.unwrap(), out_b.unwrap())
}
