//! GV7_36 regression tests: `alloc_output_sst_id` and `alloc_job_output_sst_id` reject `u64`
//! overflow without wrapping or saturating, enforce `PutCond::fence`, and reject corrupt widths.

use core::{
  cell::RefCell,
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, thread::yield_now};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  CodecKind, DeleteCond, FenceReq, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    match pinned.as_mut().poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => yield_now(),
    }
  }
}

#[derive(Clone, Default)]
struct FenceSpyObj {
  inner: MemObjStore,
  next_id_fences: Rc<RefCell<Vec<Option<FenceReq>>>>,
}

impl ObjStore for FenceSpyObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/next_sst_id") {
      self.next_id_fences.borrow_mut().push(cond.fence.clone());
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

#[test]
fn gv7_36_alloc_output_sst_id_checked_add_overflow_and_corrupt_rejection() -> TestResult {
  block_on(async {
    let obj = FenceSpyObj::default();
    let store = CompactionsStore::new(obj.clone(), "36").with_epoch(Epoch(3));
    let key = store.next_sst_id_key()?;

    // 1. Corrupt/truncated counter width must fail with CorruptFormat.
    obj
      .inner
      .put(
        &key,
        &[1, 2, 3, 4],
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    let corrupt_err = store
      .alloc_output_sst_id(1)
      .await
      .err()
      .ok_or("truncated next_sst_id must fail")?;
    assert!(matches!(corrupt_err, CompactErr::CorruptFormat));

    // 2. Boundary allocation at `u64::MAX - 1` succeeds and advances stored counter to `u64::MAX`.
    obj
      .inner
      .put(
        &key,
        &(u64::MAX - 1).to_be_bytes(),
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    let last_valid = store.alloc_output_sst_id(0).await?;
    assert_eq!(last_valid, u64::MAX - 1);
    assert_eq!(obj.inner.get(&key).await?.data, u64::MAX.to_be_bytes());
    assert_eq!(
      obj.next_id_fences.borrow().as_slice(),
      &[Some(FenceReq::new("compact:36", Epoch(3)))]
    );

    // 3. Subsequent allocation at `u64::MAX` must fail hard instead of saturating and reusing IDs.
    let overflow_err = store
      .alloc_output_sst_id(0)
      .await
      .err()
      .ok_or("u64::MAX next_sst_id must return overflow error")?;
    assert!(matches!(overflow_err, CompactErr::Internal(_)));
    assert_eq!(obj.inner.get(&key).await?.data, u64::MAX.to_be_bytes());

    // 4. Explicit `min_floor_id == u64::MAX` also fails without mutating counter.
    obj
      .inner
      .put(
        &key,
        &10_u64.to_be_bytes(),
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    let floor_overflow_err = store
      .alloc_output_sst_id(u64::MAX)
      .await
      .err()
      .ok_or("min_floor_id u64::MAX must return overflow error")?;
    assert!(matches!(floor_overflow_err, CompactErr::Internal(_)));
    assert_eq!(obj.inner.get(&key).await?.data, 10_u64.to_be_bytes());

    // 5. Fence enforcement rejects stale-epoch writer on `next_sst_id`.
    obj.inner.fence_epoch(store.fence_scope(), Epoch(4)).await?;
    let stale_err = store
      .alloc_output_sst_id(0)
      .await
      .err()
      .ok_or("fenced epoch must reject alloc_output_sst_id")?;
    assert!(matches!(
      stale_err,
      CompactErr::StaleEpoch {
        expected: Epoch(4),
        actual: Epoch(3),
      }
    ));
    Ok(())
  })
}

#[test]
fn gv7_36_alloc_job_output_sst_id_rejects_u64_max_in_state_and_counter() -> TestResult {
  block_on(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "36-job").with_manifest_fence(1, 10);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    };

    // 1. commit_record_cas (via plan_jobs) and commit_state must reject state containing `SstId(u64::MAX)`.
    let plan_overflow_err = store
      .plan_jobs(ShardId::new(36), vec![SstId(u64::MAX)], 6, fence, 100)
      .await
      .err()
      .ok_or("plan_jobs with input SST u64::MAX must fail overflow guard")?;
    assert!(matches!(plan_overflow_err, CompactErr::Internal(_)));

    let mut bad_job = store
      .plan_jobs(ShardId::new(36), vec![SstId(1)], 6, fence, 100)
      .await?;
    let mut overflow_state = store.load_state().await?;
    bad_job.input_sst_li = vec![SstId(u64::MAX)];
    overflow_state.job_li[0] = bad_job;
    let commit_overflow_err = store
      .commit_state(overflow_state.version, overflow_state)
      .await
      .err()
      .ok_or("commit_state with u64::MAX SST must fail overflow guard")?;
    assert!(matches!(commit_overflow_err, CompactErr::Internal(_)));

    // 2. After reserving `u64::MAX - 1` (advancing counter to `u64::MAX`), the next job allocation
    //    fails closed without appending `u64::MAX` to `output_sst_li`.
    let store2 = CompactionsStore::new(obj, "36-job-2").with_manifest_fence(1, 10);
    let job2 = store2
      .plan_jobs(ShardId::new(36), vec![SstId(u64::MAX - 2)], 6, fence, 100)
      .await?;
    let claimed2 = store2
      .claim_job("w-overflow-2", 110)
      .await?
      .ok_or("expected claimed job2")?;
    let last_valid = store2
      .alloc_job_output_sst_id(job2.id, "w-overflow-2", claimed2.epoch, 1)
      .await?;
    assert_eq!(last_valid, u64::MAX - 1);

    let err_exhausted = store2
      .alloc_job_output_sst_id(job2.id, "w-overflow-2", claimed2.epoch, 1)
      .await
      .err()
      .ok_or("exhausted u64::MAX counter must fail alloc_job_output_sst_id")?;
    assert!(matches!(err_exhausted, CompactErr::Internal(_)));

    let err_floor = store2
      .alloc_job_output_sst_id(job2.id, "w-overflow-2", claimed2.epoch, u64::MAX)
      .await
      .err()
      .ok_or("min_floor_id u64::MAX must fail alloc_job_output_sst_id")?;
    assert!(matches!(err_floor, CompactErr::Internal(_)));

    let st2 = store2.load_state().await?;
    assert_eq!(st2.job_li[0].output_sst_li, vec![SstId(u64::MAX - 1)]);
    Ok(())
  })
}
