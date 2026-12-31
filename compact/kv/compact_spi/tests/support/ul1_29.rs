//! Epoch handover must never strand the old owner or revive already folded output.

use std::{cell::Cell, error::Error, rc::Rc};

use anydb_kv_compact_spi::{
  CompactionRange, CompactionsStore, PlanJobOpts, SubcompactionCheckpoint, SubcompactionPlanSpec,
  decode_record, encode_record,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactProgress, CompactScheduler, CompactionJobState, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};

use super::block_on;

type TestResult = Result<(), Box<dyn Error>>;

async fn plan<O: ObjStore>(store: &CompactionsStore<O>, bound: Option<u64>) -> TestResult {
  store
    .plan_job_at_safe_point(
      PlanJobOpts {
        shard: ShardId(1),
        input_sst_li: vec![SstId(3)],
        target_level: 2,
        fence: store.load_latest().await?.manifest_fence,
        key_range: CompactionRange::full(),
        tier_spec: None,
        max_output_bytes: 128,
        can_drop_tombstones: true,
        input_level_li: vec![(1, SstId(3))],
        now_ms: 1,
      },
      bound,
    )
    .await?;
  Ok(())
}

#[test]
fn pending_output_blocks_takeover_before_fencing_and_keeps_the_old_owner_live() -> TestResult {
  block_on(Box::pin(async {
    for complete in [false, true] {
      let obj = MemObjStore::new();
      let key = ObjKey::parse("compactions/progress/head.acmp")?;
      let mut store = CompactionsStore::new(obj.clone(), "progress");
      plan(&store, Some(500)).await?;
      let job = store.claim_job("old", 2).await?.ok_or("claim")?;
      if complete {
        // A fully folded job can produce no output and still remove its inputs.
        store
          .mark_compacted(job.id, "old", job.epoch, vec![], 3)
          .await?;
      } else {
        store
          .checkpoint_subcompaction(
            job.id,
            "old",
            job.epoch,
            CompactProgress {
              job_id: job.id,
              processed_byte: 128,
              total_byte: 256,
              output_sst_li: vec![SstId(4)],
              updated_ms: 3,
            },
            SubcompactionCheckpoint {
              resume_after_key: Some(b"a".to_vec()),
              flushed_output_sst_li: vec![SstId(4)],
              processed_entry_cnt: 1,
              flushed_byte: 128,
            },
          )
          .await?;
      }
      let before = obj.get(&key).await?;
      assert!(matches!(
        store.advance_epoch(Epoch(2)).await,
        Err(CompactErr::Unavailable(_))
      ));
      let after = obj.get(&key).await?;
      assert_eq!(after.meta.version, before.meta.version);
      assert_eq!(after.data, before.data);
      assert_eq!(store.epoch(), Epoch(1));
      // The failed takeover must not prevent the old epoch from draining the queue.
      if !complete {
        store
          .mark_compacted(job.id, "old", job.epoch, vec![SstId(4)], 4)
          .await?;
      }
      store.save_versioned_checkpoint(5).await?;
      assert_eq!(
        store.load_record().await?.job_ext_li[0].mvcc_safe_point(Epoch(1)),
        Some(500)
      );
    }
    Ok(())
  }))
}

#[test]
fn stale_group_output_cannot_reach_a_publisher_even_after_reopening() -> TestResult {
  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "parts";
    let key = ObjKey::parse("compactions/parts/head.acmp")?;
    let mut store = CompactionsStore::new(obj.clone(), scope);
    let specs = (0..2)
      .map(|part_idx| SubcompactionPlanSpec {
        input_sst_li: vec![SstId(3)],
        target_level: 2,
        part_idx,
        part_cnt: 2,
        key_range: CompactionRange {
          start_key: (part_idx == 1).then(|| b"m".to_vec()),
          end_key: (part_idx == 0).then(|| b"m".to_vec()),
        },
        tier_spec: None,
        max_output_bytes: 0,
        can_drop_tombstones: part_idx == 1,
        input_level_li: vec![(1, SstId(3))],
      })
      .collect();
    store
      .plan_subcompactions_at_safe_point(
        ShardId(1),
        specs,
        store.load_latest().await?.manifest_fence,
        1,
        Some(500),
      )
      .await?;
    for id in [4, 5] {
      let part = store.claim_job("old", 2).await?.ok_or("part")?;
      store
        .mark_compacted(part.id, "old", part.epoch, vec![SstId(id)], 3)
        .await?;
    }
    assert!(matches!(
      store.advance_epoch(Epoch(2)).await,
      Err(CompactErr::Unavailable(_))
    ));
    // Simulate a pre-fix v8 head whose generation alone was advanced.
    let mut rec = store.load_record().await?;
    rec.state.epoch = Epoch(2);
    rec.state.manifest_fence.compactor_epoch = Epoch(2);
    assert!(matches!(
      store
        .commit_state(rec.state.version, rec.state.clone())
        .await,
      Err(CompactErr::StaleEpoch { .. })
    ));
    let before = obj
      .put(&key, &encode_record(&rec)?, PutCond::overwrite())
      .await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_epoch(Epoch(2));
    assert_eq!(store.load_latest().await?, rec.state);
    assert!(matches!(
      store.load_state().await,
      Err(CompactErr::Unavailable(_))
    ));
    assert!(matches!(
      store.load_record().await,
      Err(CompactErr::Unavailable(_))
    ));
    assert_eq!(obj.head(&key).await?.version, before.version);
    Ok(())
  }))
}

#[test]
fn unbound_jobs_remain_publishable_and_unused_bound_leases_are_revoked() -> TestResult {
  block_on(Box::pin(async {
    let mut store = CompactionsStore::new(MemObjStore::new(), "ordinary");
    plan(&store, None).await?;
    let first = store.claim_job("old", 2).await?.ok_or("first")?;
    store
      .mark_compacted(first.id, "old", first.epoch, vec![SstId(4)], 3)
      .await?;
    plan(&store, Some(500)).await?;
    let second = store.claim_job("old", 4).await?.ok_or("second")?;
    assert_eq!(store.advance_epoch(Epoch(2)).await?, Epoch(2));
    let rec = store.load_record().await?;
    assert_eq!(rec.state.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(rec.state.job_li[0].output_sst_li, [SstId(4)]);
    assert_eq!(rec.state.job_li[1].state, CompactionJobState::Submitted);
    assert_eq!(rec.job_ext_li[1].mvcc_gc, None);
    assert!(matches!(
      store
        .mark_compacted(second.id, "old", second.epoch, vec![SstId(5)], 5)
        .await,
      Err(CompactErr::StaleEpoch { .. })
    ));
    let resumed = store.claim_job_with_ext("new", 6).await?.ok_or("resumed")?;
    assert_eq!(resumed.job.id, second.id);
    assert_eq!(resumed.ext.ok_or("extension")?.mvcc_gc, None);
    Ok(())
  }))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
  BeforeFence,
  AfterFence,
  CompetingWrite,
}

#[derive(Clone, Default)]
struct FaultObj {
  inner: MemObjStore,
  fault: Rc<Cell<Option<Fault>>>,
}

impl ObjStore for FaultObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fault.get() == Some(Fault::CompetingWrite) {
      self.fault.set(None);
      let old = self.inner.get(key).await?;
      self
        .inner
        .put(key, &old.data, PutCond::if_version(old.meta.version))
        .await?;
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
    let fault = self.fault.take();
    if fault == Some(Fault::BeforeFence) {
      return Err(ObjErr::QuorumUnavailable("before fence"));
    }
    let next = self.inner.fence_epoch(scope, epoch).await?;
    if fault == Some(Fault::AfterFence) {
      return Err(ObjErr::QuorumUnavailable("lost fence reply"));
    }
    Ok(next)
  }
}

#[test]
fn interrupted_epoch_requires_the_same_explicit_request_before_or_after_the_fence() -> TestResult {
  block_on(Box::pin(async {
    for fault in [Fault::BeforeFence, Fault::AfterFence] {
      let obj = FaultObj::default();
      let key = ObjKey::parse("compactions/retry/head.acmp")?;
      let mut old = CompactionsStore::new(obj.clone(), "retry");
      plan(&old, Some(500)).await?;
      let original = old.load_latest().await?;
      obj.fault.set(Some(fault));
      assert!(matches!(
        old.advance_epoch(Epoch(2)).await,
        Err(CompactErr::Unavailable(_))
      ));
      let reserved = obj.get(&key).await?;
      assert!(matches!(
        decode_record(&reserved.data),
        Err(CompactErr::Unavailable(_))
      ));
      let mut store = CompactionsStore::new(obj.clone(), "retry");
      assert!(matches!(
        store.load_latest().await,
        Err(CompactErr::Unavailable(_))
      ));
      assert!(matches!(
        store.sync_epoch().await,
        Err(CompactErr::Unavailable(_))
      ));
      assert!(matches!(
        store.claim_job("worker", 3).await,
        Err(CompactErr::Unavailable(_))
      ));
      assert!(matches!(
        store.advance_epoch(Epoch(3)).await,
        Err(CompactErr::Unavailable(_))
      ));
      assert_eq!(obj.head(&key).await?.version, reserved.meta.version);
      assert_eq!(store.advance_epoch(Epoch(2)).await?, Epoch(2));
      let rec = store.load_record().await?;
      assert_eq!(rec.state.version, original.version + 1);
      assert_eq!(rec.state.job_li, original.job_li);
      assert_eq!(rec.job_ext_li[0].mvcc_gc, None);
      assert!(matches!(
        old.claim_job("old", 4).await,
        Err(CompactErr::StaleEpoch { .. })
      ));
      assert!(store.claim_job("new", 4).await?.is_some());
    }
    Ok(())
  }))
}

#[test]
fn losing_the_reservation_cas_never_fences_the_winning_owner() -> TestResult {
  block_on(Box::pin(async {
    let obj = FaultObj::default();
    let mut store = CompactionsStore::new(obj.clone(), "race");
    plan(&store, Some(500)).await?;
    obj.fault.set(Some(Fault::CompetingWrite));
    assert!(matches!(
      store.advance_epoch(Epoch(2)).await,
      Err(CompactErr::CasConflict)
    ));
    let claimed = store
      .claim_job_with_ext("winner", 3)
      .await?
      .ok_or("must be live")?;
    assert_eq!(
      claimed.ext.ok_or("ext")?.mvcc_safe_point(Epoch(1)),
      Some(500)
    );
    Ok(())
  }))
}
