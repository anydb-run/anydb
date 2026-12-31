//! Regression tests for `OS5_24` compactions history separation, decoupled `alloc_output_sst_id`,
//! and `sweep_compactions_gc` min-age pruning that always retains the newest valid checkpoint.

use core::{
  cell::Cell,
  error::Error,
  fmt::Display,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, thread::yield_now};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts, decode_record};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};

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
struct CountingObj {
  inner: MemObjStore,
  head_acmp_put_cnt: Rc<Cell<usize>>,
  head_acmp_get_cnt: Rc<Cell<usize>>,
  list_page_cnt: Rc<Cell<usize>>,
  repeat_latest: Rc<Cell<bool>>,
}

impl CountingObj {
  fn reset(&self) {
    self.head_acmp_put_cnt.set(0);
    self.head_acmp_get_cnt.set(0);
    self.list_page_cnt.set(0);
  }
}

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/head.acmp") {
      self.head_acmp_put_cnt.set(self.head_acmp_put_cnt.get() + 1);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().ends_with("/head.acmp") {
      self.head_acmp_get_cnt.set(self.head_acmp_get_cnt.get() + 1);
    }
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
    let mut page = self.inner.list_page(req).await?;
    if self.repeat_latest.get() && req.prefix.ends_with("/history/") {
      if let Some(cursor) = &req.start_after {
        // Replay the latest key on the terminal page despite the exclusive lower bound.
        let key = ObjKey::parse(cursor.as_str())?;
        page.item_li.insert(0, self.inner.head(&key).await?);
      } else if let Some(last) = page.item_li.last() {
        page.next_cursor = Some(ListCursor::new(last.key.as_str()));
        page.truncated = true;
      }
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn test_fail<T>(msg: impl Display) -> Result<T, String> {
  Err(msg.to_string())
}

#[test]
fn os5_24_alloc_output_sst_id_decoupled_from_head_acmp_and_audit_history() {
  let res: Result<(), String> = block_on(Box::pin(async {
    let obj = CountingObj::default();
    let store = CompactionsStore::new(obj.clone(), "os5-24-alloc").with_manifest_fence(1, 1);

    // Populate 64 terminal jobs so head.acmp carries the full audit window, plus 1 Running job.
    for i in 1..=64_u64 {
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: i,
        min_l0_ulid_ms: i,
      };
      let job = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![SstId(i * 2)],
          target_level: 6,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: Vec::new(),
          now_ms: 100 + i,
        })
        .await
        .map_err(|e| format!("plan {i}: {e}"))?;
      let claimed = store
        .claim_job("w-seed", 100 + i)
        .await
        .map_err(|e| format!("claim {i}: {e}"))?
        .ok_or_else(|| String::from("missing claimed job"))?;
      let out_id = SstId(i * 2 + 1);
      store
        .mark_compacted(job.id, "w-seed", claimed.epoch, vec![out_id], 100 + i)
        .await
        .map_err(|e| format!("compact {i}: {e}"))?;
      store
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: job.id,
            job_epoch: claimed.epoch,
            base_manifest_ver: i,
            published_manifest_ver: i + 1,
            output_sst_li: vec![out_id],
          },
          100 + i,
        )
        .await
        .map_err(|e| format!("commit {i}: {e}"))?;
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: i,
          min_manifest_ver: i + 1,
        })
        .await
        .map_err(|e| format!("wm {i}: {e}"))?;
    }

    let active = store
      .plan_jobs(
        ShardId::new(1),
        vec![SstId(500)],
        1,
        CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 65,
          min_l0_ulid_ms: 65,
        },
        500,
      )
      .await
      .map_err(|e| format!("plan active: {e}"))?;
    let active_claimed = store
      .claim_job("w-active", 501)
      .await
      .map_err(|e| format!("claim active: {e}"))?
      .ok_or_else(|| String::from("missing active claim"))?;
    if active_claimed.id != active.id {
      return test_fail("expected active job claim");
    }

    let head_ver_before = store
      .load_latest()
      .await
      .map_err(|e| format!("load latest: {e}"))?
      .version;

    // 50 consecutive alloc_output_sst_id calls must never rewrite head.acmp or call list_page.
    obj.reset();
    let mut prev = store
      .alloc_output_sst_id(1)
      .await
      .map_err(|e| format!("alloc 0: {e}"))?;
    if prev != 501 {
      return test_fail(format!("expected initial alloc_id 501, got {prev}"));
    }
    for step in 1..50_u64 {
      let next = store
        .alloc_output_sst_id(1)
        .await
        .map_err(|e| format!("alloc {step}: {e}"))?;
      if next != prev + 1 {
        return test_fail(format!("non-monotonic alloc: {prev} -> {next}"));
      }
      prev = next;
    }
    if obj.head_acmp_put_cnt.get() != 0 || obj.list_page_cnt.get() != 0 {
      return test_fail(format!(
        "alloc_output_sst_id touched head.acmp ({} puts) or list_page ({})",
        obj.head_acmp_put_cnt.get(),
        obj.list_page_cnt.get()
      ));
    }

    // Reloaded CompactionsStore continues monotonically without rewriting head.acmp.
    let reloaded = CompactionsStore::new(obj.clone(), "os5-24-alloc");
    let after_reload = reloaded
      .alloc_output_sst_id(1)
      .await
      .map_err(|e| format!("alloc reload: {e}"))?;
    if after_reload != prev + 1 || obj.head_acmp_put_cnt.get() != 0 {
      return test_fail("reloaded alloc failed monotonicity or touched head.acmp");
    }
    let head_ver_after = store
      .load_latest()
      .await
      .map_err(|e| format!("load latest after: {e}"))?
      .version;
    if head_ver_after != head_ver_before {
      return test_fail("head.acmp version changed during alloc_output_sst_id");
    }

    // alloc_job_output_sst_id shares the same counter and must not collide.
    let job_alloc = store
      .alloc_job_output_sst_id(active_claimed.id, "w-active", active_claimed.epoch, 1)
      .await
      .map_err(|e| format!("alloc_job_output_sst_id: {e}"))?;
    if job_alloc != after_reload + 1 {
      return test_fail(format!(
        "expected job_alloc == {}, got {job_alloc}",
        after_reload + 1
      ));
    }
    let latest_state = store
      .load_latest()
      .await
      .map_err(|e| format!("load latest post job alloc: {e}"))?;
    let active_job = latest_state
      .job_li
      .iter()
      .find(|j| j.id == active_claimed.id)
      .ok_or_else(|| String::from("active job missing"))?;
    if !active_job.output_sst_li.contains(&SstId(job_alloc)) {
      return test_fail("job_alloc not recorded in active job output_sst_li");
    }
    Ok(())
  }));
  assert_eq!(res, Ok(()));
}

#[test]
fn os5_24_history_separation_and_compactions_gc_respects_min_age_and_keeps_latest() {
  let res: Result<(), String> = block_on(Box::pin(async {
    let obj = CountingObj::default();
    let store = CompactionsStore::new(obj.clone(), "os5-24-gc").with_manifest_fence(1, 1);

    // 70 sequential committed jobs evict 6 older terminal records out of head.acmp into history/.
    for i in 1..=70_u64 {
      let ts = 1_000 + i;
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: i,
        min_l0_ulid_ms: i,
      };
      let job = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![SstId(i * 2)],
          target_level: 6,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: Vec::new(),
          now_ms: ts,
        })
        .await
        .map_err(|e| format!("plan {i}: {e}"))?;
      let claimed = store
        .claim_job("w-gc", ts)
        .await
        .map_err(|e| format!("claim {i}: {e}"))?
        .ok_or_else(|| String::from("missing claim"))?;
      let out_id = SstId(i * 2 + 1);
      store
        .mark_compacted(job.id, "w-gc", claimed.epoch, vec![out_id], ts)
        .await
        .map_err(|e| format!("compact {i}: {e}"))?;
      store
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: job.id,
            job_epoch: claimed.epoch,
            base_manifest_ver: i,
            published_manifest_ver: i + 1,
            output_sst_li: vec![out_id],
          },
          ts,
        )
        .await
        .map_err(|e| format!("commit {i}: {e}"))?;
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: i,
          min_manifest_ver: i + 1,
        })
        .await
        .map_err(|e| format!("wm {i}: {e}"))?;
    }

    let hot = store
      .load_record()
      .await
      .map_err(|e| format!("load hot: {e}"))?;
    if hot.state.job_li.len() != 64 {
      return test_fail(format!(
        "expected hot head.acmp bounded at 64 jobs, got {}",
        hot.state.job_li.len()
      ));
    }

    // Add explicit versioned checkpoints at distinct timestamps.
    store
      .save_versioned_checkpoint(3_000)
      .await
      .map_err(|e| format!("save ckpt 3000: {e}"))?;
    store
      .save_versioned_checkpoint(5_000)
      .await
      .map_err(|e| format!("save ckpt 5000: {e}"))?;

    let history_before = store
      .list_versioned_checkpoints()
      .await
      .map_err(|e| format!("list before: {e}"))?;
    if history_before.len() != 8 {
      return test_fail(format!(
        "expected 6 evicted audits + 2 checkpoints = 8 history objects, got {}",
        history_before.len()
      ));
    }
    // Verify archived history snapshots are valid ACMP envelopes.
    for (_, _, key) in &history_before {
      let raw = obj
        .get(key)
        .await
        .map_err(|e| format!("get history {key}: {e}"))?;
      let decoded = decode_record(&raw.data).map_err(|e| format!("decode {key}: {e}"))?;
      if decoded.state.job_li.is_empty() {
        return test_fail("archived history record unexpectedly empty");
      }
    }

    // Sweep at now_ms = 5_500, min_age_ms = 3_000: only ts <= 2_500 expire (6 evicted audits).
    let deleted_1 = store
      .sweep_compactions_gc(5_500, 3_000)
      .await
      .map_err(|e| format!("sweep 1: {e}"))?;
    if deleted_1 != 6 {
      return test_fail(format!(
        "expected 6 expired history deletions, got {deleted_1}"
      ));
    }
    let after_1 = store
      .list_versioned_checkpoints()
      .await
      .map_err(|e| format!("list after 1: {e}"))?;
    if after_1.len() != 2 || after_1[0].1 != 3_000 || after_1[1].1 != 5_000 {
      return test_fail(format!(
        "unexpected surviving versions after sweep 1: {after_1:?}"
      ));
    }

    // Sweep well past min_age_ms: older checkpoint (3000) is deleted, newest (5000) is retained.
    let deleted_2 = store
      .sweep_compactions_gc(100_000, 3_000)
      .await
      .map_err(|e| format!("sweep 2: {e}"))?;
    if deleted_2 != 1 {
      return test_fail(format!("expected 1 deletion in sweep 2, got {deleted_2}"));
    }
    let after_2 = store
      .list_versioned_checkpoints()
      .await
      .map_err(|e| format!("list after 2: {e}"))?;
    if after_2.len() != 1 || after_2[0].1 != 5_000 {
      return test_fail(format!(
        "latest checkpoint must always survive GC: {after_2:?}"
      ));
    }

    // Repeated sweeps with min_age = 0 must keep the sole remaining latest checkpoint untouched.
    let deleted_3 = store
      .sweep_compactions_gc(200_000, 0)
      .await
      .map_err(|e| format!("sweep 3: {e}"))?;
    if deleted_3 != 0 {
      return test_fail("latest checkpoint must never be deleted even when min_age_ms == 0");
    }
    let after_3 = store
      .list_versioned_checkpoints()
      .await
      .map_err(|e| format!("list after 3: {e}"))?;
    if after_3.len() != 1 || after_3[0].1 != 5_000 {
      return test_fail("latest checkpoint vanished on idempotent GC pass");
    }
    Ok(())
  }));
  assert_eq!(res, Ok(()));
}

#[test]
fn st1_01_repeated_history_boundary_cannot_delete_the_newest_checkpoint()
-> Result<(), Box<dyn Error>> {
  block_on(Box::pin(async {
    let obj = CountingObj::default();
    let store = CompactionsStore::new(obj.clone(), "shard/49");
    let old = store.save_versioned_checkpoint(100).await?;
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 1,
        min_manifest_ver: 1,
      })
      .await?;
    let latest = store.save_versioned_checkpoint(200).await?;
    let retained = obj.get(&latest).await?;
    obj.reset();
    obj.repeat_latest.set(true);
    let result = store.sweep_compactions_gc(300, 0).await;
    assert_eq!(obj.list_page_cnt.get(), 2);
    assert_eq!(obj.get(&latest).await?.data, retained.data);
    obj.head(&old).await?;
    assert!(matches!(result, Err(CompactErr::CorruptFormat)));

    obj.repeat_latest.set(false);
    assert_eq!(store.sweep_compactions_gc(301, 0).await?, 1);
    assert!(matches!(obj.head(&old).await, Err(ObjErr::NotFound)));
    assert_eq!(obj.get(&latest).await?.data, retained.data);
    Ok(())
  }))
}
