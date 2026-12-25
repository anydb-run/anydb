//! R2L7_04 regressions: reject catchup publish replays below `watermark.min_manifest_ver`
//! after terminal job pruning, and verify in-flight output SST reservations.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  thread::yield_now,
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, SubcompactionPlanSpec};
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, GcWatermark,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, PutMatch, RangeSpec,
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
struct MemObj {
  map: Rc<RefCell<BTreeMap<String, ObjData>>>,
}

impl ObjStore for MemObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let mut guard = self.map.borrow_mut();
    let cur_ver = guard.get(key.as_str()).map_or(0, |d| d.meta.version);
    match cond.match_cond {
      PutMatch::Overwrite => {}
      PutMatch::IfAbsent if cur_ver > 0 => return Err(ObjErr::AlreadyExists),
      PutMatch::IfAbsent => {}
      PutMatch::IfVersion(exp) if cur_ver != exp => {
        return Err(ObjErr::VersionConflict {
          expected: exp,
          actual: cur_ver,
        });
      }
      PutMatch::IfVersion(_) => {}
    }
    let next_ver = cur_ver + 1;
    let meta = ObjMeta::new(
      key.clone(),
      data.len() as u64,
      next_ver,
      Checksum::compute(ChecksumAlg::Crc32c, data),
      Epoch(1),
      next_ver,
    );
    guard.insert(
      key.as_str().to_owned(),
      ObjData {
        meta: meta.clone(),
        data: data.to_vec(),
      },
    );
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self
      .map
      .borrow()
      .get(key.as_str())
      .cloned()
      .ok_or(ObjErr::NotFound)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let obj = self.get(key).await?;
    let start = range.off as usize;
    let end = start.saturating_add(range.len as usize).min(obj.data.len());
    Ok(obj.data[start..end].to_vec())
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self
      .map
      .borrow()
      .get(key.as_str())
      .map(|d| d.meta.clone())
      .ok_or(ObjErr::NotFound)
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    Ok(self.map.borrow_mut().remove(key.as_str()).is_some())
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    let mut guard = self.map.borrow_mut();
    let Some(entry) = guard.get(key.as_str()) else {
      return Ok(false);
    };
    if entry.meta.version != expected_version {
      return Ok(false);
    }
    guard.remove(key.as_str());
    Ok(true)
  }

  async fn list_page(&self, _req: &ListPageReq) -> ObjResult<ListPage> {
    Ok(ListPage {
      item_li: Vec::new(),
      next_cursor: None,
      truncated: false,
    })
  }

  async fn fence_epoch(&self, _scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    Ok(epoch)
  }
}

async fn advance_and_prune_beyond_window(store: &CompactionsStore<MemObj>, start_ver: u64) {
  let mut cur_ver = start_ver;
  for step in 0..70_u64 {
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: cur_ver,
      min_l0_ulid_ms: 100 + step,
    };
    let job = store
      .plan_jobs(
        ShardId::new(1),
        vec![SstId(500 + step)],
        1,
        fence,
        1_000 + step,
      )
      .await
      .unwrap();
    let c = store
      .claim_job("w-adv", 1_000 + step)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(c.id, job.id);
    store
      .mark_compacted(
        c.id,
        "w-adv",
        c.epoch,
        vec![SstId(600 + step)],
        1_000 + step,
      )
      .await
      .unwrap();
    let next_ver = cur_ver + 1;
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: c.id,
          job_epoch: c.epoch,
          base_manifest_ver: cur_ver,
          published_manifest_ver: next_ver,
          output_sst_li: vec![SstId(600 + step)],
        },
        1_000 + step,
      )
      .await
      .unwrap();
    cur_ver = next_ver;
  }
  store
    .update_gc_watermark(GcWatermark {
      min_wal_seq: 1,
      min_manifest_ver: 80,
    })
    .await
    .unwrap();
  // Trigger one more terminal prune cycle after watermark reached 80 so old
  // records <= 80 beyond the 64-entry audit window are evicted.
  let final_fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: cur_ver,
    min_l0_ulid_ms: 200,
  };
  let j = store
    .plan_jobs(ShardId::new(1), vec![SstId(700)], 1, final_fence, 2_000)
    .await
    .unwrap();
  let c = store.claim_job("w-adv", 2_000).await.unwrap().unwrap();
  store
    .mark_compacted(c.id, "w-adv", c.epoch, vec![SstId(800)], 2_000)
    .await
    .unwrap();
  store
    .commit_job(
      PublishedManifestProof {
        shard: ShardId::new(1),
        job_id: c.id,
        job_epoch: c.epoch,
        base_manifest_ver: cur_ver,
        published_manifest_ver: 100,
        output_sst_li: vec![SstId(800)],
      },
      2_000,
    )
    .await
    .unwrap();
  let _ = j;
}

#[test]
fn r2l7_04_commit_job_rejects_pruned_catchup_baseline_below_watermark() {
  block_on(async {
    let store =
      CompactionsStore::new(MemObj::default(), "s-r2l7-04-job").with_manifest_fence(10, 50);
    let fence10 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 10,
      min_l0_ulid_ms: 50,
    };

    let job_a = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence10, 10)
      .await
      .unwrap();
    let job_b = store
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, fence10, 11)
      .await
      .unwrap();

    let ca = store.claim_job("w-a", 20).await.unwrap().unwrap();
    assert_eq!(ca.id, job_a.id);
    store
      .mark_compacted(ca.id, "w-a", ca.epoch, vec![SstId(11)], 21)
      .await
      .unwrap();
    let cb = store.claim_job("w-b", 22).await.unwrap().unwrap();
    assert_eq!(cb.id, job_b.id);
    store
      .mark_compacted(cb.id, "w-b", cb.epoch, vec![SstId(12)], 23)
      .await
      .unwrap();

    // Job A commits 10 -> 11.
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: ca.id,
          job_epoch: ca.epoch,
          base_manifest_ver: 10,
          published_manifest_ver: 11,
          output_sst_li: vec![SstId(11)],
        },
        30,
      )
      .await
      .unwrap();

    // Advance manifest to 100 and watermark to 80, pruning Job A from job_li.
    advance_and_prune_beyond_window(&store, 11).await;
    let state = store.load_state().await.unwrap();
    assert_eq!(state.manifest_fence.manifest_ver, 100);
    assert_eq!(state.watermark.min_manifest_ver, 80);
    assert!(
      !state.job_li.iter().any(|j| j.id == job_a.id),
      "Job A must be pruned from terminal audit window"
    );

    // Delayed zombie Job B (base=10, pub=11) must NOT bypass fence even though A was pruned.
    let res = store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: cb.id,
          job_epoch: cb.epoch,
          base_manifest_ver: 10,
          published_manifest_ver: 11,
          output_sst_li: vec![SstId(12)],
        },
        3_000,
      )
      .await;
    assert!(matches!(
      res,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 100,
        actual: 10,
      })
    ));
  });
}

#[test]
fn r2l7_04_commit_subcompaction_group_rejects_pruned_catchup_baseline_below_watermark() {
  block_on(async {
    let store =
      CompactionsStore::new(MemObj::default(), "s-r2l7-04-grp").with_manifest_fence(10, 50);
    let fence10 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 10,
      min_l0_ulid_ms: 50,
    };

    let job_a = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence10, 10)
      .await
      .unwrap();
    let (gid_b, jobs_b) = store
      .plan_subcompaction_jobs(
        ShardId::new(1),
        vec![SubcompactionPlanSpec {
          input_sst_li: vec![SstId(2)],
          target_level: 1,
          part_idx: 0,
          part_cnt: 1,
          key_range: CompactionRange::full(),
          tier_spec: None,
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: vec![(0, SstId(2))],
        }],
        fence10,
        11,
      )
      .await
      .unwrap();

    let ca = store.claim_job("w-a", 20).await.unwrap().unwrap();
    assert_eq!(ca.id, job_a.id);
    store
      .mark_compacted(ca.id, "w-a", ca.epoch, vec![SstId(11)], 21)
      .await
      .unwrap();

    let cb = store.claim_job("w-b", 22).await.unwrap().unwrap();
    assert_eq!(cb.id, jobs_b[0].id);
    store
      .mark_compacted(cb.id, "w-b", cb.epoch, vec![SstId(12)], 23)
      .await
      .unwrap();

    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: ca.id,
          job_epoch: ca.epoch,
          base_manifest_ver: 10,
          published_manifest_ver: 11,
          output_sst_li: vec![SstId(11)],
        },
        30,
      )
      .await
      .unwrap();

    advance_and_prune_beyond_window(&store, 11).await;
    let state = store.load_state().await.unwrap();
    assert!(!state.job_li.iter().any(|j| j.id == job_a.id));

    let res = store
      .commit_subcompaction_group(
        gid_b,
        PublishedManifestProof {
          shard: ShardId::new(1),
          job_id: cb.id,
          job_epoch: cb.epoch,
          base_manifest_ver: 10,
          published_manifest_ver: 11,
          output_sst_li: vec![SstId(12)],
        },
        3_000,
      )
      .await;
    assert!(matches!(
      res,
      Err(CompactErr::ManifestVersionMismatch {
        expected: 100,
        actual: 10,
      })
    ));
  });
}

#[test]
fn r2l7_04_alloc_job_output_sst_id_persists_reservation_before_upload() {
  block_on(async {
    let store =
      CompactionsStore::new(MemObj::default(), "s-r2l7-04-alloc").with_manifest_fence(1, 50);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 50,
    };
    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence, 10)
      .await
      .unwrap();
    let claimed = store.claim_job("w-alloc", 20).await.unwrap().unwrap();
    assert_eq!(claimed.id, job.id);

    let reserved = store
      .alloc_job_output_sst_id(claimed.id, "w-alloc", claimed.epoch, 100)
      .await
      .unwrap();
    assert_eq!(reserved, 100);

    let rec = store.load_record().await.unwrap();
    assert_eq!(rec.next_sst_id, 101);
    let stored = rec.state.job_li.iter().find(|j| j.id == job.id).unwrap();
    assert_eq!(stored.state, CompactionJobState::Running);
    assert_eq!(stored.output_sst_li, vec![SstId(100)]);
  });
}
