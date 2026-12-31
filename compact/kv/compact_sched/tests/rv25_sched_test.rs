use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc, thread::yield_now};

use anydb_kv_compact_sched::{
  CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta, SubcompactCfg,
};
use anydb_kv_compact_spi::{CompactionsRecord, CompactionsStore, decode_record, encode_record};
use anydb_kv_format::FilterKeyDomain;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, DeleteCond, DeleteMatch, ListPage, ListPageReq, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, PutCond, PutMatch, RangeSpec,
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
struct InMemObj {
  map: Rc<RefCell<BTreeMap<String, ObjData>>>,
}

impl InMemObj {
  fn mutate_record(&self, key: &str, f: impl FnOnce(&mut CompactionsRecord)) {
    let mut guard = self.map.borrow_mut();
    let entry = guard.get_mut(key).expect("record exists");
    let mut rec = decode_record(&entry.data).expect("valid compactions record");
    f(&mut rec);
    let bytes = encode_record(&rec).expect("encode record");
    entry.meta.size_byte = bytes.len() as u64;
    entry.meta.version += 1;
    entry.data = bytes;
  }
}

impl ObjStore for InMemObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let mut guard = self.map.borrow_mut();
    let cur_ver = guard.get(key.as_str()).map_or(0, |d| d.meta.version);
    match cond.match_cond {
      PutMatch::Overwrite => {}
      PutMatch::IfAbsent if cur_ver > 0 => {
        return Err(ObjErr::AlreadyExists);
      }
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let mut guard = self.map.borrow_mut();
    let Some(entry) = guard.get(key.as_str()) else {
      return Ok(false);
    };
    if let DeleteMatch::IfVersion(expected_version) = cond.match_cond
      && entry.meta.version != expected_version
    {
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

#[test]
fn rv25_commit_subcompaction_group_reports_real_mismatch_manifest_ver() {
  block_on(Box::pin(async {
    let obj = InMemObj::default();
    let store = CompactionsStore::new(obj.clone(), "s1");
    let sched = CompactionScheduler::new(
      store,
      SchedPolicy {
        l0_trigger_cnt: 2,
        level_base_byte: 1_000_000,
        level_ratio: 10,
        tombstone_pct: 50,
        max_level: 4,
      },
      FilterKeyDomain::FullKey,
    );
    let snap = vec![
      SstMeta {
        id: SstId(1),
        level: 0,
        size_byte: 50_000,
        entry_cnt: 100,
        tombstone_cnt: 0,
        min_key: b"a".to_vec(),
        max_key: b"m".to_vec(),
      },
      SstMeta {
        id: SstId(2),
        level: 0,
        size_byte: 50_000,
        entry_cnt: 100,
        tombstone_cnt: 0,
        min_key: b"n".to_vec(),
        max_key: b"z".to_vec(),
      },
    ];
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 10,
      min_l0_ulid_ms: 10,
    };
    // Seed initial fence via plan_jobs then claim+fail or directly update state.
    let seed = sched
      .store()
      .plan_jobs(ShardId::new(1), vec![SstId(99)], 1, fence, 10)
      .await
      .unwrap();
    let c_seed = sched.store().claim_job("w", 10).await.unwrap().unwrap();
    assert_eq!(c_seed.id, seed.id);
    sched
      .store()
      .mark_failed(seed.id, "w", c_seed.epoch, "seed fence", 10)
      .await
      .unwrap();

    let (gid, jobs) = sched
      .schedule_subcompactions(
        &snap,
        SubcompactCfg {
          target_subjob_cnt: 2,
          min_subcompaction_bytes: 1_000,
          max_output_sst_bytes: 64 * 1024,
        },
        None,
        20,
      )
      .await
      .unwrap()
      .unwrap();
    assert_eq!(jobs.len(), 2);

    for i in 0..2_u64 {
      let c = sched.store().claim_job("w", 30 + i).await.unwrap().unwrap();
      sched
        .store()
        .mark_compacted(c.id, "w", c.epoch, vec![SstId(200 + i)], 30 + i)
        .await
        .unwrap();
    }

    // Corrupt sibling #2's `manifest_ver` from 10 to 77 to expose expected vs actual bug.
    let head_key = format!("compactions/{}/head.acmp", "s1");
    let second_job_id = jobs[1].id;
    obj.mutate_record(&head_key, |rec| {
      for j in &mut rec.state.job_li {
        if j.id == second_job_id {
          j.manifest_ver = 77;
        }
      }
    });

    let err = sched
      .commit_subcompaction_group(
        gid,
        |_anchor, _in_li, _out_li, _ver| async {
          panic!("must fail version check before publish_manifest")
        },
        40,
      )
      .await
      .unwrap_err();
    match err {
      CompactErr::ManifestVersionMismatch { expected, actual } => {
        assert_eq!(expected, 10);
        assert_eq!(actual, 77);
      }
      other => panic!("expected ManifestVersionMismatch, got {other}"),
    }
  }));
}

#[test]
fn rv25_scheduler_skips_inflight_ssts_and_fails_stale_group() {
  block_on(Box::pin(async {
    let obj = InMemObj::default();
    let store = CompactionsStore::new(obj.clone(), "s2");
    let sched = CompactionScheduler::new(
      store,
      SchedPolicy {
        l0_trigger_cnt: 2,
        level_base_byte: 1_000,
        level_ratio: 10,
        tombstone_pct: 50,
        max_level: 4,
      },
      FilterKeyDomain::FullKey,
    );
    let snap = vec![
      SstMeta {
        id: SstId(1),
        level: 0,
        size_byte: 50_000,
        entry_cnt: 100,
        tombstone_cnt: 0,
        min_key: b"a".to_vec(),
        max_key: b"m".to_vec(),
      },
      SstMeta {
        id: SstId(2),
        level: 0,
        size_byte: 50_000,
        entry_cnt: 100,
        tombstone_cnt: 0,
        min_key: b"n".to_vec(),
        max_key: b"z".to_vec(),
      },
    ];
    let fence10 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 10,
      min_l0_ulid_ms: 10,
    };
    let s0 = sched
      .store()
      .plan_jobs(ShardId::new(1), vec![SstId(90)], 1, fence10, 10)
      .await
      .unwrap();
    let c0 = sched.store().claim_job("w", 10).await.unwrap().unwrap();
    sched
      .store()
      .mark_failed(s0.id, "w", c0.epoch, "init", 10)
      .await
      .unwrap();

    let (gid, group_jobs) = sched
      .schedule_subcompactions(
        &snap,
        SubcompactCfg {
          target_subjob_cnt: 2,
          min_subcompaction_bytes: 1_000,
          max_output_sst_bytes: 64 * 1024,
        },
        None,
        20,
      )
      .await
      .unwrap()
      .unwrap();
    assert_eq!(group_jobs.len(), 2);

    // `maybe_schedule` must ignore active in-flight SSTs (1, 2) via shared `filter_in_flight_snapshot`.
    let level_snap = LevelSnapshot {
      sst_li: vec![
        SstMeta {
          id: SstId(1),
          level: 0,
          size_byte: 50_000,
          entry_cnt: 100,
          tombstone_cnt: 0,
          min_key: b"a".to_vec(),
          max_key: b"m".to_vec(),
        },
        SstMeta {
          id: SstId(2),
          level: 0,
          size_byte: 50_000,
          entry_cnt: 100,
          tombstone_cnt: 0,
          min_key: b"n".to_vec(),
          max_key: b"z".to_vec(),
        },
      ],
    };
    assert!(
      sched
        .maybe_schedule(&level_snap, 25)
        .await
        .unwrap()
        .is_none()
    );

    for i in 0..2_u64 {
      let c = sched.store().claim_job("w", 30 + i).await.unwrap().unwrap();
      sched
        .store()
        .mark_compacted(c.id, "w", c.epoch, vec![SstId(300 + i)], 30 + i)
        .await
        .unwrap();
    }

    // Advance coordinator fence to 20 so group baseline 10 is confirmed stale.
    let fence20 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 20,
      min_l0_ulid_ms: 20,
    };
    sched
      .store()
      .plan_jobs(ShardId::new(1), vec![SstId(91)], 1, fence20, 35)
      .await
      .unwrap();

    let err = sched
      .commit_subcompaction_group(
        gid,
        |_anchor, _in_li, _out_li, ver| async move {
          Err(CompactErr::ManifestVersionMismatch {
            expected: 20,
            actual: ver,
          })
        },
        40,
      )
      .await
      .unwrap_err();
    match err {
      CompactErr::ManifestVersionMismatch { expected, actual } => {
        assert_eq!(expected, 20);
        assert_eq!(actual, 10);
      }
      other => panic!("expected ManifestVersionMismatch, got {other}"),
    }

    let state = sched.store().load_state().await.unwrap();
    for gjob in &group_jobs {
      let found = state.job_li.iter().find(|j| j.id == gjob.id).unwrap();
      assert_eq!(found.state, CompactionJobState::Failed);
    }
  }));
}

#[test]
fn ul1_29_groups_never_publish_a_single_partition_or_republish_a_committed_proof() {
  use anydb_kv_compact_spi::{CompactionRange, SubcompactionPlanSpec};
  use anydb_spi_compact::PublishedManifestProof;

  block_on(Box::pin(async {
    let obj = InMemObj::default();
    let mut store = CompactionsStore::new(obj.clone(), "replay").with_manifest_fence(10, 0);
    let sched = CompactionScheduler::new(
      store.clone(),
      SchedPolicy::default(),
      FilterKeyDomain::FullKey,
    );
    let specs = (0..2)
      .map(|part_idx| SubcompactionPlanSpec {
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        part_idx,
        part_cnt: 2,
        key_range: CompactionRange {
          start_key: (part_idx == 1).then(|| b"m".to_vec()),
          end_key: (part_idx == 0).then(|| b"m".to_vec()),
        },
        tier_spec: None,
        max_output_bytes: 0,
        can_drop_tombstones: part_idx == 0,
        input_level_li: vec![(1, SstId(1))],
      })
      .collect();
    let (gid, _) = store
      .plan_subcompactions_at_safe_point(
        ShardId::new(1),
        specs,
        store.load_latest().await.unwrap().manifest_fence,
        1,
        Some(500),
      )
      .await
      .unwrap();
    for id in [2, 3] {
      let part = store.claim_job("w", 2).await.unwrap().unwrap();
      store
        .mark_compacted(part.id, "w", part.epoch, vec![SstId(id)], 3)
        .await
        .unwrap();
      let singles = sched
        .commit_ready(
          |_, _| async { panic!("must not publish a partition alone") },
          4,
        )
        .await
        .unwrap();
      assert!(singles.is_empty());
    }
    let committed = sched
      .commit_subcompaction_group(
        gid,
        |anchor, inputs, outputs, base| async move {
          assert_eq!(inputs, [SstId(1)]);
          assert_eq!(outputs, [SstId(2), SstId(3)]);
          Ok(PublishedManifestProof {
            job_id: anchor.id,
            job_epoch: anchor.epoch,
            shard: anchor.shard,
            base_manifest_ver: base,
            published_manifest_ver: 11,
            output_sst_li: outputs,
          })
        },
        5,
      )
      .await
      .unwrap()
      .unwrap();
    assert_eq!(committed.len(), 2);
    store.advance_epoch(Epoch(2)).await.unwrap();
    let sched = CompactionScheduler::new(store, SchedPolicy::default(), FilterKeyDomain::FullKey);
    let before = sched.store().load_latest().await.unwrap();
    let replayed = sched
      .commit_subcompaction_group(
        gid,
        |_, _, _, _| async { panic!("no second publication") },
        6,
      )
      .await
      .unwrap()
      .unwrap();
    assert_eq!(replayed, committed);
    assert_eq!(sched.store().load_latest().await.unwrap(), before);
    obj.mutate_record("compactions/replay/head.acmp", |rec| {
      rec.state.job_li[1].state = CompactionJobState::Compacted;
      rec.state.job_li[1].published_manifest_ver = None;
    });
    let mixed = sched
      .commit_subcompaction_group(gid, |_, _, _, _| async { panic!("mixed group") }, 7)
      .await;
    assert!(matches!(mixed, Err(CompactErr::InvalidInput(_))));
    obj.mutate_record("compactions/replay/head.acmp", |rec| {
      rec.state.job_li[0].state = CompactionJobState::Compacted;
      rec.state.job_li[0].published_manifest_ver = None;
    });
    let expired = sched
      .commit_subcompaction_group(gid, |_, _, _, _| async { panic!("expired group") }, 8)
      .await;
    assert!(matches!(expired, Err(CompactErr::Unavailable(_))));
  }));
}
