#[path = "support/sst_decode.rs"]
mod sst_decode;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::rc::Rc;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, LiveSstSnapshot, LocalNotify, LoopCfg, SafeGc, WorkerCfg, run_worker_loop,
  sst_obj_key,
};
use anydb_kv_format::{FOOTER_LEN, SstFooter};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{
  Runtime, spawn_local,
  time::{sleep, try_wall_clock_ms},
};
use sst_decode::decode_sst;
use sst_encode::{SstEntry, encode_sst};

type OnSstGetCb = Rc<RefCell<Option<Box<dyn FnMut()>>>>;

#[derive(Clone, Default)]
struct TrackingObj {
  inner: MemObjStore,
  head_acmp_get_cnt: Rc<Cell<usize>>,
  compactions_list_cnt: Rc<Cell<usize>>,
  op_log: Rc<RefCell<Vec<Box<str>>>>,
  pause_sst_get_once: Rc<Cell<bool>>,
  on_sst_get: OnSstGetCb,
  force_stale_scope: Rc<RefCell<Option<Box<str>>>>,
  short_range_len: Rc<Cell<Option<usize>>>,
}

impl TrackingObj {
  fn reset_counts(&self) {
    self.head_acmp_get_cnt.set(0);
    self.compactions_list_cnt.set(0);
    self.op_log.borrow_mut().clear();
  }
}

impl ObjStore for TrackingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if let Some(bad_scope) = self.force_stale_scope.borrow().as_deref()
      && cond
        .fence
        .as_ref()
        .is_some_and(|f| f.scope.as_ref() == bad_scope)
    {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(99),
        actual: cond.fence.map_or(Epoch(0), |f| f.epoch),
      });
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().ends_with("/head.acmp") {
      self
        .head_acmp_get_cnt
        .set(self.head_acmp_get_cnt.get().saturating_add(1));
      self.op_log.borrow_mut().push(Box::from("load_record"));
    }
    if key.as_str().contains("/sst/")
      && self.pause_sst_get_once.replace(false)
      && let Some(mut cb) = self.on_sst_get.borrow_mut().take()
    {
      cb();
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let mut bytes = self.inner.range_read(key, range).await?;
    if key.as_str().contains("/sst/")
      && let Some(cap) = self.short_range_len.get()
      && bytes.len() > cap
    {
      bytes.truncate(cap);
    }
    Ok(bytes)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if req.prefix.as_ref() == "compactions/" {
      self
        .compactions_list_cnt
        .set(self.compactions_list_cnt.get().saturating_add(1));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
struct GateBlockedSstObj {
  inner: MemObjStore,
  blocked_sst_key: Rc<RefCell<Option<Box<str>>>>,
  gate: Rc<LocalNotify>,
}

impl GateBlockedSstObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      blocked_sst_key: Rc::new(RefCell::new(None)),
      gate: Rc::new(LocalNotify::new()),
    }
  }
}

impl ObjStore for GateBlockedSstObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let blocked = self
      .blocked_sst_key
      .borrow()
      .as_deref()
      .is_some_and(|k| k == key.as_str());
    if blocked {
      self.gate.notified().await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn os3_02_orthogonal_writer_fence_and_compactor_failover_loop() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let obj = GateBlockedSstObj::new();
    let scope = "shard:1";

    // Advance writer fence independently to Epoch(5), simulating LsmEngine failover.
    assert_eq!(
      obj.inner.fence_epoch(scope, Epoch(5)).await.unwrap(),
      Epoch(5)
    );

    // Advance compactor fence independently to Epoch(2) on its dedicated fence scope.
    let mut coord = CompactionsStore::new(obj.inner.clone(), scope);
    assert_eq!(coord.fence_scope(), "compact:shard:1");
    assert_eq!(coord.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    let sst1 = encode_sst(&[SstEntry {
      key: b"k1".to_vec(),
      seq: 1,
      value: Some(b"v1".to_vec()),
    }])
    .unwrap();
    let sst2 = encode_sst(&[SstEntry {
      key: b"k2".to_vec(),
      seq: 2,
      value: Some(b"v2".to_vec()),
    }])
    .unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let k2 = sst_obj_key(scope, SstId(2)).unwrap();
    obj
      .inner
      .put(&k2, &sst2, PutCond::if_absent())
      .await
      .unwrap();

    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(2),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let job1 = coord
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();
    // Claim job1 with a dead worker and stale wall timestamp so worker loop must reclaim it.
    let _dead_claim = coord.claim_job("dead-worker", 10).await.unwrap().unwrap();

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_w = obj.clone();
    let handle = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("live-worker"),
        poll_ms: 5,
        heartbeat_ms: 25,
        lease_timeout_ms: 50,
        shutdown_grace_ms: 20,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      run_worker_loop(obj_w, &cfg, stop_c.notified()).await
    });

    for _ in 0..200 {
      let st = coord.load_state().await.unwrap();
      if st.job_li[0].state == CompactionJobState::Compacted {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    let st_after_job1 = coord.load_state().await.unwrap();
    assert_eq!(st_after_job1.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(
      st_after_job1.job_li[0].worker_id.as_deref(),
      Some("live-worker")
    );

    // Block SST 2 so job2 stays Running when stop_fut triggers graceful lease release under Epoch(2).
    *obj.blocked_sst_key.borrow_mut() = Some(Box::from(k2.as_str()));
    let job2 = coord
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 6, fence, 200)
      .await
      .unwrap();

    for _ in 0..200 {
      let st = coord.load_state().await.unwrap();
      if st
        .job_li
        .iter()
        .any(|j| j.id == job2.id && j.state == CompactionJobState::Running)
      {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop.notify_one();
    handle.await.unwrap().unwrap();
    *obj.blocked_sst_key.borrow_mut() = None;
    obj.gate.notify_one();

    let final_st = coord.load_state().await.unwrap();
    let j1 = final_st.job_li.iter().find(|j| j.id == job1.id).unwrap();
    let j2 = final_st.job_li.iter().find(|j| j.id == job2.id).unwrap();
    assert_eq!(j1.state, CompactionJobState::Compacted);
    assert_eq!(j2.state, CompactionJobState::Submitted);
    assert_eq!(j2.worker_id, None);
    // Writer epoch on shard:1 remains untouched at Epoch(5).
    assert!(matches!(
      obj.inner.fence_epoch(scope, Epoch(5)).await,
      Err(ObjErr::StaleEpoch {
        expected: Epoch(6),
        actual: Epoch(5),
      })
    ));
  });
}

#[test]
fn os3_02_zombie_worker_upload_sst_rejected_with_stale_epoch_and_zero_orphans() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let obj = TrackingObj::default();
    let scope = "shard:zombie";
    let sst1 = encode_sst(&[SstEntry {
      key: b"zk".to_vec(),
      seq: 1,
      value: Some(b"zv".to_vec()),
    }])
    .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let coord = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    coord
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 100)
      .await
      .unwrap();

    // Old worker claims job at Epoch(1), then coordinator advances compactor_epoch to Epoch(2).
    let mut zombie = CompactionWorker::new(
      CompactionsStore::new(obj.clone(), scope).with_epoch(Epoch(1)),
      WorkerCfg {
        worker_id: "zombie-w1".into(),
        bottommost_level: 6,
        next_output_sst_id: 10,
      },
    );
    let obj_inner = obj.inner.clone();
    let job_claimed = CompactionsStore::new(obj_inner.clone(), scope)
      .claim_job("zombie-w1", 110)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(job_claimed.worker_id.as_deref(), Some("zombie-w1"));

    // Now advance coordinator epoch to 2 while zombie worker still holds Epoch(1).
    let mut coord2 = CompactionsStore::new(obj_inner.clone(), scope);
    assert_eq!(coord2.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    // Re-queue a second Submitted job via coord2? No: directly run zombie CompactionWorker and
    // also test a claimed job reaching upload_sst_part by advancing fence inside fence_epoch!
    // First verify zombie claim path fails with StaleEpoch.
    let err = zombie.run_once(120).await.unwrap_err();
    assert!(matches!(
      err,
      CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      }
    ));

    // Second verify the exact upload_sst_part path: zombie claims job under Epoch(1) via
    // BlockingObj, coordinator calls advance_epoch(Epoch(2)), then zombie proceeds to upload SST!
    let obj_gate = GateBlockedSstObj::new();
    let scope2 = "shard:zombie2";
    let k1 = sst_obj_key(scope2, SstId(1)).unwrap();
    obj_gate
      .inner
      .put(&k1, &sst1, PutCond::if_absent())
      .await
      .unwrap();
    *obj_gate.blocked_sst_key.borrow_mut() = Some(Box::from(k1.as_str()));

    let mut coord_z2 = CompactionsStore::new(obj_gate.inner.clone(), scope2);
    coord_z2
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 100)
      .await
      .unwrap();

    let mut zombie2 = CompactionWorker::new(
      CompactionsStore::new(obj_gate.clone(), scope2).with_epoch(Epoch(1)),
      WorkerCfg {
        worker_id: "zombie-w2".into(),
        bottommost_level: 6,
        next_output_sst_id: 77,
      },
    );
    let zombie_task = spawn_local(async move { zombie2.run_once(130).await });

    // Wait until zombie2 has claimed the job and entered execute_one_job (paused at input SST read).
    for _ in 0..100 {
      if coord_z2.load_state().await.unwrap().job_li[0].state == CompactionJobState::Running {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
      coord_z2.load_state().await.unwrap().job_li[0].state,
      CompactionJobState::Running
    );

    // Coordinator advances compactor_epoch to Epoch(2) before zombie2 writes any output SST.
    assert_eq!(coord_z2.advance_epoch(Epoch(2)).await.unwrap(), Epoch(2));

    // Unblock zombie2 so it reaches upload_sst_part(SstId(77)) with stale Epoch(1).
    *obj_gate.blocked_sst_key.borrow_mut() = None;
    obj_gate.gate.notify_one();

    let res = zombie_task.await.unwrap();
    assert!(
      matches!(
        res,
        Err(CompactErr::StaleEpoch {
          expected: Epoch(2),
          actual: Epoch(1),
        })
      ),
      "zombie upload_sst_part must return StaleEpoch, got {res:?}"
    );

    // Verify zero orphan output SSTs were written to object storage.
    let sst_page = obj_gate
      .inner
      .list_page(&ListPageReq::prefix("shard/zombie2/sst/", 64))
      .await
      .unwrap();
    assert_eq!(sst_page.item_li.len(), 1);
    assert_eq!(sst_page.item_li[0].key, k1);
  });
}

#[test]
fn os3_03_safegc_prevents_toctou_and_protects_committed_outputs() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let obj = TrackingObj::default();
    let scope = "shard:gc-toctou";
    let sst = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v".to_vec()),
    }])
    .unwrap();
    for id in [1_u64, 2, 99] {
      obj
        .put(
          &sst_obj_key(scope, SstId(id)).unwrap(),
          &sst,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(10, 100);
    let fence10 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 10,
      min_l0_ulid_ms: 100,
    };
    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(2)], 6, fence10, 10)
      .await
      .unwrap();
    let claimed = store.claim_job("w-gc", 20).await.unwrap().unwrap();
    store
      .mark_compacted(claimed.id, "w-gc", claimed.epoch, vec![SstId(99)], 30)
      .await
      .unwrap();

    // Job J commits to v11 before sweep_sst executes; even if load_live_sst observes stale v10,
    // SafeGc reads .compactions first and protects Committed job output SstId(99).
    store
      .commit_job(
        PublishedManifestProof {
          shard: claimed.shard,
          job_id: job.id,
          job_epoch: claimed.epoch,
          base_manifest_ver: 10,
          published_manifest_ver: 11,
          output_sst_li: vec![SstId(99)],
        },
        40,
      )
      .await
      .unwrap();

    obj.reset_counts();
    let gc = SafeGc::new(store.clone());
    let op_log = Rc::clone(&obj.op_log);
    let report = gc
      .sweep_sst(
        &[(SstId(99), 100)],
        || {
          op_log.borrow_mut().push(Box::from("load_live_sst"));
          async {
            Ok(LiveSstSnapshot {
              live_sst_li: vec![SstId(1), SstId(2)],
              manifest_ver: 10,
              next_sst_id: 100,
            })
          }
        },
        5_000,
        1_000,
      )
      .await
      .unwrap();

    assert_eq!(
      *obj.op_log.borrow(),
      vec![Box::from("load_record"), Box::from("load_live_sst")]
    );
    assert!(!report.deleted_sst_li.contains(&SstId(99)));
    assert_eq!(report.kept_cnt, 1);
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(99)).unwrap())
        .await
        .is_ok()
    );
  });
}

#[test]
fn os3_03_safegc_protects_unregistered_inflight_sst_past_10x_grace_window() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "shard:gc-cutoff";
    let sst = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v".to_vec()),
    }])
    .unwrap();
    for id in [1_u64, 50, 120] {
      obj
        .put(
          &sst_obj_key(scope, SstId(id)).unwrap(),
          &sst,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(5, 100);
    let gc = SafeGc::new(store.clone());
    let grace_ms = 1_000_u64;
    let now_ms = 10 * grace_ms + 500;

    // SstId(120) was uploaded in-flight without checkpoint_cas or manifest publication yet;
    // safe_sst_cutoff <= 120 must retain SstId(120) even after 10 * grace_ms while deleting 50.
    let report = gc
      .sweep_sst(
        &[(SstId(50), 100), (SstId(120), 100)],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: vec![SstId(1)],
            manifest_ver: 5,
            next_sst_id: 120,
          })
        },
        now_ms,
        grace_ms,
      )
      .await
      .unwrap();

    assert_eq!(report.deleted_sst_li, vec![SstId(50)]);
    assert_eq!(report.kept_cnt, 1);
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(50)).unwrap())
        .await
        .is_err()
    );
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(120)).unwrap())
        .await
        .is_ok()
    );
  });
}

#[test]
fn os3_06_single_head_get_and_fault_isolation_without_hol_blocking() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    // Part 1: Verify single head.acmp GET across reclaim_and_claim_job + execute_one_job start.
    let obj = TrackingObj::default();
    let scope = "scope:single-get";
    let sst1 = encode_sst(&[SstEntry {
      key: b"a".to_vec(),
      seq: 1,
      value: Some(b"1".to_vec()),
    }])
    .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();

    let gets_at_sst_start = Rc::new(Cell::new(0_usize));
    let sst_started = Rc::new(LocalNotify::new());
    let gets_ref = Rc::clone(&obj.head_acmp_get_cnt);
    let snap_ref = Rc::clone(&gets_at_sst_start);
    let started_ref = Rc::clone(&sst_started);
    obj.pause_sst_get_once.set(true);
    *obj.on_sst_get.borrow_mut() = Some(Box::new(move || {
      snap_ref.set(gets_ref.get());
      started_ref.notify_one();
    }));
    obj.reset_counts();

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_w = obj.clone();
    let h = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("w-rpc"),
        poll_ms: 10,
        heartbeat_ms: 50,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      run_worker_loop(obj_w, &cfg, stop_c.notified()).await
    });

    sst_started.notified().await;
    assert_eq!(
      gets_at_sst_start.get(),
      1,
      "claim + start must read head.acmp exactly once before reading input SST"
    );

    for _ in 0..100 {
      if store.load_latest().await.unwrap().job_li[0].state == CompactionJobState::Compacted {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop.notify_one();
    h.await.unwrap().unwrap();

    assert!(
      obj.compactions_list_cnt.get() <= 4,
      "must not scan compactions/ on every poll tick, got {}",
      obj.compactions_list_cnt.get()
    );

    // Part 2: Head-of-line isolation when bad:1 is corrupt and stale:1 returns StaleEpoch.
    let iso_obj = TrackingObj::default();
    let corrupt_key = anydb_spi_obj::ObjKey::parse("compactions/bad:1/head.acmp").unwrap();
    iso_obj
      .put(&corrupt_key, b"NOT_ACMP", PutCond::overwrite())
      .await
      .unwrap();

    let stale_store = CompactionsStore::new(iso_obj.clone(), "stale:1");
    iso_obj
      .put(
        &sst_obj_key("stale:1", SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    stale_store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();
    *iso_obj.force_stale_scope.borrow_mut() = Some(Box::from("compact:stale:1"));

    let healthy_store = CompactionsStore::new(iso_obj.clone(), "healthy:2");
    iso_obj
      .put(
        &sst_obj_key("healthy:2", SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    healthy_store
      .plan_jobs(ShardId::new(2), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();

    let t0 = try_wall_clock_ms().unwrap();
    let stop2 = Rc::new(LocalNotify::new());
    let stop2_c = Rc::clone(&stop2);
    let obj_iso = iso_obj.clone();
    let h2 = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("w-iso"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      run_worker_loop(obj_iso, &cfg, stop2_c.notified()).await
    });

    for _ in 0..100 {
      if healthy_store.load_state().await.unwrap().job_li[0].state == CompactionJobState::Compacted
      {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    let elapsed_ms = try_wall_clock_ms().unwrap().saturating_sub(t0);
    stop2.notify_one();
    let loop_res = h2.await.unwrap();
    assert!(
      matches!(loop_res, Err(CompactErr::CorruptFormat)),
      "shutdown release must surface corrupt scope error after serving healthy scopes: {loop_res:?}"
    );

    assert_eq!(
      healthy_store.load_state().await.unwrap().job_li[0].state,
      CompactionJobState::Compacted
    );
    assert!(
      elapsed_ms < 500,
      "healthy:2 was delayed by bad/stale scopes: {elapsed_ms}ms"
    );
  });
}

#[test]
fn rv55_04_short_index_range_read_returns_corrupt_format_and_cursor_merges() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let obj = TrackingObj::default();
    let scope = "shard:rv55";

    // Build a valid SST then insert 70 KiB metaindex padding so footer.index_off precedes the
    // 64 KiB tail prefetch window and forces StreamCursor::open onto range_read.
    let raw = encode_sst(&[
      SstEntry {
        key: b"k1".to_vec(),
        seq: 1,
        value: Some(b"v1".to_vec()),
      },
      SstEntry {
        key: b"k2".to_vec(),
        seq: 2,
        value: Some(b"v2".to_vec()),
      },
    ])
    .unwrap();
    let mut footer = SstFooter::decode(&raw[raw.len() - FOOTER_LEN..]).unwrap();
    let pad_len = 70_000_usize;
    let mut padded = Vec::with_capacity(raw.len() + pad_len);
    padded.extend_from_slice(&raw[..raw.len() - FOOTER_LEN]);
    padded.resize(raw.len() - FOOTER_LEN + pad_len, 0);
    footer.metaindex_len = u32::try_from(pad_len).unwrap();
    padded.extend_from_slice(&footer.encode());

    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &padded,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();

    // Truncate range_read responses below index_len so StreamCursor::open sees a short read.
    obj.short_range_len.set(Some(4));
    let mut worker = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-short".into(),
        bottommost_level: 6,
        next_output_sst_id: 10,
      },
    );
    let err = worker.run_once(20).await.unwrap_err();
    assert!(
      matches!(err, CompactErr::CorruptFormat),
      "expected CorruptFormat on short index range_read, got {err:?}"
    );

    // Clear short-read fault, reset job, and verify padded SST merges cleanly through StreamCursor.
    obj.short_range_len.set(None);
    let job2 = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 30)
      .await
      .unwrap();
    let _ = job2;
    let out = worker.run_once(40).await.unwrap();
    let anydb_kv_compact_worker::WorkerOutcome::Compacted {
      output_sst_id,
      entry_cnt,
      ..
    } = out
    else {
      panic!("expected Compacted outcome");
    };
    assert_eq!(entry_cnt, 2);
    let merged = decode_sst(
      &obj
        .get(&sst_obj_key(scope, output_sst_id).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(merged.len(), 2);
    assert_eq!(merged[0].key, b"k1");
    assert_eq!(merged[1].key, b"k2");
  });
}
