#[path = "support/gc_manifest.rs"]
mod gc_manifest;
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
  CompactionWorker, LocalNotify, LoopCfg, SafeGc, ScopeGcTracker, WorkerCfg, WorkerOutcome,
  run_worker_loop, sst_obj_key,
};
use anydb_kv_format::{FOOTER_LEN, SstFooter, SstIndex};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use gc_manifest::put_gc_manifest;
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
    if key.as_str().ends_with("/manifest") {
      self.op_log.borrow_mut().push(Box::from("load_manifest"));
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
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

impl ObjStreamStore for TrackingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if let Some(bad_scope) = self.force_stale_scope.borrow().as_deref()
      && init
        .cond
        .fence
        .as_ref()
        .is_some_and(|f| f.scope.as_ref() == bad_scope)
    {
      return Err(ObjErr::StaleEpoch {
        expected: Epoch(99),
        actual: init.cond.fence.map_or(Epoch(0), |f| f.epoch),
      });
    }
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[test]
fn os3_03_safegc_prevents_toctou_and_protects_committed_outputs() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = TrackingObj::default();
    let scope = "71";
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

    // Job J commits to v11 before the GC sweep executes; even if the Manifest snapshot is stale,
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

    put_gc_manifest(&obj, 71, 10, 100, &[SstId(1), SstId(2)]).await;
    let gc = SafeGc::new(store.clone());
    let mut tracker = ScopeGcTracker::default();
    // Observe candidates before the grace window elapses so the verification sweep below cannot
    // retain them merely because `now_ms - first_seen_ms < grace_ms`.
    gc.sweep_scope_if_manifest(4_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    obj.reset_counts();
    let report = gc
      .sweep_scope_if_manifest(5_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();

    assert_eq!(
      *obj.op_log.borrow(),
      vec![Box::from("load_record"), Box::from("load_manifest")]
    );
    assert!(!report.deleted_sst_li.contains(&SstId(99)));
    assert_eq!(report.kept_cnt, 3);
    let key99 = sst_obj_key(scope, SstId(99)).unwrap();
    let meta99 = obj.head(&key99).await.unwrap();
    assert_eq!(meta99.key, key99);
    assert!(meta99.size_byte > 0);
  }));
}

#[test]
fn os3_03_safegc_protects_unregistered_inflight_sst_past_10x_grace_window() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "72";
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

    put_gc_manifest(&obj, 72, 5, 120, &[SstId(1)]).await;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(5, 100);
    let gc = SafeGc::new(store.clone());
    let grace_ms = 1_000_u64;
    let now_ms = 10 * grace_ms + 500;
    let mut tracker = ScopeGcTracker::default();

    // SstId(120) was uploaded in-flight without checkpoint_cas or manifest publication yet;
    // safe_sst_cutoff <= 120 must retain SstId(120) even after 10 * grace_ms while deleting 50.
    let _ = gc
      .sweep_scope_if_manifest(now_ms - grace_ms, grace_ms, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    let report = gc
      .sweep_scope_if_manifest(now_ms, grace_ms, &mut tracker)
      .await
      .unwrap()
      .unwrap();

    assert_eq!(report.deleted_sst_li, vec![SstId(50)]);
    assert_eq!(report.kept_cnt, 2);
    assert!(matches!(
      obj.head(&sst_obj_key(scope, SstId(50)).unwrap()).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(
      obj
        .head(&sst_obj_key(scope, SstId(120)).unwrap())
        .await
        .unwrap()
        .size_byte,
      sst.len() as u64
    );
  }));
}

#[test]
fn os3_06_single_head_get_and_fault_isolation_without_hol_blocking() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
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
        staging_dir: None,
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
    let corrupt_key = ObjKey::parse("compactions/bad:1/head.acmp").unwrap();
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
        staging_dir: None,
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
  }));
}

#[test]
fn rv55_04_short_index_range_read_returns_corrupt_format_and_cursor_merges() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let obj = TrackingObj::default();
    let scope = "shard:rv55";

    // Build a valid SST then expand its AIDX index frame past 70 KiB so footer.index_off precedes
    // the 64 KiB tail prefetch window and forces StreamCursor::open onto range_read.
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
    let idx_start = footer.index_off as usize;
    let idx_end = idx_start + footer.index_len as usize;
    let mut idx = SstIndex::decode_checked(&raw[idx_start..idx_end]).unwrap();
    if let Some(last) = idx.entry_li.last_mut() {
      last.sep_key = vec![b'z'; 70_000];
    }
    let padded_idx = idx.encode_checked().unwrap();
    let mut padded = Vec::with_capacity(idx_start + padded_idx.len() + FOOTER_LEN);
    padded.extend_from_slice(&raw[..idx_start]);
    padded.extend_from_slice(&padded_idx);
    footer.index_len = u32::try_from(padded_idx.len()).unwrap();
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
    let WorkerOutcome::Compacted {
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
  }));
}
