//! R2L7_04 and R2L7_06 regressions: conservative `SafeGc` dual-allocator cutoff,
//! pre-upload output SST reservation protection, hot-scope starvation prevention,
//! vanished-scope eviction, and concrete `ScopeDiscovery` error reporting.

use core::future::Future;
#[path = "support/gc_manifest.rs"]
mod gc_manifest;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  rc::Rc,
  time::Duration,
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  LocalNotify, LoopCfg, SafeGc, ScopeDiscovery, ScopeGcTracker, discover_scope_li, run_worker_loop,
  run_worker_loop_with, sst_obj_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactScheduler, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use gc_manifest::put_gc_manifest;
use hio::{Runtime, spawn_local, time::sleep};
use sst_encode::{SstEntry, encode_sst};

#[derive(Clone, Default)]
struct CountingObj {
  inner: MemObjStore,
  head_keys: Rc<RefCell<Vec<Box<str>>>>,
  transient_get_errs: Rc<Cell<usize>>,
}

impl ObjStreamStore for CountingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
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

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.head_keys.borrow_mut().push(Box::from(key.as_str()));
    let left = self.transient_get_errs.get();
    if left > 0 {
      self.transient_get_errs.set(left - 1);
      return Err(ObjErr::PeerDraining);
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
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

type ErrLog = Rc<RefCell<Vec<(String, JobId, String)>>>;

struct ProbeDiscovery {
  obj: CountingObj,
  has_known: bool,
  refresh_cnt: Rc<Cell<usize>>,
  err_log: ErrLog,
  fail_polls: usize,
  discovery_err_cnt: Rc<Cell<usize>>,
}

impl ScopeDiscovery for ProbeDiscovery {
  async fn poll_scopes(
    &mut self,
    last_refresh_ms: Option<u64>,
    now_mono_ms: u64,
    discover_refresh_ms: u64,
  ) -> CompactResult<Option<(bool, Vec<String>)>> {
    let due = last_refresh_ms.is_none()
      || !self.has_known
      || now_mono_ms.saturating_sub(last_refresh_ms.unwrap_or(0)) >= discover_refresh_ms;
    if !due {
      return Ok(None);
    }
    if self.fail_polls > 0 {
      self.fail_polls -= 1;
      return Err(CompactErr::Unavailable("transient discovery error".into()));
    }
    let list = discover_scope_li(&self.obj).await?;
    self.has_known = !list.is_empty();
    self.refresh_cnt.set(self.refresh_cnt.get() + 1);
    Ok(Some((true, list)))
  }

  fn on_job_error(&mut self, scope: &str, job_id: JobId, err: &CompactErr) {
    self
      .err_log
      .borrow_mut()
      .push((scope.to_owned(), job_id, err.to_string()));
  }

  fn on_discovery_error(&mut self, _err: &CompactErr) {
    self
      .discovery_err_cnt
      .set(self.discovery_err_cnt.get().saturating_add(1));
  }
}

fn sample_sst(key: &[u8], seq: u64) -> Vec<u8> {
  encode_sst(&[SstEntry {
    key: key.to_vec(),
    seq,
    value: Some(b"val".to_vec()),
  }])
  .unwrap()
}

#[test]
fn r2l7_04_safe_gc_takes_min_cutoff_across_live_and_rec_next_sst_id() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "91";
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence, 10)
      .await
      .unwrap();
    let claimed = store.claim_job("w-min", 20).await.unwrap().unwrap();
    // Advance the decoupled next_sst_id counter to 80 while live.next_sst_id will report 100.
    let alloc = store.alloc_output_sst_id(79).await.unwrap();
    assert_eq!(alloc, 79);
    assert_eq!(store.alloc_output_sst_id(0).await.unwrap(), 80);
    let rec = store.load_record().await.unwrap();
    assert_eq!(rec.next_sst_id, 2);
    store
      .mark_compacted(claimed.id, "w-min", claimed.epoch, vec![SstId(1)], 30)
      .await
      .unwrap();
    assert_eq!(job.id, claimed.id);

    // Seed orphans sst/70 and sst/85 (< live.next_sst_id 100, despite rec.next_sst_id = 80),
    // plus un-committed in-flight flush sst/105 (>= live.next_sst_id 100).
    for id in [70_u64, 85, 105] {
      obj
        .put(
          &sst_obj_key(scope, SstId(id)).unwrap(),
          &sample_sst(b"k", id),
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    put_gc_manifest(&obj, 91, 1, 100, &[SstId(1)]).await;
    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();
    let _ = gc
      .sweep_scope_if_manifest(9_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    let report = gc
      .sweep_scope_if_manifest(10_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(report.deleted_sst_li, vec![SstId(70), SstId(85)]);
    assert_eq!(report.kept_cnt, 1);
    assert_eq!(
      obj
        .head(&sst_obj_key(scope, SstId(105)).unwrap())
        .await
        .unwrap()
        .size_byte,
      sample_sst(b"k", 105).len() as u64
    );
    for deleted in [70_u64, 85] {
      assert!(matches!(
        obj.head(&sst_obj_key(scope, SstId(deleted)).unwrap()).await,
        Err(ObjErr::NotFound)
      ));
    }
  }));
}

#[test]
fn r2l7_04_safe_gc_protects_reserved_in_flight_output_sst_before_upload_completes() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "92";
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence, 10)
      .await
      .unwrap();
    let claimed = store.claim_job("w-res", 20).await.unwrap().unwrap();
    let reserved_id = store
      .alloc_job_output_sst_id(job.id, "w-res", claimed.epoch, 79)
      .await
      .unwrap();
    assert_eq!(reserved_id, 79);

    // Worker uploaded sst/79 while job is still Running (before heartbeat or mark_compacted).
    obj
      .put(
        &sst_obj_key(scope, SstId(79)).unwrap(),
        &sample_sst(b"k", 79),
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    put_gc_manifest(&obj, 92, 1, 100, &[SstId(1)]).await;
    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();
    // Observe the in-flight output before the grace window elapses so the verification sweep below
    // cannot retain it merely because `now_ms - first_seen_ms < grace_ms`.
    gc.sweep_scope_if_manifest(2_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    let report = gc
      .sweep_scope_if_manifest(10_000, 1_000, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert!(report.deleted_sst_li.is_empty());
    assert_eq!(report.kept_cnt, 1);
    assert_eq!(
      obj
        .head(&sst_obj_key(scope, SstId(79)).unwrap())
        .await
        .unwrap()
        .size_byte,
      sample_sst(b"k", 79).len() as u64
    );
  }));
}

#[test]
fn r2l7_06_hot_scope_does_not_starve_newly_created_scope_in_run_worker_loop() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let hot_scope = "shard-hot";
    let cold_scope = "shard-cold";

    obj
      .put(
        &sst_obj_key(hot_scope, SstId(1)).unwrap(),
        &sample_sst(b"a", 1),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(cold_scope, SstId(1)).unwrap(),
        &sample_sst(b"b", 1),
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let hot_store = CompactionsStore::new(obj.clone(), hot_scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    hot_store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(1)],
        target_level: 6,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: true,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 10,
      })
      .await
      .unwrap();

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_w = obj.clone();
    let handle = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("w-fair"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 2,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop(obj_w, &cfg, stop_c.notified()).await
    });

    // Keep feeding hot_scope every time its job finishes so prev_claimed_any stays active,
    // then introduce cold_scope mid-stream and assert cold_scope completes within discovery cadence.
    let mut cold_job_id = None;
    let cold_store = CompactionsStore::new(obj.clone(), cold_scope).with_manifest_fence(1, 100);
    let mut hot_seq = 1_u64;
    let mut cold_done = false;
    for tick in 0..200_u64 {
      let st = hot_store.load_state().await.unwrap();
      if st
        .job_li
        .iter()
        .all(|j| j.state == CompactionJobState::Compacted)
      {
        hot_seq += 1;
        let f = CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: hot_seq,
          min_l0_ulid_ms: 100 + hot_seq,
        };
        hot_store
          .plan_job_with_meta(PlanJobOpts {
            shard: ShardId::new(1),
            input_sst_li: vec![SstId(1)],
            target_level: 6,
            fence: f,
            tier_spec: None,
            key_range: CompactionRange::full(),
            max_output_bytes: 0,
            can_drop_tombstones: true,
            input_level_li: vec![(0, SstId(1))],
            now_ms: 10 + hot_seq,
          })
          .await
          .unwrap();
      }
      if tick == 8 {
        let j = cold_store
          .plan_job_with_meta(PlanJobOpts {
            shard: ShardId::new(2),
            input_sst_li: vec![SstId(1)],
            target_level: 6,
            fence,
            tier_spec: None,
            key_range: CompactionRange::full(),
            max_output_bytes: 0,
            can_drop_tombstones: true,
            input_level_li: vec![(0, SstId(1))],
            now_ms: 50,
          })
          .await
          .unwrap();
        cold_job_id = Some(j.id);
      }
      if let Some(cid) = cold_job_id {
        let cst = cold_store.load_state().await.unwrap();
        if cst
          .job_li
          .iter()
          .any(|j| j.id == cid && j.state == CompactionJobState::Compacted)
        {
          cold_done = true;
          break;
        }
      }
      sleep(Duration::from_millis(5)).await;
    }

    stop.notify_one();
    handle.await.unwrap().unwrap();
    assert!(
      cold_done,
      "hot scope must not starve newly created cold scope"
    );
  }));
}

#[test]
fn r2l7_06_vanished_scope_is_evicted_and_job_error_surfaced_via_scope_discovery() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = CountingObj::default();
    let keep_scope = "shard-keep";
    let gone_scope = "shard-gone";

    // Seed corrupt SST bytes in keep_scope to exercise concrete error forwarding.
    obj
      .put(
        &sst_obj_key(keep_scope, SstId(1)).unwrap(),
        b"corrupt-sst",
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let keep_store = CompactionsStore::new(obj.clone(), keep_scope).with_manifest_fence(1, 100);
    let gone_store = CompactionsStore::new(obj.clone(), gone_scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let bad_job = keep_store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();
    // Create gone_scope head.acmp without any job so it starts in known_scope_li.
    let gone_job = gone_store
      .plan_jobs(ShardId::new(2), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();
    let cg = gone_store.claim_job("w-tmp", 11).await.unwrap().unwrap();
    gone_store
      .mark_failed(gone_job.id, "w-tmp", cg.epoch, "done", 12)
      .await
      .unwrap();

    let refresh_cnt = Rc::new(Cell::new(0));
    let err_log = Rc::new(RefCell::new(Vec::new()));
    let discovery = ProbeDiscovery {
      obj: obj.clone(),
      has_known: false,
      refresh_cnt: Rc::clone(&refresh_cnt),
      err_log: Rc::clone(&err_log),
      fail_polls: 0,
      discovery_err_cnt: Rc::new(Cell::new(0)),
    };

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_w = obj.clone();
    let handle = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("w-evict"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop_with(obj_w, &cfg, stop_c.notified(), discovery).await
    });

    // Wait for first discovery + bad_job error callback.
    for _ in 0..100 {
      if refresh_cnt.get() >= 1 && !err_log.borrow().is_empty() {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    assert!(
      err_log
        .borrow()
        .iter()
        .any(|(s, jid, _)| s == keep_scope && *jid == bad_job.id),
      "execute_claimed_job must report concrete failure via ScopeDiscovery::on_job_error"
    );

    // Delete gone_scope's head.acmp and wait for a full discovery refresh to evict it.
    let gone_head = ObjKey::parse("compactions/shard-gone/head.acmp").unwrap();
    assert!(obj.delete(&gone_head, DeleteCond::any()).await.unwrap());
    let target_refresh = refresh_cnt.get() + 2;
    for _ in 0..200 {
      if refresh_cnt.get() >= target_refresh {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    assert!(refresh_cnt.get() >= target_refresh);

    // Clear recorded gets and verify shard-gone is never polled again.
    obj.head_keys.borrow_mut().clear();
    sleep(Duration::from_millis(40)).await;
    let polled: BTreeSet<String> = obj
      .head_keys
      .borrow()
      .iter()
      .map(|k| k.as_ref().to_owned())
      .collect();
    assert!(
      !polled.contains("compactions/shard-gone/head.acmp"),
      "evicted scope must no longer be polled: {polled:?}"
    );

    stop.notify_one();
    handle.await.unwrap().unwrap();
  }));
}

#[test]
fn hi1_07_worker_retrying_obj_and_discovery_backoff_recover() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = CountingObj::default();
    let scope = "shard-backoff-ok";
    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sample_sst(b"k1", 1),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
      .await
      .unwrap();

    // Inject 2 discovery failures followed by 2 transient PeerDraining GET errors.
    obj.transient_get_errs.set(2);
    let refresh_cnt = Rc::new(Cell::new(0));
    let discovery_err_cnt = Rc::new(Cell::new(0));
    let err_log = Rc::new(RefCell::new(Vec::new()));
    let discovery = ProbeDiscovery {
      obj: obj.clone(),
      has_known: false,
      refresh_cnt: Rc::clone(&refresh_cnt),
      err_log: Rc::clone(&err_log),
      fail_polls: 2,
      discovery_err_cnt: Rc::clone(&discovery_err_cnt),
    };

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_w = obj.clone();
    let handle = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("w-backoff"),
        poll_ms: 2,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      run_worker_loop_with(obj_w, &cfg, stop_c.notified(), discovery).await
    });

    for _ in 0..200 {
      // Wait until the background WorkerRetryingObj consumes all injected errors.
      if obj.transient_get_errs.get() > 0 {
        sleep(Duration::from_millis(5)).await;
        continue;
      }
      let st = store.load_state().await.unwrap();
      if st.job_li[0].id == job.id && st.job_li[0].state == CompactionJobState::Compacted {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }

    stop.notify_one();
    handle.await.unwrap().unwrap();

    let st = store.load_state().await.unwrap();
    assert_eq!(st.job_li[0].state, CompactionJobState::Compacted);
    assert_eq!(discovery_err_cnt.get(), 2);
    assert_eq!(obj.transient_get_errs.get(), 0);
    assert!(err_log.borrow().is_empty());
  }));
}
