//! R2L7_05 regressions: Manifest-backed `SafeGc` production sweep, orphan first-seen
//! grace-window tracking, fail-closed edit-gap protection, and `run_worker_and_gc_loop`.

use core::future::Future;
#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::time::Duration;
use std::{cell::RefCell, rc::Rc};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, SafeGc, ScopeGcTracker, WorkerLoopEvent, load_live_sst_snapshot_from_obj,
  run_worker_and_gc_loop, sst_obj_key, sweep_discovered_scopes_round,
};
use anydb_kv_format::{
  FilterKeyDomain, Manifest, SstMeta, VersionEdit, encode_manifest, encode_version_edit,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
};
use hio_sync::Notify;
use sst_encode::{SstEntry, encode_sst};

fn sample_sst(key: &[u8], seq: u64) -> Vec<u8> {
  encode_sst(&[SstEntry {
    key: key.to_vec(),
    seq,
    value: Some(b"val".to_vec()),
  }])
  .unwrap()
}

fn meta(id: u64, level: u8) -> SstMeta {
  SstMeta::new(
    id,
    level,
    b"a".to_vec(),
    b"z".to_vec(),
    64,
    1,
    FilterKeyDomain::FullKey,
  )
}

async fn seed_sst(obj: &MemObjStore, scope: &str, id: u64) {
  obj
    .put(
      &sst_obj_key(scope, SstId(id)).unwrap(),
      &sample_sst(b"k", id),
      PutCond::if_absent(),
    )
    .await
    .unwrap();
}

async fn put_manifest(obj: &MemObjStore, manifest: &Manifest) {
  let key = ObjKey::parse(&format!("shard/{}/manifest", manifest.shard_id)).unwrap();
  let bytes = encode_manifest(manifest).unwrap();
  obj.put(&key, &bytes, PutCond::overwrite()).await.unwrap();
}

async fn put_edit(obj: &MemObjStore, edit: &VersionEdit) {
  let key = ObjKey::parse(&format!(
    "shard/{}/manifest.edit/{:020}",
    edit.shard_id, edit.edit_seq
  ))
  .unwrap();
  let bytes = encode_version_edit(edit).unwrap();
  obj.put(&key, &bytes, PutCond::overwrite()).await.unwrap();
}

async fn sst_exists(obj: &MemObjStore, scope: &str, id: u64) -> bool {
  let key = sst_obj_key(scope, SstId(id)).unwrap();
  match obj.head(&key).await {
    Ok(_) => true,
    Err(ObjErr::NotFound) => false,
    Err(err) => panic!("unexpected head error for {key}: {err}"),
  }
}

#[test]
fn r2l7_05_load_manifest_replays_checkpoint_and_edits() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let mut backing_meta = meta(9, 1);
    backing_meta.backing = Some((42, 3));

    put_manifest(
      &obj,
      &Manifest {
        shard_id: 42,
        epoch: 4,
        edit_seq: 2,
        next_sst_id: 20,
        wal_flushed_seq: 100,
        low_watermark_seq: 50,
        sst_li: vec![meta(2, 0), meta(5, 1), backing_meta],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    // Historical edit <= checkpoint edit_seq must be skipped without failing sequence checks.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 42,
        edit_seq: 2,
        epoch: 4,
        next_sst_id: 19,
        wal_flushed_seq: 90,
        low_watermark_seq: 40,
        add_sst_li: vec![meta(5, 1)],
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    // Incremental edit 3 adds sst 11 and retires sst 2.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 42,
        edit_seq: 3,
        epoch: 4,
        next_sst_id: 21,
        wal_flushed_seq: 110,
        low_watermark_seq: 60,
        add_sst_li: vec![meta(11, 0)],
        del_sst_id_li: vec![2],
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    let snap = load_live_sst_snapshot_from_obj(&obj, "42")
      .await
      .unwrap()
      .expect("manifest snapshot must resolve for shard 42");
    let mut live_ids: Vec<u64> = snap.live_sst_li.iter().map(|id| id.0).collect();
    live_ids.sort_unstable();
    assert_eq!(live_ids, vec![3, 5, 9, 11]);
    assert_eq!(snap.manifest_ver, 3);
    assert_eq!(snap.next_sst_id, 21);

    let prefixed = load_live_sst_snapshot_from_obj(&obj, "shard/42")
      .await
      .unwrap()
      .expect("shard/-prefixed scope must resolve identically");
    assert_eq!(prefixed.manifest_ver, 3);

    assert_eq!(
      load_live_sst_snapshot_from_obj(&obj, "43").await.unwrap(),
      None
    );
    assert_eq!(
      load_live_sst_snapshot_from_obj(&obj, "non-numeric")
        .await
        .unwrap(),
      None
    );
  }));
}

#[test]
fn r2l7_05_manifest_edit_gap_fails_closed_without_deleting_ssts() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "7";
    let store = CompactionsStore::new(obj.clone(), scope);
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 10,
      })
      .await
      .unwrap();

    seed_sst(&obj, scope, 1).await;
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 7,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 10,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![meta(2, 0)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;
    // Deliberate gap: edit_seq 2 is missing before edit_seq 3.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 7,
        edit_seq: 3,
        epoch: 1,
        next_sst_id: 11,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: Vec::new(),
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    let err = load_live_sst_snapshot_from_obj(&obj, scope)
      .await
      .unwrap_err();
    assert!(matches!(err, CompactErr::CorruptFormat));

    let mut tracker = ScopeGcTracker::default();
    let batch = sweep_discovered_scopes_round(&obj, 100_000, 0, &mut tracker)
      .await
      .unwrap()
      .batch;
    assert_eq!(batch.failed_scope_li.len(), 1);
    assert_eq!(batch.failed_scope_li[0].0.as_ref(), scope);
    assert!(matches!(
      batch.failed_scope_li[0].1,
      CompactErr::CorruptFormat
    ));
    assert_eq!(batch.deleted_cnt, 0);
    assert!(sst_exists(&obj, scope, 1).await);
  }));
}

#[test]
fn r2l7_05_sweep_respects_grace_window_after_sst_becomes_unreferenced() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "77";
    let store = CompactionsStore::new(obj.clone(), scope);
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 20,
      })
      .await
      .unwrap();

    // Seed an initial orphan (5) and two live SSTs (10, 20).
    for id in [5_u64, 10, 20] {
      seed_sst(&obj, scope, id).await;
    }
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 77,
        epoch: 1,
        edit_seq: 10,
        next_sst_id: 100,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![meta(10, 0), meta(20, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();

    // t=1_000: orphan 5 is observed for the first time (kept for grace=500). Live 10/20 stay untracked.
    let rep1 = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert!(rep1.deleted_sst_li.is_empty());
    assert_eq!(rep1.kept_cnt, 3);

    // t=1_400: age 400 < 500 -> orphan 5 still retained.
    let rep2 = gc
      .sweep_scope_if_manifest(1_400, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert!(rep2.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 5).await);

    // Retire sst 10 after t=1_400 via incremental edit 11.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 77,
        edit_seq: 11,
        epoch: 1,
        next_sst_id: 100,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: Vec::new(),
        del_sst_id_li: vec![10],
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    // t=1_550: orphan 5 is deleted (age 550 >= 500), while newly unreferenced sst 10 must get a
    // full 500ms grace window starting at t=1_550 and NOT inherit t=1_000.
    let rep3 = gc
      .sweep_scope_if_manifest(1_550, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(rep3.deleted_sst_li, vec![SstId(5)]);
    assert_eq!(rep3.kept_cnt, 2);
    assert!(!sst_exists(&obj, scope, 5).await);
    assert!(sst_exists(&obj, scope, 10).await);
    assert!(sst_exists(&obj, scope, 20).await);

    // t=2_100: sst 10 now expired (age 550 >= 500) -> deleted; live sst 20 stays intact.
    let rep4 = gc
      .sweep_scope_if_manifest(2_100, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(rep4.deleted_sst_li, vec![SstId(10)]);
    assert!(!sst_exists(&obj, scope, 10).await);
    assert!(sst_exists(&obj, scope, 20).await);
  }));
}

#[test]
fn r2l7_05_run_worker_and_gc_loop_sweeps_manifest_scope_and_skips_uninitialized() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "88";
    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    };
    let job = store
      .plan_jobs(ShardId::new(88), vec![SstId(1)], 1, fence, 10)
      .await
      .unwrap();
    let claimed = store.claim_job("seed-w", 20).await.unwrap().unwrap();
    store
      .mark_compacted(claimed.id, "seed-w", claimed.epoch, vec![SstId(2)], 30)
      .await
      .unwrap();
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(88),
          job_id: job.id,
          job_epoch: claimed.epoch,
          base_manifest_ver: 1,
          published_manifest_ver: 2,
          output_sst_li: vec![SstId(2)],
        },
        40,
      )
      .await
      .unwrap();
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 2,
      })
      .await
      .unwrap();

    seed_sst(&obj, scope, 1).await;
    seed_sst(&obj, scope, 2).await;
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 88,
        epoch: 1,
        edit_seq: 2,
        next_sst_id: 10,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![meta(2, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    // Non-manifest scope with .compactions head must remain completely untouched.
    let raw_scope = "no-manifest";
    CompactionsStore::new(obj.clone(), raw_scope)
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 1,
      })
      .await
      .unwrap();
    seed_sst(&obj, raw_scope, 1).await;

    let stop = Rc::new(Notify::new());
    let stop_wait = Rc::clone(&stop);
    let obj_c = obj.clone();
    let events: Rc<RefCell<Vec<Box<str>>>> = Rc::new(RefCell::new(Vec::new()));
    let events_c = Rc::clone(&events);
    let worker_handle = spawn_local(async move {
      let loop_cfg = LoopCfg {
        worker_id: Box::from("gc-loop-w"),
        poll_ms: 10,
        heartbeat_ms: 20,
        lease_timeout_ms: 200,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      let gc_cfg = GcLoopCfg {
        grace_ms: 20,
        sweep_interval_ms: 10,
        max_entries: 65_536,
        scope_quota: 4_096,
      };
      run_worker_and_gc_loop(
        obj_c,
        &loop_cfg,
        gc_cfg,
        async move {
          stop_wait.notified().await;
        },
        move |ev| {
          events_c
            .borrow_mut()
            .push(format!("{ev:?}").into_boxed_str());
        },
      )
      .await
    });

    let mut deleted_orphan = false;
    for _ in 0..80 {
      if !sst_exists(&obj, scope, 1).await {
        deleted_orphan = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      deleted_orphan,
      "run_worker_and_gc_loop must sweep unreferenced manifest SST after grace window"
    );
    assert!(sst_exists(&obj, scope, 2).await);
    assert!(sst_exists(&obj, raw_scope, 1).await);
    assert!(events.borrow().is_empty());

    stop.notify_one();
    timeout(Duration::from_secs(2), worker_handle)
      .await
      .expect("worker loop must stop promptly")
      .expect("worker join must succeed")
      .expect("run_worker_and_gc_loop must return Ok");
  }));
}

type ListReqLog = Rc<RefCell<Vec<(Box<str>, Option<ListCursor>)>>>;
type ScopeErrLog = Rc<RefCell<Vec<(Box<str>, bool)>>>;

#[derive(Clone, Default)]
struct RecordingListObj {
  inner: MemObjStore,
  list_reqs: ListReqLog,
  get_keys: Rc<RefCell<Vec<Box<str>>>>,
}

impl ObjStreamStore for RecordingListObj {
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

impl ObjStore for RecordingListObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_keys.borrow_mut().push(Box::from(key.as_str()));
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
    self
      .list_reqs
      .borrow_mut()
      .push((req.prefix.clone(), req.start_after.clone()));
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn r3l7_05_load_manifest_passes_start_after_and_skips_checkpointed_edits() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = RecordingListObj::default();
    put_manifest(
      &obj.inner,
      &Manifest {
        shard_id: 50,
        epoch: 3,
        edit_seq: 50,
        next_sst_id: 100,
        wal_flushed_seq: 500,
        low_watermark_seq: 400,
        sst_li: vec![meta(40, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    for seq in 1..=50_u64 {
      put_edit(
        &obj.inner,
        &VersionEdit {
          shard_id: 50,
          edit_seq: seq,
          epoch: 3,
          next_sst_id: 50 + seq,
          wal_flushed_seq: seq * 10,
          low_watermark_seq: seq * 8,
          add_sst_li: vec![meta(seq, 0)],
          del_sst_id_li: Vec::new(),
          add_checkpoints: Vec::new(),
          del_checkpoint_id_li: Vec::new(),
          reserved_sst_floor: 0,
          wal_replay_seq: 0,
        },
      )
      .await;
    }

    put_edit(
      &obj.inner,
      &VersionEdit {
        shard_id: 50,
        edit_seq: 51,
        epoch: 3,
        next_sst_id: 101,
        wal_flushed_seq: 510,
        low_watermark_seq: 410,
        add_sst_li: vec![meta(55, 0)],
        del_sst_id_li: vec![40],
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    let snap = load_live_sst_snapshot_from_obj(&obj, "50")
      .await
      .unwrap()
      .expect("manifest snapshot must resolve");
    assert_eq!(snap.manifest_ver, 51);
    assert_eq!(snap.next_sst_id, 101);
    assert_eq!(snap.live_sst_li, vec![SstId(55)]);

    let reqs = obj.list_reqs.borrow();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].0.as_ref(), "shard/50/manifest.edit/");
    assert_eq!(
      reqs[0].1,
      Some(ListCursor::new(
        "shard/50/manifest.edit/00000000000000000050"
      ))
    );

    let gets = obj.get_keys.borrow();
    assert_eq!(
      gets.as_slice(),
      &[
        Box::from("shard/50/manifest"),
        Box::from("shard/50/manifest.edit/00000000000000000051")
      ]
    );
  }));
}

#[test]
fn r3l7_05_sweep_reports_concrete_scope_error_and_continues_healthy_scope() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();

    // Scope 7 has a corrupt manifest plus orphan SST 1 that must stay untouched.
    CompactionsStore::new(obj.clone(), "7")
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 5,
      })
      .await
      .unwrap();
    seed_sst(&obj, "7", 1).await;
    obj
      .put(
        &ObjKey::parse("shard/7/manifest").unwrap(),
        b"BAD_MANIFEST",
        PutCond::overwrite(),
      )
      .await
      .unwrap();

    // Scope 8 is healthy with live SST 2 and orphan SST 1.
    CompactionsStore::new(obj.clone(), "8")
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 5,
      })
      .await
      .unwrap();
    seed_sst(&obj, "8", 1).await;
    seed_sst(&obj, "8", 2).await;
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 8,
        epoch: 1,
        edit_seq: 5,
        next_sst_id: 10,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![meta(2, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await;

    let mut tracker = ScopeGcTracker::default();
    let batch = sweep_discovered_scopes_round(&obj, 100_000, 0, &mut tracker)
      .await
      .unwrap()
      .batch;
    assert_eq!(batch.deleted_cnt, 1);
    assert_eq!(batch.kept_cnt, 1);
    assert_eq!(batch.failed_scope_li.len(), 1);
    assert_eq!(batch.failed_scope_li[0].0.as_ref(), "7");
    assert!(matches!(
      batch.failed_scope_li[0].1,
      CompactErr::CorruptFormat
    ));
    assert!(sst_exists(&obj, "7", 1).await);
    assert!(!sst_exists(&obj, "8", 1).await);
    assert!(sst_exists(&obj, "8", 2).await);

    // Also verify `run_worker_and_gc_loop` surfaces GcScopeFailed without aborting scope 8's GC.
    seed_sst(&obj, "8", 3).await;
    let stop = Rc::new(Notify::new());
    let stop_wait = Rc::clone(&stop);
    let obj_c = obj.clone();
    let reported_err_scope: ScopeErrLog = Rc::new(RefCell::new(Vec::new()));
    let reported_c = Rc::clone(&reported_err_scope);
    let worker_handle = spawn_local(async move {
      let loop_cfg = LoopCfg {
        worker_id: Box::from("r3l7-05-w"),
        poll_ms: 10,
        heartbeat_ms: 20,
        lease_timeout_ms: 200,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      let gc_cfg = GcLoopCfg {
        grace_ms: 10,
        sweep_interval_ms: 10,
        max_entries: 65_536,
        scope_quota: 4_096,
      };
      run_worker_and_gc_loop(
        obj_c,
        &loop_cfg,
        gc_cfg,
        async move {
          stop_wait.notified().await;
        },
        move |ev| {
          if let WorkerLoopEvent::GcScopeFailed { scope, err } = ev {
            reported_c
              .borrow_mut()
              .push((Box::from(scope), matches!(err, CompactErr::CorruptFormat)));
          }
        },
      )
      .await
    });

    let mut cleaned_scope_8 = false;
    for _ in 0..80 {
      if !sst_exists(&obj, "8", 3).await && !reported_err_scope.borrow().is_empty() {
        cleaned_scope_8 = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      cleaned_scope_8,
      "run_worker_and_gc_loop must report GcScopeFailed and keep sweeping healthy scopes"
    );
    assert!(
      reported_err_scope
        .borrow()
        .iter()
        .any(|(s, is_corrupt)| s.as_ref() == "7" && *is_corrupt)
    );
    assert!(sst_exists(&obj, "7", 1).await);

    stop.notify_one();
    timeout(Duration::from_secs(2), worker_handle)
      .await
      .expect("worker loop must stop promptly")
      .expect("worker join must succeed")
      .expect("run_worker_and_gc_loop must return Ok");
  }));
}
