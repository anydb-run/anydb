//! Regressions for OS5_24: concurrent checkpoint/edit-prune convergence, real gap rejection,
//! and end-to-end 4-way periodic GC (SST + Manifest + WAL + Compactions) in `run_worker_and_gc_loop`.

#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::{
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, load_live_sst_snapshot_from_obj, run_worker_and_gc_loop, sst_obj_key,
};
use anydb_kv_format::{
  MAX_MANIFEST_LOAD_ATTEMPTS, Manifest, ManifestCheckpoint, SstMeta, VersionEdit, WalOp, WalRecord,
  encode_manifest, encode_version_edit, encode_wal_frame, manifest_edit_key, shard_manifest_key,
  wal_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, GcWatermark, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
};
use hio_sync::Notify;
use sst_encode::{SstEntry, encode_sst};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type ListHook = Rc<RefCell<Option<Box<dyn FnMut() -> ObjResult<()>>>>>;

fn poll_ready<T>(fut: impl Future<Output = ObjResult<T>>) -> ObjResult<T> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(res) => res,
    Poll::Pending => Err(ObjErr::Backend("unexpected pending MemObjStore op".into())),
  }
}

#[derive(Clone, Default)]
struct RaceObj {
  inner: MemObjStore,
  manifest_get_cnt: Rc<Cell<usize>>,
  edit_list_calls: Rc<Cell<usize>>,
  on_edit_list_once: ListHook,
}

impl ObjStreamStore for RaceObj {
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

impl ObjStore for RaceObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().ends_with("/manifest") {
      self
        .manifest_get_cnt
        .set(self.manifest_get_cnt.get().saturating_add(1));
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
    if req.prefix.as_ref().ends_with("/manifest.edit/") {
      let n = self.edit_list_calls.get().saturating_add(1);
      self.edit_list_calls.set(n);
      if n == 1
        && let Some(mut hook) = self.on_edit_list_once.borrow_mut().take()
      {
        hook()?;
      }
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn now_wall_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(1_000_000, |d| {
      u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
    })
}

async fn key_exists<O: ObjStore>(obj: &O, key: &ObjKey) -> TestResult<bool> {
  match obj.head(key).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(Box::new(err)),
  }
}

async fn seed_sst<O: ObjStore>(obj: &O, scope: &str, id: u64) -> TestResult {
  let bytes = encode_sst(&[SstEntry {
    key: b"k".to_vec(),
    seq: id,
    value: Some(b"val".to_vec()),
  }])?;
  let key = sst_obj_key(scope, SstId(id))?;
  obj.put(&key, &bytes, PutCond::overwrite()).await?;
  Ok(())
}

#[test]
fn os5_24_concurrent_checkpoint_prune_converges_without_corrupt_format() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let shard_id = 41_u64;
    let scope = "shard/41";
    let obj = RaceObj::default();

    let ckpt64 = Manifest {
      shard_id,
      epoch: 1,
      edit_seq: 64,
      next_sst_id: 65,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![SstMeta::new(64, 0, b"a".to_vec(), b"m".to_vec(), 64, 1)],
      checkpoints: Vec::new(),
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(shard_id))?,
        &encode_manifest(&ckpt64)?,
        PutCond::overwrite(),
      )
      .await?;
    let e65 = VersionEdit {
      shard_id,
      edit_seq: 65,
      epoch: 1,
      next_sst_id: 66,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: vec![SstMeta::new(65, 0, b"n".to_vec(), b"z".to_vec(), 64, 1)],
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
    };
    obj
      .put(
        &ObjKey::parse(&manifest_edit_key(shard_id, 65))?,
        &encode_version_edit(&e65)?,
        PutCond::overwrite(),
      )
      .await?;

    let inner_c = obj.inner.clone();
    *obj.on_edit_list_once.borrow_mut() = Some(Box::new(move || {
      let ckpt128 = Manifest {
        shard_id,
        epoch: 1,
        edit_seq: 128,
        next_sst_id: 129,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![SstMeta::new(128, 0, b"a".to_vec(), b"m".to_vec(), 64, 1)],
        checkpoints: Vec::new(),
      };
      let e129 = VersionEdit {
        shard_id,
        edit_seq: 129,
        epoch: 1,
        next_sst_id: 130,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: vec![SstMeta::new(129, 0, b"n".to_vec(), b"z".to_vec(), 64, 1)],
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
      };
      let ckpt_bytes = encode_manifest(&ckpt128).map_err(|_| ObjErr::InvalidKey)?;
      let edit_bytes = encode_version_edit(&e129).map_err(|_| ObjErr::InvalidKey)?;
      let mk = ObjKey::parse(&shard_manifest_key(shard_id))?;
      let ek65 = ObjKey::parse(&manifest_edit_key(shard_id, 65))?;
      let ek129 = ObjKey::parse(&manifest_edit_key(shard_id, 129))?;
      poll_ready(inner_c.put(&mk, &ckpt_bytes, PutCond::overwrite()))?;
      let _ = poll_ready(inner_c.delete(&ek65, DeleteCond::any()))?;
      poll_ready(inner_c.put(&ek129, &edit_bytes, PutCond::overwrite()))?;
      Ok(())
    }));

    let snap = load_live_sst_snapshot_from_obj(&obj, scope)
      .await?
      .ok_or("expected manifest snapshot")?;
    assert_eq!(snap.manifest_ver, 129);
    assert_eq!(snap.live_sst_li, vec![SstId(128), SstId(129)]);
    assert_eq!(obj.manifest_get_cnt.get(), 2);
    Ok(())
  })
}

#[test]
fn os5_24_real_uncheckpointed_edit_gap_fails_closed_after_bounded_retries() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let shard_id = 42_u64;
    let scope = "shard/42";
    let obj = RaceObj::default();

    let ckpt64 = Manifest {
      shard_id,
      epoch: 1,
      edit_seq: 64,
      next_sst_id: 65,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![SstMeta::new(64, 0, b"a".to_vec(), b"m".to_vec(), 64, 1)],
      checkpoints: Vec::new(),
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(shard_id))?,
        &encode_manifest(&ckpt64)?,
        PutCond::overwrite(),
      )
      .await?;
    let e66 = VersionEdit {
      shard_id,
      edit_seq: 66,
      epoch: 1,
      next_sst_id: 67,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: vec![SstMeta::new(66, 0, b"n".to_vec(), b"z".to_vec(), 64, 1)],
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
    };
    obj
      .put(
        &ObjKey::parse(&manifest_edit_key(shard_id, 66))?,
        &encode_version_edit(&e66)?,
        PutCond::overwrite(),
      )
      .await?;

    let err = load_live_sst_snapshot_from_obj(&obj, scope).await.err();
    assert!(matches!(err, Some(CompactErr::CorruptFormat)));
    assert_eq!(obj.manifest_get_cnt.get(), MAX_MANIFEST_LOAD_ATTEMPTS);
    Ok(())
  })
}

#[test]
fn os5_24_periodic_gc_loop_reclaims_sst_manifest_wal_and_compactions() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let shard_id = 44_u64;
    let scope = "shard/44";
    let obj = MemObjStore::new();
    let now_ms = now_wall_ms();

    let mut store = CompactionsStore::new(obj.clone(), scope).with_epoch(Epoch(1));
    store.sync_epoch().await?;
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 0,
      })
      .await?;
    // Seed 2 historical versioned compactions checkpoints so sweep_compactions_gc prunes the older one.
    let old_hist = store
      .save_versioned_checkpoint(now_ms.saturating_sub(10_000))
      .await?;
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 40,
      })
      .await?;
    let new_hist = store
      .save_versioned_checkpoint(now_ms.saturating_sub(5_000))
      .await?;

    // Seed 10 checkpointed rounds (edits 1..=40), pinning manifest_seq=30 with an active checkpoint
    // so periodic manifest_gc reclaims 1..=30 while preserving 31..=40.
    for seq in 1..=40_u64 {
      let edit = VersionEdit {
        shard_id,
        edit_seq: seq,
        epoch: 1,
        next_sst_id: 101,
        wal_flushed_seq: 6,
        low_watermark_seq: 6,
        add_sst_li: Vec::new(),
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
      };
      obj
        .put(
          &ObjKey::parse(&manifest_edit_key(shard_id, seq))?,
          &encode_version_edit(&edit)?,
          PutCond::overwrite(),
        )
        .await?;
      if seq % 4 == 0 {
        let ckpt = Manifest {
          shard_id,
          epoch: 1,
          edit_seq: seq,
          next_sst_id: 101,
          wal_flushed_seq: 6,
          low_watermark_seq: 6,
          sst_li: vec![SstMeta::new(100, 1, b"a".to_vec(), b"z".to_vec(), 64, 1)],
          checkpoints: vec![ManifestCheckpoint {
            id: 1,
            manifest_seq: 30,
            expire_wall_ms: now_ms.saturating_add(60_000),
            sst_id_li: vec![100],
          }],
        };
        obj
          .put(
            &ObjKey::parse(&shard_manifest_key(shard_id))?,
            &encode_manifest(&ckpt)?,
            PutCond::overwrite(),
          )
          .await?;
      }
    }

    // Seed orphan SST 1, live SST 100, expired WAL 1..=5 (< low_watermark_seq=6), and retained WAL 6.
    seed_sst(&obj, scope, 1).await?;
    seed_sst(&obj, scope, 100).await?;
    for wseq in 1..=6_u64 {
      let rec = WalRecord::new(
        wseq,
        vec![WalOp::put(
          format!("wk:{wseq}").into_bytes(),
          b"val".to_vec(),
        )],
      )?;
      obj
        .put(
          &ObjKey::parse(&wal_key(shard_id, wseq))?,
          &encode_wal_frame(&rec)?,
          PutCond::overwrite(),
        )
        .await?;
    }

    let stop = Rc::new(Notify::new());
    let stop_wait = Rc::clone(&stop);
    let obj_c = obj.clone();
    let events: Rc<RefCell<Vec<Box<str>>>> = Rc::new(RefCell::new(Vec::new()));
    let events_c = Rc::clone(&events);
    let worker_handle = spawn_local(async move {
      let loop_cfg = LoopCfg {
        worker_id: Box::from("os5-24-w"),
        poll_ms: 10,
        heartbeat_ms: 20,
        lease_timeout_ms: 200,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      let gc_cfg = GcLoopCfg {
        grace_ms: 20,
        sweep_interval_ms: 10,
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

    let orphan_sst = sst_obj_key(scope, SstId(1))?;
    let live_sst = sst_obj_key(scope, SstId(100))?;
    let old_edit = ObjKey::parse(&manifest_edit_key(shard_id, 1))?;
    let pinned_edit = ObjKey::parse(&manifest_edit_key(shard_id, 35))?;
    let expired_wal = ObjKey::parse(&wal_key(shard_id, 1))?;
    let retained_wal = ObjKey::parse(&wal_key(shard_id, 6))?;

    let mut all_four_reclaimed = false;
    for _ in 0..80 {
      let sst_gone = !key_exists(&obj, &orphan_sst).await?;
      let edit_gone = !key_exists(&obj, &old_edit).await?;
      let wal_gone = !key_exists(&obj, &expired_wal).await?;
      let hist_gone = !key_exists(&obj, &old_hist).await?;
      if sst_gone && edit_gone && wal_gone && hist_gone {
        all_four_reclaimed = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      all_four_reclaimed,
      "run_worker_and_gc_loop must periodically reclaim SST, manifest edits, WAL, and compactions history"
    );
    assert!(key_exists(&obj, &live_sst).await?);
    assert!(key_exists(&obj, &pinned_edit).await?);
    assert!(key_exists(&obj, &retained_wal).await?);
    assert!(key_exists(&obj, &new_hist).await?);
    assert!(events.borrow().is_empty());

    stop.notify_one();
    let joined = timeout(Duration::from_secs(2), worker_handle).await?;
    let loop_res = joined?;
    loop_res?;
    Ok(())
  })
}
