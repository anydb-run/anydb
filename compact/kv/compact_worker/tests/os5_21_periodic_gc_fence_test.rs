//! OS5_21 regressions: periodic Manifest/WAL GC must fence deletes with the authoritative
//! compactor epoch captured before key selection and must match the listed object version.

#[path = "support/gc_meta.rs"]
mod gc_meta;

use core::{error::Error, slice::from_ref};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, ManifestGcTracker, SafeGc, ScopeGcTracker, WorkerLoopEvent,
  run_worker_and_gc_loop, sst_obj_key,
};
use anydb_kv_format::{
  FilterKeyDomain, Manifest, ManifestCheckpoint, SstMeta, VersionEdit, WalOp, decode_version_edit,
  encode_manifest, encode_version_edit, encode_wal_frame_ref_into, manifest_edit_key,
  shard_manifest_key, wal_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, GcWatermark, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, PutMatch, RangeSpec,
};
use anydb_spi_type::Epoch;
use gc_meta::{ensure_scope_probe, sweep_meta_round};
use hio::{Runtime, spawn_local, time::sleep};
use hio_sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct PauseOnDeleteObj {
  inner: MemObjStore,
  block_prefix: Rc<RefCell<Option<Box<str>>>>,
  blocked: Rc<Cell<bool>>,
  entered: Rc<Cell<bool>>,
  gate: Rc<Notify>,
}

impl PauseOnDeleteObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      block_prefix: Rc::new(RefCell::new(None)),
      blocked: Rc::new(Cell::new(false)),
      entered: Rc::new(Cell::new(false)),
      gate: Rc::new(Notify::new()),
    }
  }

  fn block_delete_prefix(&self, prefix: &str) {
    *self.block_prefix.borrow_mut() = Some(prefix.into());
    self.blocked.set(true);
    self.entered.set(false);
  }

  fn release(&self) {
    self.blocked.set(false);
    self.gate.notify_waiter_li();
  }
}

impl ObjStore for PauseOnDeleteObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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
    let matches = self
      .block_prefix
      .borrow()
      .as_deref()
      .is_some_and(|prefix| key.as_str().starts_with(prefix));
    if matches && self.blocked.get() {
      self.entered.set(true);
      while self.blocked.get() {
        self.gate.notified().await;
      }
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn base_manifest(
  shard_id: u64,
  epoch: u64,
  edit_seq: u64,
  ckpt_seq: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
) -> Manifest {
  Manifest {
    shard_id,
    epoch,
    edit_seq,
    next_sst_id: 100,
    wal_flushed_seq,
    low_watermark_seq,
    sst_li: Vec::new(),
    checkpoints: vec![ManifestCheckpoint {
      id: 1,
      manifest_seq: ckpt_seq,
      expire_wall_ms: u64::MAX,
      sst_id_li: Vec::new(),
    }],
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  }
}

async fn seed_manifest<O: ObjStore + Clone>(obj: &O, manifest: &Manifest) -> TestResult {
  let key = ObjKey::parse(&shard_manifest_key(manifest.shard_id))?;
  obj
    .put(&key, &encode_manifest(manifest)?, PutCond::if_absent())
    .await?;
  ensure_scope_probe(obj, &format!("shard/{}", manifest.shard_id)).await;
  Ok(())
}

fn version_edit(
  shard_id: u64,
  edit_seq: u64,
  epoch: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
) -> VersionEdit {
  VersionEdit {
    shard_id,
    edit_seq,
    epoch,
    next_sst_id: 100,
    wal_flushed_seq,
    low_watermark_seq,
    add_sst_li: Vec::new(),
    del_sst_id_li: Vec::new(),
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  }
}

async fn seed_edit<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  edit_seq: u64,
  epoch: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
) -> TestResult {
  let key = ObjKey::parse(&manifest_edit_key(shard_id, edit_seq))?;
  let edit = version_edit(
    shard_id,
    edit_seq,
    epoch,
    wal_flushed_seq,
    low_watermark_seq,
  );
  obj
    .put(&key, &encode_version_edit(&edit)?, PutCond::if_absent())
    .await?;
  Ok(())
}

fn encode_wal_seq(seq: u64, value: &[u8]) -> TestResult<Vec<u8>> {
  let op = WalOp::put(format!("k:{seq}").into_bytes(), value.to_vec());
  let mut raw = Vec::new();
  encode_wal_frame_ref_into(seq, from_ref(&op), &mut raw)?;
  Ok(raw)
}

async fn seed_wal<O: ObjStore>(obj: &O, shard_id: u64, seq: u64) -> TestResult {
  let key = ObjKey::parse(&wal_key(shard_id, seq))?;
  obj
    .put(&key, &encode_wal_seq(seq, b"v")?, PutCond::if_absent())
    .await?;
  Ok(())
}

async fn key_exists<O: ObjStore>(obj: &O, key: &ObjKey) -> TestResult<bool> {
  match obj.head(key).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(err.into()),
  }
}

async fn edit_exists<O: ObjStore>(obj: &O, shard_id: u64, seq: u64) -> TestResult<bool> {
  let key = ObjKey::parse(&manifest_edit_key(shard_id, seq))?;
  key_exists(obj, &key).await
}

async fn wal_exists<O: ObjStore>(obj: &O, shard_id: u64, seq: u64) -> TestResult<bool> {
  let key = ObjKey::parse(&wal_key(shard_id, seq))?;
  key_exists(obj, &key).await
}

async fn read_edit<O: ObjStore>(obj: &O, shard_id: u64, seq: u64) -> TestResult<VersionEdit> {
  let key = ObjKey::parse(&manifest_edit_key(shard_id, seq))?;
  let raw = obj.get(&key).await?;
  Ok(decode_version_edit(&raw.data)?)
}

async fn wait_entered(obj: &PauseOnDeleteObj) -> TestResult {
  for _ in 0..2_000 {
    if obj.entered.get() {
      return Ok(());
    }
    sleep(Duration::from_millis(1)).await;
  }
  Err("periodic GC sweep never reached the delete gate".into())
}

#[test]
fn os5_21_main_epoch_advance_and_reopen_keep_new_keys_and_min_recoverable_seq() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // Manifest edit sweep: old sweeper pauses before deleting folded edits 1 and 2.
    {
      let shard_id = 501_u64;
      let obj = PauseOnDeleteObj::new();
      seed_manifest(&obj, &base_manifest(shard_id, 1, 10, 2, 3, 3)).await?;
      for seq in 1..=4 {
        seed_edit(&obj, shard_id, seq, 1, 3, 3).await?;
      }

      obj.block_delete_prefix(&format!("shard/{shard_id}/manifest.edit/"));
      let sweep_obj = obj.clone();
      let handle = spawn_local(async move {
        let mut tracker = ManifestGcTracker::default();
        sweep_meta_round(&sweep_obj, 1_000, 0, &mut tracker).await
      });
      wait_entered(&obj).await?;

      // Main node advances epoch and reopens, persisting epoch 2 in the next recoverable edit.
      obj
        .fence_epoch(&format!("shard:{shard_id}"), Epoch(2))
        .await?;
      seed_edit(&obj, shard_id, 11, 2, 4, 4).await?;

      obj.release();
      let failures = handle.await??;
      assert!(failures.is_empty());
      assert!(!edit_exists(&obj, shard_id, 1).await?);
      assert!(!edit_exists(&obj, shard_id, 2).await?);
      assert!(edit_exists(&obj, shard_id, 3).await?);
      assert!(edit_exists(&obj, shard_id, 4).await?);
      // Checkpoint edit_seq is 10, so edit 11 is the minimum recoverable manifest edit.
      assert!(edit_exists(&obj, shard_id, 11).await?);
      let reopened = read_edit(&obj, shard_id, 11).await?;
      assert_eq!(reopened.epoch, 2);
      assert_eq!(reopened.low_watermark_seq, 4);
    }

    // WAL sweep: old sweeper pauses before deleting segments 1 and 2.
    {
      let shard_id = 502_u64;
      let obj = PauseOnDeleteObj::new();
      seed_manifest(&obj, &base_manifest(shard_id, 1, 1, 0, 3, 3)).await?;
      for seq in 1..=3 {
        seed_wal(&obj, shard_id, seq).await?;
      }

      obj.block_delete_prefix(&format!("shard/{shard_id}/wal/"));
      let sweep_obj = obj.clone();
      let handle = spawn_local(async move {
        let mut tracker = ManifestGcTracker::default();
        sweep_meta_round(&sweep_obj, 1_000, 0, &mut tracker).await
      });
      wait_entered(&obj).await?;

      // Main node advances epoch, persists edit 2 with the new watermark, and appends WAL 4.
      obj
        .fence_epoch(&format!("shard:{shard_id}"), Epoch(2))
        .await?;
      seed_edit(&obj, shard_id, 2, 2, 4, 4).await?;
      let wal4_key = ObjKey::parse(&wal_key(shard_id, 4))?;
      obj
        .put(
          &wal4_key,
          &encode_wal_seq(4, b"v4")?,
          PutCond::fence(format!("shard:{shard_id}"), Epoch(2)).with_match(PutMatch::IfAbsent),
        )
        .await?;

      obj.release();
      let failures = handle.await??;
      assert!(failures.is_empty());
      assert!(!wal_exists(&obj, shard_id, 1).await?);
      assert!(!wal_exists(&obj, shard_id, 2).await?);
      assert!(wal_exists(&obj, shard_id, 3).await?);
      // Minimum recoverable sequence after the state advance is 4; segment 4 must stay live.
      assert!(wal_exists(&obj, shard_id, 4).await?);
      assert!(edit_exists(&obj, shard_id, 2).await?);
      assert_eq!(read_edit(&obj, shard_id, 2).await?.epoch, 2);
    }
    Ok(())
  }))
}

#[test]
fn os5_21_zombie_sweep_is_rejected_with_stale_epoch_and_preserves_old_keys() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // Manifest edit sweep zombie instance.
    {
      let shard_id = 511_u64;
      let scope = format!("shard/{shard_id}");
      let obj = PauseOnDeleteObj::new();
      seed_manifest(&obj, &base_manifest(shard_id, 1, 10, 2, 3, 3)).await?;
      for seq in 1..=4 {
        seed_edit(&obj, shard_id, seq, 1, 3, 3).await?;
      }

      obj.block_delete_prefix(&format!("shard/{shard_id}/manifest.edit/"));
      let sweep_obj = obj.clone();
      let handle = spawn_local(async move {
        let mut tracker = ManifestGcTracker::default();
        sweep_meta_round(&sweep_obj, 1_000, 0, &mut tracker).await
      });
      wait_entered(&obj).await?;

      let mut compactor = CompactionsStore::new(obj.clone(), scope.as_str());
      compactor.advance_epoch(Epoch(2)).await?;
      assert_eq!(
        CompactionsStore::new(obj.clone(), scope.as_str())
          .load_latest()
          .await?
          .epoch,
        Epoch(2)
      );

      obj.release();
      let failures = handle.await??;
      assert!(
        failures
          .iter()
          .any(|(_, err)| matches!(err, CompactErr::StaleEpoch { .. }))
      );
      for seq in 1..=4 {
        assert!(edit_exists(&obj, shard_id, seq).await?);
      }
    }

    // WAL sweep zombie instance.
    {
      let shard_id = 512_u64;
      let scope = format!("shard/{shard_id}");
      let obj = PauseOnDeleteObj::new();
      seed_manifest(&obj, &base_manifest(shard_id, 1, 1, 0, 3, 3)).await?;
      for seq in 1..=3 {
        seed_wal(&obj, shard_id, seq).await?;
      }

      obj.block_delete_prefix(&format!("shard/{shard_id}/wal/"));
      let sweep_obj = obj.clone();
      let handle = spawn_local(async move {
        let mut tracker = ManifestGcTracker::default();
        sweep_meta_round(&sweep_obj, 1_000, 0, &mut tracker).await
      });
      wait_entered(&obj).await?;

      let mut compactor = CompactionsStore::new(obj.clone(), scope.as_str());
      compactor.advance_epoch(Epoch(2)).await?;

      obj.release();
      let failures = handle.await??;
      assert!(
        failures
          .iter()
          .any(|(_, err)| matches!(err, CompactErr::StaleEpoch { .. }))
      );
      for seq in 1..=3 {
        assert!(wal_exists(&obj, shard_id, seq).await?);
      }
    }
    Ok(())
  }))
}

#[test]
fn os5_21_same_epoch_sweep_reclaims_expired_edits_and_below_watermark_wal() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // Manifest edits: grace tracker delays deletion until the exact min_age boundary.
    {
      let shard_id = 521_u64;
      let scope = format!("shard/{shard_id}");
      let obj = MemObjStore::new();
      let mut compactor = CompactionsStore::new(obj.clone(), scope.as_str());
      compactor.advance_epoch(Epoch(1)).await?;
      seed_manifest(&obj, &base_manifest(shard_id, 1, 10, 2, 3, 3)).await?;
      for seq in 1..=4 {
        seed_edit(&obj, shard_id, seq, 1, 3, 3).await?;
      }

      let mut tracker = ManifestGcTracker::default();
      let failures = sweep_meta_round(&obj, 1_000, 100, &mut tracker).await?;
      assert!(failures.is_empty());
      for seq in 1..=4 {
        assert!(edit_exists(&obj, shard_id, seq).await?);
      }
      let failures = sweep_meta_round(&obj, 1_100, 100, &mut tracker).await?;
      assert!(failures.is_empty());
      assert!(!edit_exists(&obj, shard_id, 1).await?);
      assert!(!edit_exists(&obj, shard_id, 2).await?);
      assert!(edit_exists(&obj, shard_id, 3).await?);
      assert!(edit_exists(&obj, shard_id, 4).await?);
    }

    // WAL segments strictly below the effective watermark are reclaimed normally.
    {
      let shard_id = 522_u64;
      let obj = MemObjStore::new();
      seed_manifest(&obj, &base_manifest(shard_id, 1, 1, 0, 3, 3)).await?;
      for seq in 1..=3 {
        seed_wal(&obj, shard_id, seq).await?;
      }

      let mut tracker = ManifestGcTracker::default();
      let failures = sweep_meta_round(&obj, 1_000, 0, &mut tracker).await?;
      assert!(failures.is_empty());
      assert!(!wal_exists(&obj, shard_id, 1).await?);
      assert!(!wal_exists(&obj, shard_id, 2).await?);
      assert!(wal_exists(&obj, shard_id, 3).await?);
    }
    Ok(())
  }))
}

#[test]
fn os5_21_version_condition_preserves_concurrently_replaced_objects() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // Manifest edit overwritten between selection and delete must survive.
    {
      let shard_id = 531_u64;
      let obj = PauseOnDeleteObj::new();
      seed_manifest(&obj, &base_manifest(shard_id, 1, 10, 2, 3, 3)).await?;
      for seq in 1..=4 {
        seed_edit(&obj, shard_id, seq, 1, 3, 3).await?;
      }

      obj.block_delete_prefix(&format!("shard/{shard_id}/manifest.edit/"));
      let sweep_obj = obj.clone();
      let handle = spawn_local(async move {
        let mut tracker = ManifestGcTracker::default();
        sweep_meta_round(&sweep_obj, 1_000, 0, &mut tracker).await
      });
      wait_entered(&obj).await?;

      let edit2_key = ObjKey::parse(&manifest_edit_key(shard_id, 2))?;
      let replaced = encode_version_edit(&version_edit(shard_id, 2, 1, 9, 9))?;
      obj.put(&edit2_key, &replaced, PutCond::overwrite()).await?;

      obj.release();
      assert!(handle.await??.is_empty());
      assert!(!edit_exists(&obj, shard_id, 1).await?);
      assert!(edit_exists(&obj, shard_id, 2).await?);
      assert_eq!(obj.get(&edit2_key).await?.data, replaced);
      assert!(edit_exists(&obj, shard_id, 3).await?);
      assert!(edit_exists(&obj, shard_id, 4).await?);
    }

    // WAL segment overwritten between listing and delete must also survive.
    {
      let shard_id = 532_u64;
      let obj = PauseOnDeleteObj::new();
      seed_manifest(&obj, &base_manifest(shard_id, 1, 1, 0, 3, 3)).await?;
      for seq in 1..=3 {
        seed_wal(&obj, shard_id, seq).await?;
      }

      obj.block_delete_prefix(&format!("shard/{shard_id}/wal/"));
      let sweep_obj = obj.clone();
      let handle = spawn_local(async move {
        let mut tracker = ManifestGcTracker::default();
        sweep_meta_round(&sweep_obj, 1_000, 0, &mut tracker).await
      });
      wait_entered(&obj).await?;

      let wal2_key = ObjKey::parse(&wal_key(shard_id, 2))?;
      let replaced = encode_wal_seq(2, b"replaced")?;
      obj.put(&wal2_key, &replaced, PutCond::overwrite()).await?;

      obj.release();
      assert!(handle.await??.is_empty());
      assert!(!wal_exists(&obj, shard_id, 1).await?);
      assert!(wal_exists(&obj, shard_id, 2).await?);
      assert_eq!(obj.get(&wal2_key).await?.data, replaced);
      assert!(wal_exists(&obj, shard_id, 3).await?);
    }
    Ok(())
  }))
}

async fn put_manifest_overwrite<O: ObjStore>(obj: &O, manifest: &Manifest) -> TestResult {
  let key = ObjKey::parse(&shard_manifest_key(manifest.shard_id))?;
  let _ = obj
    .put(&key, &encode_manifest(manifest)?, PutCond::overwrite())
    .await?;
  Ok(())
}

#[test]
fn os5_21_sweep_scope_if_manifest_fences_gc_pending_delete_and_put() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = 541_u64;
    let scope = format!("shard/{shard_id}");
    let mut manifest = base_manifest(shard_id, 1, 1, 0, 1, 1);
    manifest.next_sst_id = 10;
    manifest.sst_li = vec![SstMeta::new(
      5,
      0,
      b"a".to_vec(),
      b"z".to_vec(),
      64,
      1,
      FilterKeyDomain::FullKey,
    )];
    put_manifest_overwrite(&obj, &manifest).await?;

    let _ = CompactionsStore::new(obj.clone(), scope.as_str())
      .load_state()
      .await?;

    let orphan1 = sst_obj_key(&scope, SstId(1))?;
    let orphan2 = sst_obj_key(&scope, SstId(2))?;
    let _ = obj.put(&orphan1, b"orphan-1", PutCond::if_absent()).await?;

    let mut tracker = ScopeGcTracker::default();
    let gc_v1 =
      SafeGc::new(CompactionsStore::new(obj.clone(), scope.as_str()).with_epoch(Epoch(1)));
    let _ = gc_v1
      .sweep_scope_if_manifest(1_000, 5_000, &mut tracker)
      .await?;

    let pending_key = ObjKey::parse(&format!("compactions/{scope}/gc_pending.acmp"))?;
    assert!(key_exists(&obj, &pending_key).await?);

    // Advance compactor fence on `compact:shard/541` to Epoch(2).
    let _ = obj
      .fence_epoch(&format!("compact:{scope}"), Epoch(2))
      .await?;

    // Case 1: orphan set grows (gc_pending Put) -> stale Epoch(1) is rejected.
    let _ = obj.put(&orphan2, b"orphan-2", PutCond::if_absent()).await?;
    let put_err = gc_v1
      .sweep_scope_if_manifest(2_000, 5_000, &mut tracker)
      .await
      .err()
      .ok_or("expected stale epoch on gc_pending overwrite")?;
    assert!(matches!(
      put_err,
      CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      }
    ));

    // Case 2: SSTs stay present on storage while protected by manifest so sync_gc_pending runs Delete.
    manifest.sst_li.push(SstMeta::new(
      1,
      0,
      b"a".to_vec(),
      b"b".to_vec(),
      64,
      1,
      FilterKeyDomain::FullKey,
    ));
    manifest.sst_li.push(SstMeta::new(
      2,
      0,
      b"c".to_vec(),
      b"d".to_vec(),
      64,
      1,
      FilterKeyDomain::FullKey,
    ));
    put_manifest_overwrite(&obj, &manifest).await?;

    let del_err = gc_v1
      .sweep_scope_if_manifest(2_500, 5_000, &mut tracker)
      .await
      .err()
      .ok_or("expected stale epoch on gc_pending delete")?;
    assert!(matches!(
      del_err,
      CompactErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      }
    ));
    assert!(
      key_exists(&obj, &pending_key).await?,
      "fenced gc_pending delete must preserve object under newer epoch"
    );

    // Retrying with the active Epoch(2) must still know about gc_pending.acmp and delete it.
    let gc_v2 =
      SafeGc::new(CompactionsStore::new(obj.clone(), scope.as_str()).with_epoch(Epoch(2)));
    let _ = gc_v2
      .sweep_scope_if_manifest(3_000, 5_000, &mut tracker)
      .await?;
    assert!(!key_exists(&obj, &pending_key).await?);
    Ok(())
  }))
}

#[test]
fn os5_21_periodic_meta_gc_syncs_epoch_for_compactions_checkpoints() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = 542_u64;
    let scope = format!("shard/{shard_id}");
    put_manifest_overwrite(&obj, &base_manifest(shard_id, 1, 1, 0, 1, 1)).await?;

    let store = CompactionsStore::new(obj.clone(), scope.as_str()).with_epoch(Epoch(2));
    let _ = obj
      .fence_epoch(&format!("compact:{scope}"), Epoch(2))
      .await?;
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 1,
        min_manifest_ver: 1,
      })
      .await?;
    let old_ckpt = store.save_versioned_checkpoint(1_000).await?;
    let new_ckpt = store.save_versioned_checkpoint(2_000).await?;

    let stop = Rc::new(Notify::new());
    let stop_c = Rc::clone(&stop);
    let err_li = Rc::new(RefCell::new(Vec::<String>::new()));
    let err_c = Rc::clone(&err_li);
    let loop_obj = obj.clone();
    let handle = spawn_local(async move {
      run_worker_and_gc_loop(
        loop_obj,
        &LoopCfg {
          worker_id: Box::from("w-os5-21"),
          poll_ms: 50,
          lease_timeout_ms: 5_000,
          heartbeat_ms: 1_000,
          max_job_cnt: 1,
          bottommost_level: 3,
          shutdown_grace_ms: 200,
          staging_dir: None,
        },
        GcLoopCfg {
          grace_ms: 1_000,
          sweep_interval_ms: 20,
          max_entries: 65_536,
          scope_quota: 4_096,
        },
        stop_c.notified(),
        move |evt| match evt {
          WorkerLoopEvent::GcScopeFailed { scope, err } => {
            err_c.borrow_mut().push(format!("{scope}: {err}"));
          }
          WorkerLoopEvent::GcBatchFailed { err } => {
            err_c.borrow_mut().push(format!("batch: {err}"));
          }
          _ => {}
        },
      )
      .await
    });

    for _ in 0..200 {
      if !key_exists(&obj, &old_ckpt).await? {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    stop.notify_one();
    handle.await??;

    assert!(
      err_li.borrow().is_empty(),
      "periodic meta gc should sync epoch without errors, got {:?}",
      err_li.borrow()
    );
    assert!(
      !key_exists(&obj, &old_ckpt).await?,
      "expired checkpoint under Epoch(2) must be pruned"
    );
    assert!(
      key_exists(&obj, &new_ckpt).await?,
      "latest checkpoint must always be retained"
    );
    Ok(())
  }))
}
