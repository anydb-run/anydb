//! Active-boundary segment lifecycle state and bounded `ST1_13` startup/reload recovery.

use core::cell::Cell;

use anydb_spi_obj::{ObjErr, ObjResult, VolStore};
use hio_sync::Mutex;
use ihash::HashMap;

use super::{
  CatalogState, apply_wal_record,
  seg_state::{corrupt, trunc_u32},
  write_superblock_and_build_sync,
};
use crate::{
  catalog::{
    ActiveSegBoundary, CatalogEntry, CatalogScanStats, CommitOp, CommitRecord, DeltaOp,
    SegLifecycleState, WalWriter, encode_wal_frame,
  },
  cfg::SyncPolicy,
  seal::{SEAL_FOOTER_LEN, SEAL_RESERVE_BYTES, SealParams},
  seg_io::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, TailPageBuf, open_fresh_segment_with_gen, read_vol_exact,
    seg_base_offset, usable_seg_count, write_seal_to_segment,
  },
  seg_proto::{SealFooter, SealMetaExt},
  seg_scan::{
    ScannedFrameBound, ScannedFrameKind, SegScanReq, scan_active_frame_bounds, scan_segment_frames,
  },
  store::VolRuntimeMeta,
};

pub(crate) struct OpenTailCtx<'a> {
  pub(crate) tail_page: &'a mut Option<TailPageBuf>,
  pub(crate) handle_invalid: Option<&'a Cell<bool>>,
}

/// WAL append side effects bundled for recovery helpers.
pub(crate) struct WalAppendCtx<'a> {
  pub(crate) wal_writer: &'a mut WalWriter,
  pub(crate) sync_policy: SyncPolicy,
  pub(crate) handle_invalid: Option<&'a Cell<bool>>,
  pub(crate) wal_tail_dirty: Option<&'a Cell<bool>>,
}

/// Reload deltas passed into [`refresh_active_segment_on_reload`].
pub(crate) struct ReloadSyncCtx<'a> {
  pub(crate) wal_writer: &'a Mutex<WalWriter>,
  pub(crate) sync_policy: SyncPolicy,
  pub(crate) reloaded: bool,
  pub(crate) need_seed: Option<u64>,
  pub(crate) max_seg: Option<u64>,
  pub(crate) max_end: Option<u64>,
  pub(crate) handle_invalid: Option<&'a Cell<bool>>,
  pub(crate) wal_tail_dirty: Option<&'a Cell<bool>>,
}

async fn verify_seal_footer_at<V: VolStore>(
  vol: &V,
  seg_id: u64,
  expected_gen: u64,
  seg_bytes: u64,
  min_committed_end: u64,
) -> ObjResult<SealFooter> {
  let base = seg_base_offset(seg_id, seg_bytes)?;
  let footer_rel = seg_bytes
    .checked_sub(SEAL_FOOTER_LEN as u64)
    .ok_or_else(|| corrupt(SEAL_FOOTER_LEN as u64, seg_bytes))?;
  let raw = read_vol_exact(vol, base + footer_rel, SEAL_FOOTER_LEN).await?;
  let footer = SealFooter::decode(&raw).map_err(|_| corrupt(1, 0))?;
  if footer.seg_id.get() != seg_id {
    return Err(corrupt(seg_id, footer.seg_id.get()));
  }
  if footer.seg_gen.get() != expected_gen {
    return Err(corrupt(expected_gen, footer.seg_gen.get()));
  }
  let (meta_start, _) = footer
    .validate_bounds(seg_bytes)
    .map_err(|_| corrupt(seg_bytes, 0))?;
  let committed_end = footer.committed_end.get();
  if committed_end < SEGMENT_HEADER_LEN || committed_end > meta_start {
    return Err(corrupt(meta_start, committed_end));
  }
  if committed_end < min_committed_end {
    return Err(corrupt(min_committed_end, committed_end));
  }
  Ok(footer)
}

async fn verify_uncheckpointed_sealed_boundaries<V: VolStore>(
  vol: &V,
  cat: &CatalogState,
  seg_bytes: u64,
) -> ObjResult<()> {
  let usable = usable_seg_count(vol.capacity_byte(), seg_bytes);
  for (&seg_id, &(seg_gen, end_off)) in &cat.seg_lsm.sealed_committed_end {
    if end_off < SEGMENT_HEADER_LEN || end_off > seg_bytes {
      return Err(corrupt(seg_bytes, end_off));
    }
    let seg_u64 = u64::from(seg_id);
    if seg_u64 < usable {
      let req = SegScanReq {
        seg_id: seg_u64,
        expected_gen: seg_gen,
        seg_bytes,
        start_off: SEGMENT_HEADER_LEN,
        committed_end: SEGMENT_HEADER_LEN,
      };
      let _ = scan_segment_frames(vol, req).await?;
      let _ = verify_seal_footer_at(vol, seg_u64, seg_gen, seg_bytes, end_off).await?;
    }
  }
  Ok(())
}

fn verify_frame_matches_entry(bound: &ScannedFrameBound, entry: &CatalogEntry) -> ObjResult<()> {
  if entry.key_len != bound.key_len
    || entry.stored_len != bound.stored_len
    || entry.size_byte != u64::from(bound.raw_len)
  {
    return Err(ObjErr::Corrupt {
      expected: entry.stored_len,
      actual: bound.stored_len,
    });
  }
  Ok(())
}

async fn reconcile_active_frames(
  cat: &mut CatalogState,
  active_seg_id: u64,
  boundary: ActiveSegBoundary,
  bound_li: &[ScannedFrameBound],
) -> ObjResult<()> {
  if let Some(seg_meta) = cat.seg_lsm.seg_table.get(&boundary.seg_id)
    && (seg_meta.seg_gen != boundary.seg_gen || seg_meta.state != SegLifecycleState::Active)
  {
    return Err(corrupt(boundary.seg_gen, seg_meta.seg_gen));
  }
  let target_vol_id = active_seg_id + 1;
  cat.active_seg_id = Some(active_seg_id);
  cat.active_seg_entries.clear();
  let mut stats = CatalogScanStats::default();
  let mut bound_by_off: HashMap<u64, &ScannedFrameBound> = HashMap::default();
  for bound in bound_li {
    bound_by_off.insert(bound.offset, bound);
  }

  for bound in bound_li {
    if bound.kind != ScannedFrameKind::Object {
      continue;
    }
    let Some(obj_key) = bound.obj_key.as_deref() else {
      continue;
    };
    match cat.overlay.get(obj_key) {
      Some(DeltaOp::Put(entry)) => {
        if entry.vol_id == target_vol_id && entry.offset == bound.offset {
          verify_frame_matches_entry(bound, entry)?;
          cat
            .active_seg_entries
            .insert(obj_key.to_owned(), bound.offset);
        }
      }
      Some(DeltaOp::Tombstone { .. }) => {}
      None if !cat.lsm.is_empty() => {
        if let Some(entry) = cat.lsm.get(obj_key.as_bytes(), &mut stats).await?
          && entry.vol_id == target_vol_id
          && entry.offset == bound.offset
        {
          verify_frame_matches_entry(bound, &entry)?;
          cat
            .active_seg_entries
            .insert(obj_key.to_owned(), bound.offset);
        }
      }
      None => {}
    }
  }

  for (key, op) in cat.overlay.iter() {
    let DeltaOp::Put(entry) = op else {
      continue;
    };
    if entry.vol_id != target_vol_id {
      continue;
    }
    let entry_end = entry
      .offset
      .saturating_add(FRAME_HEADER_LEN)
      .saturating_add(u64::from(entry.key_len))
      .saturating_add(u64::from(entry.stored_len));
    if entry_end > boundary.commit_off {
      return Err(ObjErr::Corrupt {
        expected: trunc_u32(entry_end),
        actual: trunc_u32(boundary.commit_off),
      });
    }
    if entry.offset >= boundary.start_off {
      let Some(bound) = bound_by_off.get(&entry.offset) else {
        return Err(ObjErr::Corrupt {
          expected: trunc_u32(entry.offset),
          actual: 0,
        });
      };
      if bound.kind != ScannedFrameKind::Object {
        return Err(ObjErr::Corrupt {
          expected: trunc_u32(entry.offset),
          actual: u32::from(ScannedFrameKind::Tombstone as u8),
        });
      }
      verify_frame_matches_entry(bound, entry)?;
    }
    cat.active_seg_entries.insert(key.clone(), entry.offset);
  }
  Ok(())
}

async fn recover_with_boundary<V: VolStore>(
  vol: &V,
  cat: &mut CatalogState,
  vm: &mut VolRuntimeMeta,
  boundary: ActiveSegBoundary,
) -> ObjResult<()> {
  if boundary.start_off < SEGMENT_HEADER_LEN
    || boundary.commit_off < boundary.start_off
    || boundary.commit_off > vm.seg_bytes
  {
    return Err(ObjErr::Corrupt {
      expected: trunc_u32(vm.seg_bytes),
      actual: trunc_u32(boundary.commit_off),
    });
  }
  let (_, bound_li, end_off) = scan_active_frame_bounds(
    vol,
    SegScanReq {
      seg_id: vm.active_seg_id,
      expected_gen: boundary.seg_gen,
      seg_bytes: vm.seg_bytes,
      start_off: boundary.start_off,
      committed_end: boundary.commit_off,
    },
  )
  .await?;
  reconcile_active_frames(cat, vm.active_seg_id, boundary, &bound_li).await?;
  vm.active_seg_off = end_off;
  Ok(())
}

struct CatWalDirtyGuard<'a> {
  flag: Option<&'a Cell<bool>>,
  armed: Cell<bool>,
}

impl Drop for CatWalDirtyGuard<'_> {
  fn drop(&mut self) {
    if self.armed.get()
      && let Some(flag) = self.flag
    {
      flag.set(true);
    }
  }
}

async fn rollback_cat_wal(
  wal: &mut WalAppendCtx<'_>,
  cat: &mut CatalogState,
  rollback_meta: [u64; 6],
  cur_wal_len: u64,
  err: ObjErr,
) -> ObjErr {
  // Roll back through the shared reconcile protocol; a rollback failure is reported.
  let rollback_res = wal
    .wal_writer
    .reconcile_witness_then_truncate(rollback_meta, cur_wal_len, wal.sync_policy)
    .await;
  wal.wal_writer.reset();
  match rollback_res {
    Ok(Some(seq)) => {
      if seq > cat.witness_seq {
        cat.witness_seq = seq;
      }
      err
    }
    Ok(None) => err,
    Err(rollback_err) => {
      if let Some(flag) = wal.handle_invalid {
        flag.set(true);
      }
      ObjErr::Backend(format!("wal rollback failed after {err}: {rollback_err}").into())
    }
  }
}

async fn append_wal_ops_cat(
  wal: &mut WalAppendCtx<'_>,
  cat: &mut CatalogState,
  ops: Vec<CommitOp>,
  force_witness: bool,
) -> ObjResult<()> {
  if ops.is_empty() {
    return Ok(());
  }
  let mut records = Vec::with_capacity(ops.len());
  let mut wal_buf = Vec::new();
  let mut next_lsn = cat.next_lsn;
  for op in ops {
    next_lsn = next_lsn.saturating_add(1);
    let rec = CommitRecord {
      lsn: next_lsn,
      fence: None,
      op,
    };
    wal_buf.extend_from_slice(&encode_wal_frame(&rec)?);
    records.push(rec);
  }
  let wal_tail_dirty = wal.wal_tail_dirty;
  let cur_wal_len = cat.synced_wal_len;
  let publish_witness =
    force_witness || wal.sync_policy != SyncPolicy::Buffered || cat.witness_seq > 0;
  let dirty_guard = if publish_witness {
    if let Some(flag) = wal_tail_dirty {
      flag.set(true);
    }
    Some(CatWalDirtyGuard {
      flag: wal_tail_dirty,
      armed: Cell::new(true),
    })
  } else {
    None
  };
  let seq = cat.witness_seq.saturating_add(1);
  let rollback_meta = [
    seq,
    cat.next_lsn,
    cat.lsm.checkpoint_lsn(),
    cat.lsm.manifest_gen(),
    cat.wal_gen,
    cur_wal_len,
  ];
  let new_wal_len = match wal
    .wal_writer
    .append_bytes_and_sync(cur_wal_len, wal_buf, wal.sync_policy)
    .await
  {
    Ok(len) => len,
    Err(err) if publish_witness => {
      return Err(rollback_cat_wal(wal, cat, rollback_meta, cur_wal_len, err).await);
    }
    Err(err) => return Err(err),
  };
  if publish_witness {
    if let Err(err) = wal
      .wal_writer
      .publish_witness(
        [
          seq,
          next_lsn,
          cat.lsm.checkpoint_lsn(),
          cat.lsm.manifest_gen(),
          cat.wal_gen,
          new_wal_len,
        ],
        wal.sync_policy,
      )
      .await
    {
      return Err(rollback_cat_wal(wal, cat, rollback_meta, cur_wal_len, err).await);
    }
    if seq > cat.witness_seq {
      cat.witness_seq = seq;
    }
  }
  if let Some(guard) = &dirty_guard {
    guard.armed.set(false);
    if let Some(flag) = guard.flag {
      flag.set(false);
    }
  }
  for rec in records {
    apply_wal_record(cat, rec, None)?;
  }
  cat.synced_wal_len = new_wal_len;
  Ok(())
}

async fn recover_interrupted_rotation<V: VolStore>(
  vol: &V,
  wal: &mut WalAppendCtx<'_>,
  cat: &mut CatalogState,
  vm: &mut VolRuntimeMeta,
  old_boundary: ActiveSegBoundary,
) -> ObjResult<()> {
  let active_id_u32 = u32::try_from(vm.active_seg_id).map_err(|_| ObjErr::Corrupt {
    expected: u32::MAX,
    actual: 0,
  })?;
  let footer = verify_seal_footer_at(
    vol,
    u64::from(old_boundary.seg_id),
    old_boundary.seg_gen,
    vm.seg_bytes,
    SEGMENT_HEADER_LEN,
  )
  .await?;
  if footer.committed_end.get() < old_boundary.commit_off {
    let max_committed = vm
      .seg_bytes
      .checked_sub(SEAL_RESERVE_BYTES as u64)
      .ok_or_else(|| corrupt(SEAL_RESERVE_BYTES as u64, vm.seg_bytes))?;
    if old_boundary.commit_off < SEGMENT_HEADER_LEN || old_boundary.commit_off > max_committed {
      return Err(corrupt(max_committed, old_boundary.commit_off));
    }
    let live_count = cat
      .seg_lsm
      .seg_table
      .get(&old_boundary.seg_id)
      .map_or(0, |e| u32::try_from(e.live_count).unwrap_or(u32::MAX));
    let ext = SealMetaExt {
      tier_id: Some(0),
      dict_id: None,
    };
    // Repair a stale footer whose committed_end lags the durable WAL boundary.
    let _ = write_seal_to_segment(
      vol,
      SealParams {
        seg_id: u64::from(old_boundary.seg_id),
        seg_gen: old_boundary.seg_gen,
        seg_bytes: vm.seg_bytes,
        committed_end: old_boundary.commit_off,
        live_count,
        ext: &ext,
      },
    )
    .await?;
  }
  let new_gen = cat.seg_lsm.seg_gen(active_id_u32);
  let _ = scan_segment_frames(
    vol,
    SegScanReq {
      seg_id: vm.active_seg_id,
      expected_gen: new_gen,
      seg_bytes: vm.seg_bytes,
      start_off: SEGMENT_HEADER_LEN,
      committed_end: SEGMENT_HEADER_LEN,
    },
  )
  .await?;
  append_wal_ops_cat(
    wal,
    cat,
    vec![
      CommitOp::SegSealed {
        seg_id: old_boundary.seg_id,
        seg_gen: old_boundary.seg_gen,
        end_off: old_boundary.commit_off,
      },
      CommitOp::SegOpened {
        seg_id: active_id_u32,
        seg_gen: new_gen,
        start_off: SEGMENT_HEADER_LEN,
      },
    ],
    false,
  )
  .await?;
  vm.active_seg_off = SEGMENT_HEADER_LEN;
  Ok(())
}

async fn persist_superblock_with_ops_cat<V: VolStore>(
  vol: &V,
  wal: &mut WalAppendCtx<'_>,
  cat: &mut CatalogState,
  vm: &mut VolRuntimeMeta,
  extra_ops: Vec<CommitOp>,
) -> ObjResult<()> {
  let sb_rec =
    write_superblock_and_build_sync(vol, vm, cat.next_lsn, cat.next_lsn.saturating_add(1)).await?;
  let mut ops = Vec::with_capacity(1 + extra_ops.len());
  ops.push(sb_rec.op);
  ops.extend(extra_ops);
  append_wal_ops_cat(wal, cat, ops, true).await
}

async fn open_next_segment_on_mount<V: VolStore>(
  vol: &V,
  wal: &mut WalAppendCtx<'_>,
  cat: &mut CatalogState,
  vm: &mut VolRuntimeMeta,
  tail_page: &mut Option<TailPageBuf>,
) -> ObjResult<()> {
  let initial_mount = vm.active_seg_id == u64::MAX;
  let new_id = vm.next_seg_id;
  let new_u32 = u32::try_from(new_id).map_err(|_| ObjErr::Backend("seg_id overflow".into()))?;
  let new_gen = cat.seg_lsm.seg_gen(new_u32);
  open_fresh_segment_with_gen(vol, new_id, new_gen, vm.seg_bytes, cat.next_lsn, tail_page).await?;
  vm.active_seg_id = new_id;
  vm.active_seg_off = SEGMENT_HEADER_LEN;
  vm.next_seg_id = new_id + 1;
  let opened = CommitOp::SegOpened {
    seg_id: new_u32,
    seg_gen: new_gen,
    start_off: SEGMENT_HEADER_LEN,
  };
  if initial_mount {
    // A fresh mount writes the superblock quorum without a `SuperblockSync` WAL frame.
    let _ = write_superblock_and_build_sync(vol, vm, cat.next_lsn, cat.next_lsn.saturating_add(1))
      .await?;
    cat.max_sb_seq = cat.max_sb_seq.max(vm.sb.seq.get());
    return append_wal_ops_cat(wal, cat, vec![opened], true).await;
  }
  persist_superblock_with_ops_cat(vol, wal, cat, vm, vec![opened]).await
}

/// Recovers active segment boundaries on volume mount without scanning historical sealed segments.
pub(crate) async fn recover_active_segment_on_open<V: VolStore>(
  vol: &V,
  wal_writer: &mut WalWriter,
  sync_policy: SyncPolicy,
  cat: &mut CatalogState,
  vm: &mut VolRuntimeMeta,
  ctx: OpenTailCtx<'_>,
) -> ObjResult<()> {
  let mut wal = WalAppendCtx {
    wal_writer,
    sync_policy,
    handle_invalid: ctx.handle_invalid,
    wal_tail_dirty: None,
  };
  if vm.active_seg_id == u64::MAX {
    return open_next_segment_on_mount(vol, &mut wal, cat, vm, ctx.tail_page).await;
  }

  verify_uncheckpointed_sealed_boundaries(vol, cat, vm.seg_bytes).await?;
  let active_u32 = u32::try_from(vm.active_seg_id).map_err(|_| corrupt(u64::from(u32::MAX), 0))?;

  if let Some(boundary) = cat.seg_lsm.active_boundary {
    if u64::from(boundary.seg_id) == vm.active_seg_id {
      return recover_with_boundary(vol, cat, vm, boundary).await;
    }
    return recover_interrupted_rotation(vol, &mut wal, cat, vm, boundary).await;
  }

  if let Some(entry) = cat
    .seg_lsm
    .seg_table
    .get(&active_u32)
    .filter(|e| e.state == SegLifecycleState::Sealed)
  {
    let _ = verify_seal_footer_at(
      vol,
      vm.active_seg_id,
      entry.seg_gen,
      vm.seg_bytes,
      SEGMENT_HEADER_LEN,
    )
    .await?;
    return open_next_segment_on_mount(vol, &mut wal, cat, vm, ctx.tail_page).await;
  }
  Err(corrupt(1, 0))
}

/// Refreshes active segment tracking during shared-handle reload without full-catalog enumeration.
pub(crate) async fn refresh_active_segment_on_reload<V: VolStore>(
  vol: &V,
  cat: &mut CatalogState,
  vm: &mut VolRuntimeMeta,
  ctx: ReloadSyncCtx<'_>,
) -> ObjResult<()> {
  if let (Some(seg), Some(frame_end)) = (ctx.max_seg, ctx.max_end)
    && seg == vm.active_seg_id
  {
    vm.active_seg_off = vm.active_seg_off.max(frame_end);
  }
  let need_rebuild = ctx.reloaded || ctx.need_seed != Some(vm.active_seg_id);
  if !need_rebuild {
    if let Some(boundary) = cat.seg_lsm.active_boundary
      && u64::from(boundary.seg_id) == vm.active_seg_id
    {
      vm.active_seg_off = vm.active_seg_off.max(boundary.commit_off);
    }
    return Ok(());
  }

  if let Some(boundary) = cat.seg_lsm.active_boundary {
    if u64::from(boundary.seg_id) == vm.active_seg_id {
      return recover_with_boundary(vol, cat, vm, boundary).await;
    }
    let mut writer = ctx.wal_writer.lock().await;
    let mut wal = WalAppendCtx {
      wal_writer: &mut writer,
      sync_policy: ctx.sync_policy,
      handle_invalid: ctx.handle_invalid,
      wal_tail_dirty: ctx.wal_tail_dirty,
    };
    return recover_interrupted_rotation(vol, &mut wal, cat, vm, boundary).await;
  }

  Err(ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })
}
