//! Bounded `ST1_12` dead-first and lowest-live-bytes segment reclamation and reuse.

use core::mem::take;

use anydb_spi_obj::{ObjErr, ObjResult, VolStore};
use hio_exec::yield_now;
use ihash::HashSet;

use crate::{
  catalog::{
    CatalogEntry, CatalogScanStats, CommitOp, CommitRecord, DeltaOp, SegLifecycleState,
    SegMetaEntry, encode_wal_frame,
  },
  catalog_sync::{CatalogState, VictimPick, VictimQuery, apply_wal_record},
  format::pack_meta_flags,
  seal::{SEAL_FOOTER_LEN, SEAL_RESERVE_BYTES, SealParams},
  seg_io::{
    AppendTailCtx, FRAME_HEADER_LEN, FrameSpan, FrameWriteLoc, FrameWriteParts, SEGMENT_HEADER_LEN,
    SegIoBufGuard, TailPageBuf, append_frame_at, map_vol_err, open_fresh_segment_with_gen,
    read_frame_into_buf, read_vol_exact, seg_base_offset, usable_seg_count, write_seal_to_segment,
  },
  seg_pin::SegPinTable,
  seg_proto::{SealFooter, SealMetaExt},
  seg_scan::{ScannedFrameKind, SegScanReq, scan_segment_frames},
  store::DiskObjStore,
};

#[inline]
const fn corrupt(expected: u64, actual: u64) -> ObjErr {
  let exp = if expected > u32::MAX as u64 {
    u32::MAX
  } else {
    expected as u32
  };
  let act = if actual > u32::MAX as u64 {
    u32::MAX
  } else {
    actual as u32
  };
  ObjErr::Corrupt {
    expected: exp,
    actual: act,
  }
}

mod budget;

pub use budget::{ReclaimBudget, ReclaimStats};

#[inline]
fn volume_full_err(msg: &str) -> ObjErr {
  ObjErr::Backend(msg.into())
}

struct ReclaimRunCtx {
  stats: ReclaimStats,
  deferred_discards: Vec<(u32, u64)>,
  wait_for_pins: bool,
}

/// Counts reusable `Free` segments plus never-allocated tail slots within `usable_segs` in O(1).
pub(crate) fn free_segment_count(
  cat: &CatalogState,
  active_seg_id: u64,
  next_seg_id: u64,
  usable_segs: u64,
) -> usize {
  let mut reused_free = cat.seg_lsm.free_count_within(usable_segs);
  if let Ok(active_u32) = u32::try_from(active_seg_id)
    && active_seg_id < usable_segs
    && cat
      .seg_lsm
      .seg_table
      .get(&active_u32)
      .is_some_and(|e| e.state == SegLifecycleState::Free)
  {
    reused_free = reused_free.saturating_sub(1);
  }
  reused_free = reused_free.saturating_sub(
    cat
      .seg_lsm
      .pending_discard_free_count(active_seg_id, usable_segs),
  );
  reused_free
    .saturating_add(usize::try_from(usable_segs.saturating_sub(next_seg_id)).unwrap_or(usize::MAX))
}

/// Discards any reclaimed segments whose old-gen reader pins have drained.
pub(crate) async fn drain_ready_discards_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  pin_table: &SegPinTable,
) -> ObjResult<usize> {
  let ready = store
    .catalog
    .borrow()
    .seg_lsm
    .ready_pending_discards(pin_table);
  if ready.is_empty() {
    return Ok(0);
  }
  let seg_bytes = store.vol_meta.borrow().seg_bytes;
  let mut discarded = 0_usize;
  for (seg_id, old_gen) in ready {
    let (is_free_newer, is_unpinned) = {
      let cat = store.catalog.borrow();
      let free_newer = cat
        .seg_lsm
        .seg_table
        .get(&seg_id)
        .is_some_and(|e| e.state == SegLifecycleState::Free && e.seg_gen > old_gen);
      (free_newer, !pin_table.has_any_pin(seg_id))
    };
    if !is_unpinned {
      continue;
    }
    if !is_free_newer {
      store
        .catalog
        .borrow_mut()
        .seg_lsm
        .remove_pending_discard(seg_id, old_gen);
      continue;
    }
    let base = seg_base_offset(u64::from(seg_id), seg_bytes)?;
    store
      .vol
      .discard(base, seg_bytes)
      .await
      .map_err(map_vol_err)?;
    store
      .catalog
      .borrow_mut()
      .seg_lsm
      .remove_pending_discard(seg_id, old_gen);
    discarded = discarded.saturating_add(1);
  }
  if discarded > 0 {
    store.vol.flush().await.map_err(map_vol_err)?;
  }
  Ok(discarded)
}

/// Selects the next unpinned segment available for fresh allocation (`Free` reuse or tail slot).
pub(crate) fn select_free_segment_locked(
  cat: &CatalogState,
  active_seg_id: u64,
  next_seg_id: u64,
  usable_segs: u64,
  pin_table: &SegPinTable,
) -> Option<(u32, u64)> {
  cat
    .seg_lsm
    .select_free_seg(active_seg_id, next_seg_id, usable_segs, pin_table)
}

async fn resolve_sealed_committed_end<V: VolStore>(
  vol: &V,
  seg_id: u32,
  seg_gen: u64,
  recorded_end: Option<(u64, u64)>,
  seg_bytes: u64,
) -> ObjResult<u64> {
  if let Some((recorded_gen, end_off)) = recorded_end {
    if recorded_gen != seg_gen {
      return Err(corrupt(seg_gen, recorded_gen));
    }
    if end_off < SEGMENT_HEADER_LEN || end_off > seg_bytes {
      return Err(corrupt(seg_bytes, end_off));
    }
    return Ok(end_off);
  }

  let seg_u64 = u64::from(seg_id);
  let base = seg_base_offset(seg_u64, seg_bytes)?;
  let footer_rel = seg_bytes
    .checked_sub(SEAL_FOOTER_LEN as u64)
    .ok_or_else(|| corrupt(SEAL_FOOTER_LEN as u64, seg_bytes))?;
  let footer_bytes = read_vol_exact(vol, base + footer_rel, SEAL_FOOTER_LEN).await?;
  let footer = SealFooter::decode(&footer_bytes).map_err(|_| corrupt(1, 0))?;
  if footer.seg_id.get() != seg_u64 {
    return Err(corrupt(seg_u64, footer.seg_id.get()));
  }
  if footer.seg_gen.get() != seg_gen {
    return Err(corrupt(seg_gen, footer.seg_gen.get()));
  }
  let (meta_start, _) = footer
    .validate_bounds(seg_bytes)
    .map_err(|_| corrupt(seg_bytes, 0))?;
  let committed_end = footer.committed_end.get();
  if committed_end < SEGMENT_HEADER_LEN || committed_end > meta_start {
    return Err(corrupt(meta_start, committed_end));
  }
  Ok(committed_end)
}

async fn collect_victim_live_items<V: VolStore>(
  store: &DiskObjStore<V>,
  victim: SegMetaEntry,
  seg_bytes: u64,
) -> ObjResult<Vec<(String, CatalogEntry)>> {
  let (recorded_end, lsm) = {
    let cat = store.catalog.borrow();
    (
      cat
        .seg_lsm
        .sealed_committed_end
        .get(&victim.seg_id)
        .copied(),
      cat.lsm.clone(),
    )
  };
  let committed_end = resolve_sealed_committed_end(
    &store.vol,
    victim.seg_id,
    victim.seg_gen,
    recorded_end,
    seg_bytes,
  )
  .await?;
  let scan = scan_segment_frames(
    &store.vol,
    SegScanReq {
      seg_id: u64::from(victim.seg_id),
      expected_gen: victim.seg_gen,
      seg_bytes,
      start_off: SEGMENT_HEADER_LEN,
      committed_end,
    },
  )
  .await?;

  let target_vol_id = u64::from(victim.seg_id).saturating_add(1);
  let mut live_items = Vec::new();
  let mut stats = CatalogScanStats::default();

  for frame in scan.frame_li {
    if frame.kind != ScannedFrameKind::Object {
      continue;
    }
    let overlay_op = store.catalog.borrow().overlay.get(&frame.obj_key).copied();
    let current = match overlay_op {
      Some(DeltaOp::Put(entry)) => Some(entry),
      Some(DeltaOp::Tombstone { .. }) => None,
      None if !lsm.is_empty() => lsm.get(frame.obj_key.as_bytes(), &mut stats).await?,
      None => None,
    };
    let Some(entry) = current else {
      continue;
    };
    if entry.vol_id != target_vol_id || entry.offset != frame.offset {
      continue;
    }
    if entry.key_len != frame.key_len
      || entry.stored_len != frame.stored_len
      || entry.codec != frame.codec
      || entry.size_byte != u64::from(frame.raw_len)
    {
      return Err(corrupt(
        u64::from(entry.stored_len),
        u64::from(frame.stored_len),
      ));
    }
    live_items.push((frame.obj_key, entry));
  }
  Ok(live_items)
}

async fn commit_reclaim_ops_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  ops: Vec<CommitOp>,
) -> ObjResult<()> {
  if ops.is_empty() {
    return Ok(());
  }
  store.repair_wal_tail_locked().await?;
  let (mut next_lsn, cur_wal_len) = {
    let state = store.catalog.borrow();
    (state.next_lsn, state.synced_wal_len)
  };

  let mut records = Vec::with_capacity(ops.len());
  let mut wal_buf = Vec::new();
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

  let new_wal_len = store
    .append_bytes_and_publish_witness_locked(cur_wal_len, wal_buf, next_lsn, false)
    .await?;

  let mut state = store.catalog.borrow_mut();
  let mut reclaimed = false;
  let mut applied_any = false;
  let mut apply_res: ObjResult<()> = Ok(());
  for rec in records {
    let is_reclaim = matches!(rec.op, CommitOp::SegReclaimed { .. });
    match apply_wal_record(&mut state, rec, None) {
      Ok(()) => {
        applied_any = true;
        reclaimed |= is_reclaim;
      }
      Err(err) => {
        apply_res = Err(err);
        break;
      }
    }
  }
  if apply_res.is_ok() {
    state.synced_wal_len = new_wal_len;
  }
  drop(state);
  if reclaimed {
    store.bump_reclaim_epoch();
  } else if applied_any {
    store.invalidate_catalog_page_cache();
  }
  apply_res
}

async fn rotate_dest_segment_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  pin_table: &SegPinTable,
  tail: &mut Option<TailPageBuf>,
  exclude_seg_id: u32,
) -> ObjResult<(u32, u64)> {
  drain_ready_discards_locked(store, pin_table).await?;
  let (old_id, old_off, seg_bytes, next_seg_id) = {
    let vm = store.vol_meta.borrow();
    (
      vm.active_seg_id,
      vm.active_seg_off,
      vm.seg_bytes,
      vm.next_seg_id,
    )
  };
  let usable_segs = usable_seg_count(store.vol.capacity_byte(), seg_bytes);
  store
    .catalog
    .borrow_mut()
    .seg_lsm
    .set_usable_segs(usable_segs);
  let old_u32 = u32::try_from(old_id).map_err(|_| ObjErr::Backend("seg_id overflow".into()))?;
  let (next_u32, next_gen) = select_free_segment_locked(
    &store.catalog.borrow(),
    old_id,
    next_seg_id,
    usable_segs,
    pin_table,
  )
  .filter(|(sid, _)| *sid != exclude_seg_id)
  .ok_or_else(|| volume_full_err("volume full: no free segment available for relocation"))?;

  let (lsn, old_gen, live_count) = {
    let cat = store.catalog.borrow();
    let cnt = u32::try_from(cat.active_seg_entries.len()).unwrap_or(u32::MAX);
    (cat.next_lsn, cat.seg_lsm.active_gen(old_u32), cnt)
  };
  let ext = SealMetaExt {
    tier_id: Some(0),
    dict_id: None,
  };
  let _ = write_seal_to_segment(
    &store.vol,
    SealParams {
      seg_id: old_id,
      seg_gen: old_gen,
      seg_bytes,
      committed_end: old_off,
      live_count,
      ext: &ext,
    },
  )
  .await?;
  let new_id = u64::from(next_u32);
  if let Err(err) =
    open_fresh_segment_with_gen(&store.vol, new_id, next_gen, seg_bytes, lsn, tail).await
  {
    // Old segment footer is already durable on disk while the new header failed to open.
    store.sync_group.handle_invalid.set(true);
    return Err(err);
  }

  let mut vm = *store.vol_meta.borrow();
  vm.active_seg_id = new_id;
  vm.active_seg_off = SEGMENT_HEADER_LEN;
  vm.next_seg_id = vm.next_seg_id.max(new_id + 1);
  vm.sb.vol_bytes.set(store.vol.capacity_byte());
  store
    .persist_superblock_with_ops(
      &mut vm,
      vec![
        CommitOp::SegSealed {
          seg_id: old_u32,
          seg_gen: old_gen,
          end_off: old_off,
        },
        CommitOp::SegOpened {
          seg_id: next_u32,
          seg_gen: next_gen,
          start_off: SEGMENT_HEADER_LEN,
        },
      ],
    )
    .await?;
  *store.vol_meta.borrow_mut() = vm;
  Ok((next_u32, next_gen))
}

async fn flush_relocate_batch_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  pending_ops: &mut Vec<CommitOp>,
  dest_off: u64,
) -> ObjResult<()> {
  if !pending_ops.is_empty() {
    store.vol.flush().await.map_err(map_vol_err)?;
    commit_reclaim_ops_locked(store, take(pending_ops)).await?;
    store.vol_meta.borrow_mut().active_seg_off = dest_off;
  }
  Ok(())
}

async fn finalize_reclaim_victim_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  pin_table: &SegPinTable,
  victim: SegMetaEntry,
  zero_copy: bool,
  ctx: &mut ReclaimRunCtx,
) -> ObjResult<()> {
  if !ctx.wait_for_pins && pin_table.pin_count(victim.seg_id, victim.seg_gen) > 0 {
    yield_now().await;
    if pin_table.pin_count(victim.seg_id, victim.seg_gen) > 0 {
      store
        .catalog
        .borrow_mut()
        .seg_lsm
        .mark_draining(victim.seg_id);
      ctx.stats.pinned_skips += 1;
      return Ok(());
    }
  }
  if let Some(entry) = store.catalog.borrow().seg_lsm.seg_table.get(&victim.seg_id)
    && entry.live_count > 0
  {
    return Err(corrupt(0, entry.live_count));
  }
  let seg_bytes = store.vol_meta.borrow().seg_bytes;
  let new_gen = victim.seg_gen.saturating_add(1);
  commit_reclaim_ops_locked(
    store,
    vec![CommitOp::SegReclaimed {
      seg_id: victim.seg_id,
      new_gen,
    }],
  )
  .await?;
  // Lock-free readers that checked `reclaim_epoch` before `SegReclaimed` was applied (or callers
  // running with `wait_for_pins`) may still hold pins on `(victim.seg_id, victim.seg_gen)`.
  // Defer physical discard and block segment reuse until pins drain outside the write lock.
  if pin_table.has_any_pin(victim.seg_id) {
    store
      .catalog
      .borrow_mut()
      .seg_lsm
      .insert_pending_discard(victim.seg_id, victim.seg_gen);
    ctx.deferred_discards.push((victim.seg_id, victim.seg_gen));
  } else {
    let base = seg_base_offset(u64::from(victim.seg_id), seg_bytes)?;
    store
      .vol
      .discard(base, seg_bytes)
      .await
      .map_err(map_vol_err)?;
    store.vol.flush().await.map_err(map_vol_err)?;
  }
  ctx.stats.segments_reclaimed += 1;
  if zero_copy {
    ctx.stats.zero_copy_reclaimed += 1;
  }
  Ok(())
}

async fn evacuate_victim_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  pin_table: &SegPinTable,
  victim: SegMetaEntry,
  budget: ReclaimBudget,
  ctx: &mut ReclaimRunCtx,
) -> ObjResult<()> {
  let seg_bytes = store.vol_meta.borrow().seg_bytes;
  let live_items = if victim.state == SegLifecycleState::Draining {
    Vec::new()
  } else {
    collect_victim_live_items(store, victim, seg_bytes).await?
  };

  if live_items.is_empty() {
    let zero_copy = victim.state != SegLifecycleState::Draining;
    return finalize_reclaim_victim_locked(store, pin_table, victim, zero_copy, ctx).await;
  }

  let mut bufs = SegIoBufGuard::take(store);
  let (mut dest_off, mut dest_u32, mut dest_gen) = {
    let vm = store.vol_meta.borrow();
    let cat = store.catalog.borrow();
    let dest_u32 =
      u32::try_from(vm.active_seg_id).map_err(|_| ObjErr::Backend("seg_id overflow".into()))?;
    (
      vm.active_seg_off,
      dest_u32,
      cat.seg_lsm.active_gen(dest_u32),
    )
  };
  let mut pending_ops = Vec::new();
  let mut completed_all = true;

  for (obj_key, entry) in live_items {
    if ctx.stats.items_relocated >= budget.max_relocate_items
      || ctx.stats.bytes_relocated >= budget.max_relocate_bytes
    {
      completed_all = false;
      break;
    }

    let (hdr, key_start, payload_start) = read_frame_into_buf(
      &store.vol,
      FrameSpan {
        seg_id: u64::from(victim.seg_id),
        seg_bytes,
        frame_off: entry.offset,
        key_len: entry.key_len,
        stored_len: entry.stored_len,
      },
      &mut bufs.read_buf,
    )
    .await?;
    let payload_end = payload_start
      .checked_add(entry.stored_len as usize)
      .ok_or(corrupt(u64::from(entry.stored_len), u64::from(u32::MAX)))?;
    let key_slice = bufs
      .read_buf
      .get(key_start..payload_start)
      .ok_or_else(|| corrupt(u64::from(entry.key_len), 0))?;
    let stored_slice = bufs
      .read_buf
      .get(payload_start..payload_end)
      .ok_or_else(|| corrupt(u64::from(entry.stored_len), 0))?;
    let needed = FRAME_HEADER_LEN
      .saturating_add(key_slice.len() as u64)
      .saturating_add(stored_slice.len() as u64);

    let reserve = SEAL_RESERVE_BYTES as u64;
    if dest_off.saturating_add(needed).saturating_add(reserve) > seg_bytes {
      flush_relocate_batch_locked(store, &mut pending_ops, dest_off).await?;
      (dest_u32, dest_gen) =
        rotate_dest_segment_locked(store, pin_table, &mut bufs.tail, victim.seg_id).await?;
      dest_off = SEGMENT_HEADER_LEN;
      if dest_off.saturating_add(needed).saturating_add(reserve) > seg_bytes {
        return Err(volume_full_err(
          "volume full: relocated object exceeds destination segment capacity",
        ));
      }
    }

    let new_end = append_frame_at(
      &store.vol,
      FrameWriteLoc {
        seg_id: u64::from(dest_u32),
        seg_bytes,
        frame_off: dest_off,
      },
      FrameWriteParts {
        hdr: &hdr,
        key_bytes: key_slice,
        stored_payload: stored_slice,
        trailer: &[],
      },
      AppendTailCtx {
        tail: &mut bufs.tail,
        write_scratch: &mut bufs.write_buf,
      },
    )
    .await?;

    pending_ops.push(CommitOp::SegRelocated {
      key: obj_key,
      old_seg_id: victim.seg_id,
      old_seg_gen: victim.seg_gen,
      old_off: entry.offset,
      new_seg_id: dest_u32,
      new_seg_gen: dest_gen,
      new_off: dest_off,
      size_byte: entry.size_byte,
      stored_len: entry.stored_len,
      obj_gen: entry.obj_gen,
      etag: entry.etag,
      checksum_val: entry.checksum.value,
      epoch: entry.epoch.0,
      meta_flags: pack_meta_flags(
        entry.checksum.alg,
        entry.codec,
        entry.stream_class,
        entry.high_entropy_hint,
      ),
    });

    dest_off = new_end;
    ctx.stats.items_relocated += 1;
    ctx.stats.bytes_relocated = ctx.stats.bytes_relocated.saturating_add(needed);
  }

  flush_relocate_batch_locked(store, &mut pending_ops, dest_off).await?;
  bufs.finish_active(u64::from(dest_u32), dest_off);

  if !completed_all {
    store
      .catalog
      .borrow_mut()
      .seg_lsm
      .mark_evacuating(victim.seg_id);
    ctx.stats.partial_evacuations += 1;
    return Ok(());
  }

  finalize_reclaim_victim_locked(store, pin_table, victim, false, ctx).await
}

/// Runs bounded `ST1_12` segment reclamation while the store write lock is held, returning any
/// pinned segments whose physical discard must be awaited after releasing the lock.
pub(crate) async fn reclaim_segments_with_deferred_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  pin_table: &SegPinTable,
  budget: ReclaimBudget,
) -> ObjResult<(ReclaimStats, Vec<(u32, u64)>)> {
  drain_ready_discards_locked(store, pin_table).await?;
  let seg_bytes = store.vol_meta.borrow().seg_bytes;
  let usable_segs = usable_seg_count(store.vol.capacity_byte(), seg_bytes);
  store
    .catalog
    .borrow_mut()
    .seg_lsm
    .set_usable_segs(usable_segs);

  let mut ctx = ReclaimRunCtx {
    stats: ReclaimStats::default(),
    deferred_discards: Vec::new(),
    wait_for_pins: budget.wait_for_pins,
  };
  let mut skipped = HashSet::default();
  for _ in 0..budget.max_victims {
    let active_seg_id = store.vol_meta.borrow().active_seg_id;
    let pick = store.catalog.borrow().seg_lsm.select_next_victim(
      VictimQuery {
        active_seg_id,
        usable_segs,
        wait_for_pins: budget.wait_for_pins,
      },
      pin_table,
      &skipped,
    );
    let (victim, only_pinned) = match pick {
      VictimPick::Ready(v) => (v, false),
      VictimPick::OnlyPinned(v) => (v, true),
      VictimPick::None => break,
    };
    skipped.insert(victim.seg_id);
    evacuate_victim_locked(store, pin_table, victim, budget, &mut ctx).await?;
    if only_pinned
      || ctx.stats.partial_evacuations > 0
      || ctx.stats.items_relocated >= budget.max_relocate_items
      || ctx.stats.bytes_relocated >= budget.max_relocate_bytes
    {
      break;
    }
    let (vm, cat) = (store.vol_meta.borrow(), store.catalog.borrow());
    if ctx.stats.segments_reclaimed > 0
      && free_segment_count(&cat, vm.active_seg_id, vm.next_seg_id, usable_segs)
        >= budget.target_free_segs
    {
      break;
    }
  }

  let (vm, cat) = (store.vol_meta.borrow(), store.catalog.borrow());
  if ctx.stats.segments_reclaimed == 0
    && ctx.stats.partial_evacuations == 0
    && free_segment_count(&cat, vm.active_seg_id, vm.next_seg_id, usable_segs) == 0
  {
    return Err(ObjErr::Backend(
      "volume full: no reclaimable or unpinned segments available".into(),
    ));
  }

  Ok((ctx.stats, ctx.deferred_discards))
}

/// Non-blocking foreground wrapper around [`reclaim_segments_with_deferred_locked`].
///
/// Any reclaimed segment still holding reader pins stays in `pending_discards` and is skipped
/// by segment allocation until pins drain and a later pass calls `drain_ready_discards_locked`.
pub(crate) async fn reclaim_segments_locked<V: VolStore>(
  store: &DiskObjStore<V>,
  pin_table: &SegPinTable,
  budget: ReclaimBudget,
) -> ObjResult<ReclaimStats> {
  let (stats, _) = reclaim_segments_with_deferred_locked(store, pin_table, budget).await?;
  Ok(stats)
}
