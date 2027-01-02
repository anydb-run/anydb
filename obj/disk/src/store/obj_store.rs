//! Read-only and mutating `ObjStore` trait surface for `DiskObjStore`.

use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, DeleteCond, DeleteMatch, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr,
  ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec, ReadPage, ReadPageReq, VolStore,
};
use anydb_spi_type::Epoch;
use hio_fs::{IoClass, IoOpKind};

use super::pin::bg_reclaim_high_water;
use crate::{
  catalog_sync::collect_active_seg_entries,
  cfg::{SyncPolicy, acquire_cached_lock_file},
  seal::SEAL_RESERVE_BYTES,
  seg_io::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, map_vol_err, read_frame_header_at, usable_seg_count,
  },
  seg_proto::BITROT_BLOCK_BYTES,
  store::{DiskObjStore, map_io},
};

/// Conservative upper bound reserved for object key bytes in a single segment frame (`u16::MAX`).
const MAX_STREAM_KEY_RESERVE: u64 = u16::MAX as u64;

/// Computes the exact maximum raw payload bytes that fit in one segment of `seg_bytes`
/// after reserving segment header, frame header, max key length, bitrot trailer, and seal footer.
#[must_use]
pub(crate) fn calc_max_stream_obj_bytes(seg_bytes: u64) -> u64 {
  let fixed_overhead = SEGMENT_HEADER_LEN
    .saturating_add(FRAME_HEADER_LEN)
    .saturating_add(MAX_STREAM_KEY_RESERVE)
    .saturating_add(SEAL_RESERVE_BYTES as u64);
  let stored_budget = seg_bytes
    .saturating_sub(fixed_overhead)
    .min(u64::from(u32::MAX));
  let blk = BITROT_BLOCK_BYTES as u64;
  if stored_budget <= blk {
    return stored_budget;
  }
  // Payloads above `BITROT_BLOCK_BYTES` always append at least 2 block CRCs (8 bytes).
  if stored_budget < blk.saturating_add(9) {
    return blk;
  }
  let blk_stride = blk.saturating_add(4);
  let full_blks = stored_budget / blk_stride;
  let rem = stored_budget % blk_stride;
  if rem <= 4 {
    full_blks.saturating_mul(blk)
  } else {
    full_blks.saturating_mul(blk).saturating_add(rem - 4)
  }
}

impl<V: VolStore> DiskObjStore<V> {
  fn should_refresh_shared_fence_cache(&self) -> bool {
    self.needs_catalog_refresh() && !self.sync_group.staged.borrow().active
  }

  async fn refresh_shared_fence_cache(&self) -> ObjResult<()> {
    let _reload = self.reload_gate.lock().await;
    self
      .lock_acquire_cnt
      .set(self.lock_acquire_cnt.get().saturating_add(1));
    let _file = acquire_cached_lock_file(&self.lock_file, map_io).await?;
    // reason: reload return flag unused; fence check reads refreshed state
    let _ = self.reload_catalog_state_only().await?;
    Ok(())
  }

  /// Verifies the on-disk frame header against the catalog entry before returning metadata.
  ///
  /// Intended for offline/background scrubbers and explicit corruption probes; normal `ObjStore::head`
  /// reads directly from the verified catalog entry with zero disk RTTs.
  pub async fn head_verified(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let (entry, _pin) = self
      .catalog_entry_pinned(key)
      .await?
      .ok_or(ObjErr::NotFound)?;
    let _permit = self
      .io_sched
      .acquire(
        IoClass::BACKGROUND,
        IoOpKind::Read,
        FRAME_HEADER_LEN as usize,
      )
      .await;
    let seg_id = entry.vol_id - 1;
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let hdr = read_frame_header_at(&self.vol, seg_id, seg_bytes, entry.offset).await?;
    let hdr_codec = hdr.codec_kind().map_err(|_| ObjErr::Corrupt {
      expected: u32::from(entry.codec.tag()),
      actual: u32::from(hdr.codec),
    })?;
    if hdr_codec != entry.codec
      || u64::from(hdr.raw_len.get()) != entry.size_byte
      || hdr.stored_len.get() != entry.stored_len
      || hdr.key_len.get() != entry.key_len
    {
      return Err(ObjErr::Corrupt {
        expected: entry.size_byte as u32,
        actual: hdr.raw_len.get(),
      });
    }
    Ok(entry.into_meta(key.clone()))
  }

  // `obj_gen` starts at 1, so `DeleteMatch::IfVersion(0)` is a read-only fence probe that can
  // never match or delete a live entry and must bypass the write queue, WAL repair, and flushes.
  async fn verify_fence_probe(&self, cond: &DeleteCond) -> ObjResult<bool> {
    let Some(fence) = cond.fence.as_ref() else {
      return Ok(false);
    };
    if self.should_refresh_shared_fence_cache() {
      Box::pin(self.refresh_shared_fence_cache()).await?;
    }
    let cur_fence = self.current_fence_locked(&fence.scope);
    if fence.epoch < cur_fence {
      return Err(ObjErr::StaleEpoch {
        expected: cur_fence,
        actual: fence.epoch,
      });
    }
    Ok(false)
  }

  /// Re-probes volume capacity after online device/LV expansion and updates superblock.
  pub async fn refresh_capacity(&self) -> ObjResult<u64> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    let new_cap = self.vol.refresh_capacity().await.map_err(map_vol_err)?;
    let mut vm = *self.vol_meta.borrow();
    Self::sync_superblock_from_disk(&self.vol, &mut vm).await?;
    if new_cap > vm.sb.vol_bytes.get() {
      vm.sb.vol_bytes.set(new_cap);
      self.persist_superblock_state(&mut vm).await?;
    }
    let usable_segs = usable_seg_count(new_cap, vm.seg_bytes);
    self
      .catalog
      .borrow_mut()
      .seg_lsm
      .set_usable_segs(usable_segs);
    self
      .bg_reclaim
      .high_water
      .set(bg_reclaim_high_water(usable_segs));
    *self.vol_meta.borrow_mut() = vm;
    Ok(new_cap)
  }

  /// Seals the currently active segment (writing `SealMetaExt` + `SealFooter`) and
  /// rotates to a fresh segment, returning the sealed segment identifier.
  pub async fn seal_active_segment(&self) -> ObjResult<u64> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    self.seal_and_rotate_locked().await
  }

  /// Explicitly cross-checks active boundary & entries against a full catalog scan offline.
  pub async fn verify_active_boundary_offline(&self) -> ObjResult<usize> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    let vm = *self.vol_meta.borrow();
    let (lsm, overlay, boundary, entries, live_cnt) = {
      let cat = self.catalog.borrow();
      let cnt = u32::try_from(vm.active_seg_id)
        .ok()
        .and_then(|id| cat.seg_lsm.seg_table.get(&id))
        .map(|m| m.live_count);
      (
        cat.lsm.clone(),
        Rc::clone(&cat.overlay),
        cat.seg_lsm.active_boundary,
        cat.active_seg_entries.clone(),
        cnt,
      )
    };
    let (collected, max_end) = collect_active_seg_entries(&lsm, &overlay, vm.active_seg_id).await?;
    if collected != entries || live_cnt.is_some_and(|c| c != collected.len() as u64) {
      return Err(ObjErr::Corrupt {
        expected: collected.len() as u32,
        actual: entries.len() as u32,
      });
    }
    if let Some(b) = boundary
      && (u64::from(b.seg_id) != vm.active_seg_id
        || max_end.is_some_and(|e| b.commit_off < e || vm.active_seg_off < e))
    {
      return Err(ObjErr::Corrupt {
        expected: vm.active_seg_id as u32,
        actual: b.seg_id,
      });
    }
    Ok(collected.len())
  }
}

impl<V: VolStore> ObjStore for DiskObjStore<V> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    let _permit = self
      .io_sched
      .acquire(IoClass::LATENCY, IoOpKind::Write, data.len())
      .await;
    let checksum = Checksum::compute(self.cfg.checksum_alg, data);
    if self.cfg.sync_policy == SyncPolicy::Buffered {
      Box::pin(self.put_inner(key, data, cond, checksum)).await
    } else {
      Box::pin(self.put_sync_group(key, data, cond, checksum)).await
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    Box::pin(async {
      let (entry, pin) = self
        .catalog_entry_pinned(key)
        .await?
        .ok_or(ObjErr::NotFound)?;
      let data = self.read_entry_slice(key, &entry, None, &pin).await?;
      Ok(ObjData {
        meta: entry.into_meta(key.clone()),
        data,
      })
    })
    .await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    Box::pin(async {
      let (entry, pin) = self
        .catalog_entry_pinned(key)
        .await?
        .ok_or(ObjErr::NotFound)?;
      let (start, end) = range.resolve(entry.size_byte)?;
      let start_usize = usize::try_from(start).map_err(|_| ObjErr::InvalidRange)?;
      let end_usize = usize::try_from(end).map_err(|_| ObjErr::InvalidRange)?;
      self
        .read_entry_slice(key, &entry, Some((start_usize, end_usize)), &pin)
        .await
    })
    .await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    Box::pin(async {
      let (entry, _pin) = self
        .catalog_entry_pinned(key)
        .await?
        .ok_or(ObjErr::NotFound)?;
      Ok(entry.into_meta(key.clone()))
    })
    .await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if cond.match_cond == DeleteMatch::IfVersion(0) {
      return self.verify_fence_probe(&cond).await;
    }
    if self.cfg.sync_policy == SyncPolicy::Buffered {
      Box::pin(self.delete_inner(key, cond)).await
    } else {
      Box::pin(self.delete_sync_group(key, cond)).await
    }
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    Box::pin(self.read_catalog_page(req)).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let (page, _) = Box::pin(self.list_page_with_stats(req)).await?;
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if self.cfg.sync_policy == SyncPolicy::Buffered {
      Box::pin(async {
        let _guard = self.acquire_write_lock_and_refresh().await?;
        self.fence_epoch_locked(scope, epoch).await
      })
      .await
    } else {
      Box::pin(self.fence_sync_group(scope, epoch)).await
    }
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    Some(calc_max_stream_obj_bytes(seg_bytes))
  }
}
