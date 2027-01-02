//! Separated per-region tail index (`region_XXXX.acix`, `ACIX` v1) enabling O(1)-read
//! fast startup recovery and sequential victim inspection without scanning payload data.

use std::{
  path::{Path, PathBuf},
  rc::Rc,
};

use hio_fs::{OpenOpt, sync_dir};
use hio_trait::{ErrorKind, FsExtDriver, PathView};
use zerocopy::{
  FromBytes, IntoBytes,
  little_endian::{U16, U32, U64},
};

use super::{
  DiskCacheErr, DiskCacheResult, RegionCache,
  index::{KeyHash, Slot},
  io::{tail_index_path, unlink_if_exists},
  map_io,
};
use crate::format::{
  ENTRY_HDR_LEN, TAIL_INDEX_HDR_LEN, TAIL_INDEX_MAGIC, TAIL_INDEX_REC_LEN, TAIL_INDEX_VER,
  TailIndexHdr, TailIndexRec, crc32,
};

#[inline]
fn tail_index_tmp_path(root: &Path, id: usize) -> PathBuf {
  root.join(format!("region_{id:04}.acix.tmp"))
}

pub(super) struct DecodedTailIndex {
  pub(super) write_off: u64,
  pub(super) last_batch_crc: u32,
  pub(super) records: Vec<(KeyHash, Slot)>,
}

pub(super) fn encode_tail_index_bytes(
  region_id: u32,
  epoch: u64,
  write_off: u64,
  last_batch_crc: u32,
  records: &[TailIndexRec],
) -> DiskCacheResult<Vec<u8>> {
  let rid = u16::try_from(region_id).map_err(|_| DiskCacheErr::InvalidCfg)?;
  let entry_cnt = u32::try_from(records.len()).map_err(|_| DiskCacheErr::EntryTooLarge)?;
  let body_len = records
    .len()
    .checked_mul(TAIL_INDEX_REC_LEN)
    .ok_or(DiskCacheErr::EntryTooLarge)?;
  let total_len = TAIL_INDEX_HDR_LEN
    .checked_add(body_len)
    .ok_or(DiskCacheErr::EntryTooLarge)?;

  let mut out = vec![0_u8; total_len];
  for (idx, rec) in records.iter().enumerate() {
    let start = TAIL_INDEX_HDR_LEN + idx * TAIL_INDEX_REC_LEN;
    out[start..start + TAIL_INDEX_REC_LEN].copy_from_slice(rec.as_bytes());
  }
  let entries_crc = crc32(&out[TAIL_INDEX_HDR_LEN..]);
  let mut hdr = TailIndexHdr {
    magic: TAIL_INDEX_MAGIC,
    ver: U16::new(TAIL_INDEX_VER),
    flags: U16::new(0),
    incompat_flags: U16::new(0),
    region_id: U16::new(rid),
    entry_cnt: U32::new(entry_cnt),
    epoch: U64::new(epoch),
    write_off: U64::new(write_off),
    last_batch_crc: U32::new(last_batch_crc),
    entries_crc: U32::new(entries_crc),
    reserved: U32::new(0),
    hdr_crc: U32::new(0),
  };
  let hdr_crc = crc32(&hdr.as_bytes()[..TAIL_INDEX_HDR_LEN - 4]);
  hdr.hdr_crc = U32::new(hdr_crc);
  out[..TAIL_INDEX_HDR_LEN].copy_from_slice(hdr.as_bytes());
  Ok(out)
}

pub(super) fn decode_tail_index_bytes(
  raw: &[u8],
  expected_region_id: u32,
  expected_epoch: u64,
  align: u64,
  region_byte: u64,
) -> Option<DecodedTailIndex> {
  let hdr_raw = raw.get(..TAIL_INDEX_HDR_LEN)?;
  let Ok(hdr) = TailIndexHdr::ref_from_bytes(hdr_raw) else {
    return None;
  };
  if hdr.magic != TAIL_INDEX_MAGIC
    || hdr.ver.get() != TAIL_INDEX_VER
    || hdr.flags.get() != 0
    || hdr.incompat_flags.get() != 0
    || hdr.reserved.get() != 0
    || u32::from(hdr.region_id.get()) != expected_region_id
    || hdr.epoch.get() != expected_epoch
    || hdr.epoch.get() == 0
  {
    return None;
  }
  let write_off = hdr.write_off.get();
  if write_off < align || write_off > region_byte || !write_off.is_multiple_of(align) {
    return None;
  }
  if crc32(&hdr_raw[..TAIL_INDEX_HDR_LEN - 4]) != hdr.hdr_crc.get() {
    return None;
  }

  let Ok(entry_cnt) = usize::try_from(hdr.entry_cnt.get()) else {
    return None;
  };
  let body_len = entry_cnt.checked_mul(TAIL_INDEX_REC_LEN)?;
  let expected_len = TAIL_INDEX_HDR_LEN.checked_add(body_len)?;
  if raw.len() != expected_len {
    return None;
  }
  let body = &raw[TAIL_INDEX_HDR_LEN..];
  if crc32(body) != hdr.entries_crc.get() {
    return None;
  }

  let mut records = Vec::with_capacity(entry_cnt);
  for idx in 0..entry_cnt {
    let start = idx * TAIL_INDEX_REC_LEN;
    let Ok(rec) = TailIndexRec::ref_from_bytes(&body[start..start + TAIL_INDEX_REC_LEN]) else {
      return None;
    };
    let off = rec.off.get();
    let frame_len = rec.frame_len.get();
    let end = u64::from(off).checked_add(u64::from(frame_len))?;
    if u64::from(off) < align || end > write_off {
      return None;
    }
    let Ok(frame_usize) = usize::try_from(frame_len) else {
      return None;
    };
    if frame_usize < ENTRY_HDR_LEN {
      return None;
    }
    let slot = Slot::new(off, frame_usize, expected_region_id, expected_epoch)?;
    records.push((KeyHash::from_raw(rec.key_hash), slot));
  }

  Some(DecodedTailIndex {
    write_off,
    last_batch_crc: hdr.last_batch_crc.get(),
    records,
  })
}

pub(super) async fn write_tail_index_file_no_dir_sync<D: FsExtDriver>(
  driver: &Rc<D>,
  root: &Path,
  region_id: usize,
  bytes: Vec<u8>,
) -> DiskCacheResult<()> {
  let tmp_path = tail_index_tmp_path(root, region_id);
  let dst_path = tail_index_path(root, region_id);
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .no_cache(true)
    .open(&tmp_path)
    .await
    .map_err(map_io)?;
  let (wr, _) = file.write_all_at(bytes, 0).await;
  if let Err(err) = wr {
    let _close = file.close().await;
    drop(unlink_if_exists(driver, &tmp_path).await);
    return Err(map_io(err));
  }
  if let Err(err) = file.sync_data().await {
    let _close = file.close().await;
    drop(unlink_if_exists(driver, &tmp_path).await);
    return Err(map_io(err));
  }
  if let Err(err) = file.close().await {
    drop(unlink_if_exists(driver, &tmp_path).await);
    return Err(map_io(err));
  }
  driver
    .fs_rename(
      PathView::new(tmp_path.as_os_str().as_encoded_bytes()),
      PathView::new(dst_path.as_os_str().as_encoded_bytes()),
    )
    .await
    .map_err(map_io)
}

pub(super) enum TailIndexLoad {
  Missing,
  Corrupt,
  Valid(DecodedTailIndex),
}

fn max_tail_index_file_len(align: u64, region_byte: u64) -> Option<u64> {
  let Ok(hdr_len) = u64::try_from(TAIL_INDEX_HDR_LEN) else {
    return None;
  };
  let Ok(rec_len) = u64::try_from(TAIL_INDEX_REC_LEN) else {
    return None;
  };
  let Ok(entry_hdr) = u64::try_from(ENTRY_HDR_LEN) else {
    return None;
  };
  let max_entries = region_byte.saturating_sub(align) / entry_hdr + 1;
  hdr_len.checked_add(max_entries.checked_mul(rec_len)?)
}

pub(super) async fn load_tail_index_file<D: FsExtDriver>(
  driver: &Rc<D>,
  root: &Path,
  region_id: usize,
  epoch: u64,
  align: u64,
  region_byte: u64,
) -> DiskCacheResult<TailIndexLoad> {
  drop(unlink_if_exists(driver, &tail_index_tmp_path(root, region_id)).await);
  let path = tail_index_path(root, region_id);
  let file = match OpenOpt::new(Rc::clone(driver))
    .read(true)
    .no_cache(true)
    .open(&path)
    .await
  {
    Ok(file) => file,
    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(TailIndexLoad::Missing),
    Err(err) => return Err(map_io(err)),
  };
  let stat = match file.stat().await {
    Ok(stat) => stat,
    Err(err) => {
      let _close = file.close().await;
      return Err(map_io(err));
    }
  };
  let max_len = max_tail_index_file_len(align, region_byte);
  if max_len.is_none_or(|max| stat.size > max) {
    let _close = file.close().await;
    return Ok(TailIndexLoad::Corrupt);
  }
  let Ok(len) = usize::try_from(stat.size) else {
    let _close = file.close().await;
    return Ok(TailIndexLoad::Corrupt);
  };
  if len < TAIL_INDEX_HDR_LEN {
    let _close = file.close().await;
    return Ok(TailIndexLoad::Corrupt);
  }
  let (rd, buf) = file.read_exact_at(vec![0_u8; len], 0).await;
  let close_res = file.close().await;
  if let Err(err) = rd {
    if err.kind() == ErrorKind::UnexpectedEof {
      return Ok(TailIndexLoad::Corrupt);
    }
    return Err(map_io(err));
  }
  if let Err(err) = close_res {
    return Err(map_io(err));
  }
  let rid_u32 = u32::try_from(region_id).map_err(|_| DiskCacheErr::InvalidCfg)?;
  match decode_tail_index_bytes(&buf, rid_u32, epoch, align, region_byte) {
    Some(decoded) => Ok(TailIndexLoad::Valid(decoded)),
    None => Ok(TailIndexLoad::Corrupt),
  }
}

impl<D: FsExtDriver> RegionCache<D> {
  /// Flushes pending writes and persists separated `ACIX` tail-index files for dirty/unsealed non-empty regions.
  pub async fn flush_and_seal_tail_index(&self) -> DiskCacheResult<()> {
    let _guard = self.write_queue.lock().await;
    loop {
      {
        let s = self.state.borrow();
        if s.pending_tombstones.is_empty() && !s.dirty_stage && !s.active_tainted {
          break;
        }
      }
      self.drain_pending_tombstones_locked().await?;
      self.flush_stage_locked().await?;
      self.reclaim_if_tainted_locked().await?;
    }
    let align_u64 = u64::try_from(self.align).map_err(|_| DiskCacheErr::InvalidCfg)?;
    let mut seal_li: Vec<(u64, usize)> = {
      let state = self.state.borrow();
      state
        .region_li
        .iter()
        .enumerate()
        .filter_map(|(rid, meta)| {
          (meta.epoch > 0
            && !meta.quarantined
            && !meta.recover_quarantined
            && meta.write_off > align_u64)
            .then_some((meta.epoch, rid))
        })
        .collect()
    };
    seal_li.sort_unstable();
    // If an older region lacks an up-to-date ACIX tail index, unlink any newer regions' ACIX
    // first so a crash mid-seal never leaves a newer ACIX without tombstones paired with an
    // unsealed older region that still has PUTs on disk.
    let mut invalidate_tail = false;
    let mut unlinked_any = false;
    let mut to_seal: Vec<usize> = Vec::new();
    for &(_, rid) in &seal_li {
      let (need_seal, unlink_newer) = {
        let mut state = self.state.borrow_mut();
        let meta = &mut state.region_li[rid];
        let is_clean = meta.tail_index_written && !meta.tail_index_dirty;
        if !is_clean {
          invalidate_tail = true;
          (true, false)
        } else if invalidate_tail {
          meta.tail_index_written = false;
          meta.tail_index_dirty = true;
          (true, true)
        } else {
          (false, false)
        }
      };
      if unlink_newer {
        unlink_if_exists(&self.driver, &tail_index_path(&self.cfg.root, rid)).await?;
        unlinked_any = true;
      }
      if need_seal {
        to_seal.push(rid);
      }
    }
    if to_seal.is_empty() {
      if unlinked_any {
        sync_dir(&*self.driver, &self.cfg.root)
          .await
          .map_err(map_io)?;
      }
      return Ok(());
    }

    struct EncodedTailIndex {
      rid: usize,
      epoch: u64,
      bytes: Vec<u8>,
    }

    // Single-pass O(M + R) bucketization over the global index for dirty/unsealed regions only.
    let encoded_li: Vec<EncodedTailIndex> = {
      let state = self.state.borrow();
      let region_cnt = state.region_li.len();
      let mut need_seal_mask = vec![false; region_cnt];
      let mut buckets: Vec<Vec<TailIndexRec>> = vec![Vec::new(); region_cnt];
      for &rid in &to_seal {
        if let Some(meta) = state.region_li.get(rid)
          && !meta.quarantined
          && !meta.recover_quarantined
          && meta.epoch > 0
          && meta.write_off > align_u64
        {
          need_seal_mask[rid] = true;
          if let Ok(cap) = usize::try_from(meta.live_entries) {
            buckets[rid].reserve(cap);
          }
        }
      }
      for (&kh, &slot) in state.index.iter() {
        let rid = slot.region_id();
        if matches!(need_seal_mask.get(rid), Some(true))
          && slot.epoch() == state.region_li[rid].epoch
        {
          buckets[rid].push(TailIndexRec {
            key_hash: kh.as_bytes(),
            off: U32::new(slot.off()),
            frame_len: U32::new(slot.frame_len()),
          });
        }
      }
      let mut out = Vec::with_capacity(to_seal.len());
      for &rid in &to_seal {
        if !matches!(need_seal_mask.get(rid), Some(true)) {
          continue;
        }
        let meta = &state.region_li[rid];
        let recs = &mut buckets[rid];
        recs.sort_by_key(|rec| (rec.off.get(), rec.key_hash));
        let rid_u32 = u32::try_from(rid).map_err(|_| DiskCacheErr::InvalidCfg)?;
        let bytes = encode_tail_index_bytes(
          rid_u32,
          meta.epoch,
          meta.write_off,
          meta.last_batch_crc,
          recs,
        )?;
        out.push(EncodedTailIndex {
          rid,
          epoch: meta.epoch,
          bytes,
        });
      }
      out
    };

    let mut wrote_any = false;
    for EncodedTailIndex {
      rid,
      epoch: expected_epoch,
      bytes,
    } in encoded_li
    {
      write_tail_index_file_no_dir_sync(&self.driver, &self.cfg.root, rid, bytes).await?;
      let mut state = self.state.borrow_mut();
      if let Some(meta) = state.region_li.get_mut(rid)
        && meta.epoch == expected_epoch
      {
        meta.tail_index_written = true;
        meta.tail_index_dirty = false;
      }
      wrote_any = true;
    }
    if wrote_any || unlinked_any {
      sync_dir(&*self.driver, &self.cfg.root)
        .await
        .map_err(map_io)?;
    }
    Ok(())
  }
}
