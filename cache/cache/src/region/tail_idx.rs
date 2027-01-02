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
  index::{CacheState, KeyHash, Slot},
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

pub(super) fn collect_region_tail_records<D: FsExtDriver>(
  state: &CacheState<D>,
  region_id: usize,
) -> Option<(u64, u64, u32, Vec<TailIndexRec>)> {
  let meta = state.region_li.get(region_id)?;
  if meta.epoch == 0 || meta.quarantined || meta.recover_quarantined {
    return None;
  }
  let mut cap = 0_usize;
  if let Ok(v) = usize::try_from(meta.live_entries) {
    cap = v;
  }
  let mut recs = Vec::with_capacity(cap);
  for (&kh, &slot) in state.index.iter() {
    if slot.region_id() == region_id && slot.epoch() == meta.epoch {
      recs.push(TailIndexRec {
        key_hash: kh.as_bytes(),
        off: U32::new(slot.off()),
        frame_len: U32::new(slot.frame_len()),
      });
    }
  }
  recs.sort_by_key(|rec| (rec.off.get(), rec.key_hash));
  Some((meta.epoch, meta.write_off, meta.last_batch_crc, recs))
}

pub(super) async fn write_tail_index_file<D: FsExtDriver>(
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
    .map_err(map_io)?;
  sync_dir(&**driver, root).await.map_err(map_io)
}

pub(super) enum TailIndexLoad {
  Missing,
  Corrupt,
  Valid(DecodedTailIndex),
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
  pub(super) async fn seal_region_tail_index(&self, region_id: usize) -> DiskCacheResult<()> {
    let payload = {
      let state = self.state.borrow();
      let Some((epoch, write_off, last_batch_crc, recs)) =
        collect_region_tail_records(&state, region_id)
      else {
        return Ok(());
      };
      let align_u64 = u64::try_from(self.align).map_err(|_| DiskCacheErr::InvalidCfg)?;
      if write_off <= align_u64 {
        return Ok(());
      }
      let rid_u32 = u32::try_from(region_id).map_err(|_| DiskCacheErr::InvalidCfg)?;
      let bytes = encode_tail_index_bytes(rid_u32, epoch, write_off, last_batch_crc, &recs)?;
      Some((epoch, bytes))
    };
    let Some((expected_epoch, bytes)) = payload else {
      return Ok(());
    };
    write_tail_index_file(&self.driver, &self.cfg.root, region_id, bytes).await?;
    let mut state = self.state.borrow_mut();
    if let Some(meta) = state.region_li.get_mut(region_id)
      && meta.epoch == expected_epoch
    {
      meta.tail_index_written = true;
    }
    Ok(())
  }

  /// Flushes pending writes and persists separated `ACIX` tail-index files for all non-empty regions.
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
    // If an older region lacks a valid ACIX tail index, unlink any newer regions' ACIX first so a
    // crash mid-seal never leaves a newer ACIX without tombstones paired with an unsealed older
    // region that still has PUTs on disk.
    let mut invalidate_tail = false;
    for &(_, rid) in &seal_li {
      let was_written = {
        let mut state = self.state.borrow_mut();
        let meta = &mut state.region_li[rid];
        let had = meta.tail_index_written;
        if !had {
          invalidate_tail = true;
        } else if invalidate_tail {
          meta.tail_index_written = false;
        }
        had
      };
      if invalidate_tail && was_written {
        unlink_if_exists(&self.driver, &tail_index_path(&self.cfg.root, rid)).await?;
      }
    }
    for &(_, rid) in &seal_li {
      self.seal_region_tail_index(rid).await?;
    }
    Ok(())
  }
}
